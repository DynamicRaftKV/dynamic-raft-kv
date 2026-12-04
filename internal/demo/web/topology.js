'use strict';
(function () {
 let selectedInspectId = null;
 let layerRefs = null;
 const lastNodePositions = new Map();
 const activePackets = [];
 const lastHeartbeatPulseAt = new Map();
 let animFrameId = null;
 let svgReducedMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches || false;

 const msgCounts = { rv: 0, vote: 0, ae: 0, ack: 0, hb: 0, snap: 0, err: 0 };

 const roleColors = {
  leader: '#22c55e',
  follower: '#38bdf8',
  candidate: '#f59e0b',
  learner: '#a78bfa',
  partitioned: '#f97316',
  offline: '#64748b',
  not_member: '#ef4444',
  retired: '#94a3b8'
 };

 const edgeColors = {
  replication: '#38bdf8',
  heartbeat: '#64748b',
  election: '#fbbf24',
  snapshot: '#c084fc',
  error: '#f87171'
 };

 function fmtNs(ns) {
  if (!ns || ns <= 0) return '0 ms';
  if (ns < 1000) return `${ns} ns`;
  if (ns < 1000000) return `${(ns / 1000).toFixed(1)} µs`;
  return `${(ns / 1000000).toFixed(2)} ms`;
 }

 function svgEl(tag, attrs = {}) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, String(v));
  return el;
 }

 function ensureLayers(svg) {
  if (layerRefs && svg.contains(layerRefs.nodes)) return layerRefs;
  svg.replaceChildren();

  const defs = svgEl('defs');
  for (const [kind, color] of Object.entries(edgeColors)) {
   const marker = svgEl('marker', {
    id: `arrow-${kind}`,
    markerWidth: 7,
    markerHeight: 7,
    refX: 6.2,
    refY: 3.5,
    orient: 'auto'
   });
   marker.append(svgEl('path', { d: 'M0,0.8 L6.5,3.5 L0,6.2 Z', fill: color }));
   defs.append(marker);
  }
  const glow = svgEl('filter', { id: 'topo-glow', x: '-40%', y: '-40%', width: '180%', height: '180%' });
  glow.append(svgEl('feGaussianBlur', { stdDeviation: 2.5, result: 'blur' }));
  const merge = svgEl('feMerge');
  merge.append(svgEl('feMergeNode', { in: 'blur' }), svgEl('feMergeNode', { in: 'SourceGraphic' }));
  glow.append(merge);
  defs.append(glow);
  svg.append(defs);

  const bg = svgEl('g', { id: 'topo-bg' });
  // Subtle blueprint grid
  for (let x = 70; x < 700; x += 70) {
   bg.append(svgEl('line', { x1: x, y1: 0, x2: x, y2: 410, stroke: '#1b2b42', 'stroke-width': 1, opacity: 0.45 }));
  }
  for (let y = 68; y < 410; y += 68) {
   bg.append(svgEl('line', { x1: 0, y1: y, x2: 700, y2: y, stroke: '#1b2b42', 'stroke-width': 1, opacity: 0.45 }));
  }
  const statusBarBg = svgEl('rect', { x: 14, y: 12, width: 672, height: 28, rx: 8, fill: '#0f1c2e', stroke: '#23364f', 'stroke-width': 1 });
  const statusBarText = svgEl('text', { x: 26, y: 30, fill: '#94a3b8', 'font-size': 11.5, 'font-weight': 600, id: 'topo-canvas-banner' });
  statusBarText.textContent = 'Observing real cluster state…';
  bg.append(statusBarBg, statusBarText);

  const links = svgEl('g', { id: 'topo-links' });
  const packets = svgEl('g', { id: 'topo-packets' });
  const nodes = svgEl('g', { id: 'topo-nodes' });
  svg.append(bg, links, packets, nodes);

  layerRefs = { bg, links, packets, nodes, statusBarBg, statusBarText };
  return layerRefs;
 }

 function curveGeometry(a, b, laneOffset = 14) {
  const dx = b.x - a.x;
  const dy = b.y - a.y;
  const dist = Math.hypot(dx, dy) || 1;
  const ux = dx / dist;
  const uy = dy / dist;
  // Right-hand perpendicular vector so a->b and b->a never overlap on the same path.
  const nx = -uy;
  const ny = ux;
  const pad = 35;
  const x1 = a.x + ux * pad + nx * (laneOffset * 0.45);
  const y1 = a.y + uy * pad + ny * (laneOffset * 0.45);
  const x2 = b.x - ux * pad + nx * (laneOffset * 0.45);
  const y2 = b.y - uy * pad + ny * (laneOffset * 0.45);
  const cx = (x1 + x2) / 2 + nx * laneOffset;
  const cy = (y1 + y2) / 2 + ny * laneOffset;
  return { x1, y1, cx, cy, x2, y2 };
 }

 function pointOnCurve(g, t) {
  const mt = 1 - t;
  return {
   x: mt * mt * g.x1 + 2 * mt * t * g.cx + t * t * g.x2,
   y: mt * mt * g.y1 + 2 * mt * t * g.cy + t * t * g.y2
  };
 }

 function renderCounters() {
  const box = $('topo-msg-counters');
  if (!box) return;
  const map = { rv: 'RV', vote: 'Votes', ae: 'Append', ack: 'Rep ACK', hb: 'HB', snap: 'Snap', err: 'RPC Err' };
  for (const [k, label] of Object.entries(map)) {
   const el = box.querySelector(`.${k}`);
   if (el) {
    const b = document.createElement('b');
    b.textContent = String(msgCounts[k]);
    el.replaceChildren(label + ': ', b);
   }
  }
 }

 function countEvent(msg) {
  if (!msg) return;
  if (msg.kind === 'election') {
   if (msg.direction === 'request') msgCounts.rv++;
   else msgCounts.vote++;
  } else if (msg.kind === 'replication') {
   if (msg.direction === 'request') msgCounts.ae++;
   else msgCounts.ack++;
  } else if (msg.kind === 'heartbeat') {
   msgCounts.hb++;
  } else if (msg.kind === 'snapshot') {
   msgCounts.snap++;
  } else if (msg.kind === 'error') {
   msgCounts.err++;
  }
 }

 function spawnPacketForEvent(ev) {
  if (typeof classifyMessageEvent !== 'function') return;
  const msg = classifyMessageEvent(ev);
  if (!msg) return;
  countEvent(msg);
  if (!topologyVisible() || Date.now() - Date.parse(ev.timestamp) > 1500) return;

  const showHb = $('topo-show-heartbeats') ? $('topo-show-heartbeats').checked : true;
  if (msg.kind === 'heartbeat' && !showHb) return;

  const fromPos = lastNodePositions.get(msg.from);
  const toPos = lastNodePositions.get(msg.to);
  if (!fromPos || !toPos || !layerRefs?.packets || svgReducedMotion) return;

  // Throttle identical high-frequency heartbeat pulses on the same lane (~220ms) while keeping 100% of RV/AE/ACK/Snap/Err events animated.
  if (msg.kind === 'heartbeat') {
   const key = `${msg.from}->${msg.to}:${msg.direction}`;
   const now = performance.now();
   if (now - (lastHeartbeatPulseAt.get(key) || 0) < 220) return;
   lastHeartbeatPulseAt.set(key, now);
  }
  if (activePackets.length >= 48) {
   const oldest = activePackets.shift();
   oldest?.el?.remove();
  }

  const geom = curveGeometry(fromPos, toPos, 15);
  const color = edgeColors[msg.kind] || '#94a3b8';
  const g = svgEl('g', { class: 'topo-packet' });
  const radius = msg.kind === 'heartbeat' ? 4 : 5.5;
  const dot = svgEl('circle', {
   r: radius,
   fill: color,
   stroke: '#0b1320',
   'stroke-width': 1.5,
   filter: msg.kind !== 'heartbeat' ? 'url(#topo-glow)' : 'none'
  });
  g.append(dot);

  if (msg.kind !== 'heartbeat' || msg.direction === 'ack') {
   const labelW = Math.max(26, msg.code.length * 6.5 + 8);
   const pill = svgEl('rect', {
    x: -labelW / 2,
    y: -20,
    width: labelW,
    height: 14,
    rx: 4,
    fill: '#0b1320',
    stroke: color,
    'stroke-width': 1,
    opacity: 0.94
   });
   const txt = svgEl('text', {
    x: 0,
    y: -10,
    'text-anchor': 'middle',
    fill: color,
    'font-size': 8.5,
    'font-weight': 700
   });
   txt.textContent = msg.code;
   g.append(pill, txt);
  }

  layerRefs.packets.append(g);
  activePackets.push({
   el: g,
   geom,
   start: performance.now(),
   duration: msg.kind === 'heartbeat' ? 380 : msg.kind === 'error' ? 460 : 540
  });
  ensureAnimationLoop();
 }

 function ensureAnimationLoop() {
  if (animFrameId !== null) return;
  const step = now => {
   for (let i = activePackets.length - 1; i >= 0; i--) {
    const p = activePackets[i];
    const progress = (now - p.start) / p.duration;
    if (progress >= 1) {
     p.el.remove();
     activePackets.splice(i, 1);
     continue;
    }
    const pt = pointOnCurve(p.geom, progress);
    p.el.setAttribute('transform', `translate(${pt.x.toFixed(1)},${pt.y.toFixed(1)})`);
   }
   if (activePackets.length > 0) {
    animFrameId = requestAnimationFrame(step);
   } else {
    animFrameId = null;
   }
  };
  animFrameId = requestAnimationFrame(step);
 }

 function updateAlertState(model) {
  const s = model.summary;
  const tag = $('topology-live-badge');
  const alert = $('topo-alert-banner');
  const banner = layerRefs?.statusBarText;
  const bannerBg = layerRefs?.statusBarBg;

  let level = 'info';
  let label = 'Waiting for observations';
  let tagText = 'Waiting for status';
  let tagCls = 'status-tag neutral';
  let stroke = '#23364f';

  if (model.nodes.length > 0) {
   if (!s.leader) {
    if (s.electionInProgress) {
     level = 'warn';
     label = `ELECTION IN PROGRESS · Term ${s.highestTerm} (${s.candidates.join(', ')} requesting votes)`;
     tagText = `Election · T${s.highestTerm}`;
     tagCls = 'status-tag draft';
     stroke = '#d97706';
    } else {
     level = 'err';
     label = `NO CONFIRMED LEADER · ${s.message}`;
     tagText = 'No confirmed leader';
     tagCls = 'status-tag failed';
     stroke = '#dc2626';
    }
   } else if (s.quorumLost) {
    level = 'err';
    const partNote = s.partitioned?.length ? ` · ${s.partitioned.length} partitioned (${s.partitioned.join(', ')})` : '';
    label = `QUORUM LOST · Leader ${s.leader.peer.id} (T${s.leader.status.term}) has ${s.available}/${s.required} communicating voters${partNote} — writes & reads blocked`;
    tagText = `Quorum lost (${s.available}/${s.required})`;
    tagCls = 'status-tag failed';
    stroke = '#dc2626';
   } else if (s.leader.status.membership_pending) {
    level = 'warn';
    label = `JOINT CONSENSUS TRANSITION · Leader ${s.leader.peer.id} · Term ${s.leader.status.term} (${s.available}/${s.required} voters)`;
    tagText = `Changing membership · T${s.leader.status.term}`;
    tagCls = 'status-tag draft';
    stroke = '#d97706';
   } else if (s.partitioned?.length || s.activeFaults?.length) {
    level = 'warn';
    const pNames = s.partitioned?.length ? `${s.partitioned.length} partitioned (${s.partitioned.join(', ')})` : `${s.activeFaults.length} shaped fault`;
    label = `DEGRADED / PARTITIONED · Leader ${s.leader.peer.id} · Term ${s.leader.status.term} (${s.available}/${s.required} communicating · ${pNames})`;
    tagText = `Leader: ${s.leader.peer.id} (${s.available}/${s.required} · fault active)`;
    tagCls = 'status-tag draft';
    stroke = '#f97316';
   } else {
    level = 'ok';
    label = `HEALTHY QUORUM · Leader ${s.leader.peer.id} · Term ${s.leader.status.term} (${s.available}/${s.required} voters communicating)`;
    tagText = `Leader: ${s.leader.peer.id} (${s.available}/${s.required} quorum)`;
    tagCls = 'status-tag passed';
    stroke = '#16a34a';
   }
  }

  if (tag) { tag.textContent = tagText; tag.className = tagCls; }
  if (alert) { alert.textContent = label; alert.className = 'topo-alert ' + level; }
  if (banner) {
   banner.textContent = label;
   banner.setAttribute('fill', level === 'err' ? '#fca5a5' : level === 'warn' ? '#fcd34d' : level === 'ok' ? '#86efac' : '#94a3b8');
  }
  if (bannerBg) bannerBg.setAttribute('stroke', stroke);
 }

 function renderTopology(rows) {
  const svg = $('cluster-topology-svg');
  if (!svg) return;
  const layers = ensureLayers(svg);
  const recent = window.recentClusterEvents || [];
  const model = buildTopologyModel(rows, recent, Date.now(), 4500);
  const showHb = $('topo-show-heartbeats') ? $('topo-show-heartbeats').checked : true;

  layers.links.replaceChildren();
  layers.nodes.replaceChildren();
  lastNodePositions.clear();

  const byId = new Map(model.nodes.map(n => [n.id, n]));
  for (const n of model.nodes) lastNodePositions.set(n.id, { x: n.x, y: n.y });

  if (model.nodes.length === 0) {
   const txt = svgEl('text', { x: 350, y: 215, 'text-anchor': 'middle', fill: '#94a3b8', 'font-size': 14 });
   txt.textContent = 'No cluster observations yet. Ensure demo console is bridged to Raft nodes.';
   layers.nodes.append(txt);
   updateAlertState(model);
   return;
  }

  // Always draw faint structural peer-mesh baseline lines between cluster members,
  // then overlay real SSE traffic arcs cleanly so edges remain easy to follow.
  for (let i = 0; i < model.nodes.length; i++) {
   for (let j = i + 1; j < model.nodes.length; j++) {
    const a = model.nodes[i], b = model.nodes[j];
    layers.links.append(svgEl('line', {
     x1: a.x, y1: a.y, x2: b.x, y2: b.y,
     stroke: '#1e293b', 'stroke-width': 1, opacity: 0.7
    }));
   }
  }

  for (const edge of model.edges) {
   if (edge.kind === 'heartbeat' && !showHb) continue;
   const a = byId.get(edge.from), b = byId.get(edge.to);
   if (!a || !b) continue;
   const g = curveGeometry(a, b, 15);
   const color = edgeColors[edge.kind] || '#64748b';
   layers.links.append(svgEl('path', {
    d: `M ${g.x1.toFixed(1)},${g.y1.toFixed(1)} Q ${g.cx.toFixed(1)},${g.cy.toFixed(1)} ${g.x2.toFixed(1)},${g.y2.toFixed(1)}`,
    fill: 'none',
    stroke: color,
    'stroke-width': edge.kind === 'heartbeat' ? 1.4 : 2.3,
    'stroke-dasharray': edge.kind === 'error' ? '5 4' : edge.kind === 'heartbeat' ? '3 4' : 'none',
    'marker-end': `url(#arrow-${edge.kind})`,
    opacity: edge.kind === 'heartbeat' ? 0.52 : 0.92
   }));
  }

  for (const fl of (model.faultLinks || [])) {
   const a = byId.get(fl.from), b = byId.get(fl.to);
   if (!a || !b) continue;
   const g = curveGeometry(a, b, -18);
   const fColor = fl.action === 'partition' ? '#ef4444' : '#f97316';
   layers.links.append(svgEl('path', {
    d: `M ${g.x1.toFixed(1)},${g.y1.toFixed(1)} Q ${g.cx.toFixed(1)},${g.cy.toFixed(1)} ${g.x2.toFixed(1)},${g.y2.toFixed(1)}`,
    fill: 'none', stroke: fColor, 'stroke-width': 2.5, 'stroke-dasharray': '5 3'
   }));
   const mid = pointOnCurve(g, 0.5);
   const pillTxt = fl.action === 'partition'
    ? '✕ PART'
    : `${fl.delayMs ? fl.delayMs + 'ms ' : ''}${fl.dropPercent ? fl.dropPercent + '%' : ''}`.trim() || 'SHAPE';
   const w = Math.max(46, pillTxt.length * 6.4 + 10);
   layers.links.append(svgEl('rect', { x: mid.x - w / 2, y: mid.y - 9, width: w, height: 18, rx: 4, fill: '#2b1708', stroke: fColor, 'stroke-width': 1 }));
   const lt = svgEl('text', { x: mid.x, y: mid.y + 3.2, 'text-anchor': 'middle', fill: '#fed7aa', 'font-size': 9, 'font-weight': 700, class: 'mono' });
   lt.textContent = pillTxt;
   layers.links.append(lt);
  }

  for (const node of model.nodes) {
   const g = svgEl('g', { transform: `translate(${node.x},${node.y})`, style: 'cursor:pointer', 'data-node-id': node.id });
   const color = roleColors[node.state] || '#64748b';
   const selected = selectedInspectId === node.id;

   if (node.state === 'leader') {
    g.append(svgEl('circle', { r: 38, fill: 'none', stroke: '#22c55e', 'stroke-width': 1.8, class: 'topo-leader-aura' }));
   }
   if (node.state === 'partitioned') {
    g.append(svgEl('circle', { r: 36, fill: 'none', stroke: '#f97316', 'stroke-width': 2.2, 'stroke-dasharray': '7 4' }));
   }
   if (node.state === 'candidate') {
    g.append(svgEl('circle', { r: 33, fill: 'none', stroke: '#fbbf24', 'stroke-width': 2.2, class: 'topo-candidate-pulse' }));
   }
   if (node.outgoing) {
    g.append(svgEl('circle', { r: 34, fill: 'none', stroke: '#fbbf24', 'stroke-width': 2, 'stroke-dasharray': '4 3' }));
   }

   const fillColor = node.state === 'offline' ? '#0f172a' : node.state === 'partitioned' ? '#2b1708' : node.isLeader ? '#132a24' : '#16243a';
   if (selected) {
    g.append(svgEl('circle', { r: 34.5, fill: 'none', stroke: '#f8fafc', 'stroke-width': 1.8, 'stroke-dasharray': '5 3', opacity: 0.9 }));
   }
   g.append(svgEl('circle', {
    r: 29,
    fill: fillColor,
    stroke: color,
    'stroke-width': selected ? 3 : 2.5,
    'stroke-dasharray': node.state === 'offline' || node.state === 'not_member' || node.state === 'retired' || node.state === 'partitioned' ? '5 4' : node.state === 'learner' ? '3 2.5' : 'none',
    opacity: node.state === 'offline' || node.state === 'retired' ? 0.65 : 1
   }));

   if (node.isLeader) {
    const crownBg = svgEl('circle', { cx: 20, cy: -22, r: 9, fill: '#22c55e', stroke: '#0b1320', 'stroke-width': 1.5 });
    const crownTxt = svgEl('text', { x: 20, y: -18.5, 'text-anchor': 'middle', fill: '#052e16', 'font-size': 10, 'font-weight': 900 });
    crownTxt.textContent = '★';
    g.append(crownBg, crownTxt);
   }

   const label = svgEl('text', { y: -3, 'text-anchor': 'middle', fill: '#f8fafc', 'font-size': 12.5, 'font-weight': 700 });
   label.textContent = node.id.length > 10 ? node.id.slice(0, 9) + '…' : node.id;

   const sub = svgEl('text', { y: 12, 'text-anchor': 'middle', fill: color, 'font-size': 9.5, 'font-weight': 700, 'letter-spacing': '0.4px' });
   sub.textContent = node.state === 'not_member' ? 'UNADMITTED' : node.state === 'retired' ? 'RETIRED' : node.state === 'partitioned' ? 'PARTITIONED' : node.state === 'learner' ? 'LEARNER' : node.state.toUpperCase();

   // Live telemetry pill below node showing Term, Log Index, Commit Index, Applied Index (#5)
   const pill = svgEl('rect', { x: -64, y: 34, width: 128, height: 22, rx: 5, fill: '#0d1726', stroke: node.state === 'offline' ? '#334155' : '#293b56', 'stroke-width': 1 });
   const idxText = svgEl('text', { y: 48.5, 'text-anchor': 'middle', fill: node.state === 'offline' ? '#94a3b8' : '#e2e8f0', 'font-size': 9.8, 'font-weight': 600, class: 'mono' });
   if (node.term !== null) {
    const lastIdx = node.lastIndex ?? node.commitIndex ?? 0;
    idxText.textContent = `T${node.term} · L${lastIdx} · C${node.commitIndex} · A${node.lastApplied}`;
   } else {
    idxText.textContent = 'OFFLINE / UNREACHABLE';
   }

   g.append(label, sub, pill, idxText);
   g.addEventListener('click', () => window.selectInspectNode(node.id));
   layers.nodes.append(g);
  }

  updateAlertState(model);
 }

 function renderInspector(rows) {
  if ((!selectedInspectId || !rows.some(r => r.peer.id === selectedInspectId)) && rows.length > 0) {
   selectedInspectId = summarizeCluster(rows).leader?.peer?.id || rows[0].peer.id;
  }
  const row = rows.find(r => r.peer.id === selectedInspectId);
  const title = $('inspector-node-id'), roleBadge = $('inspector-node-role'), details = $('inspector-details'), actions = $('inspector-actions'), hint = $('inspector-hint');
  if (!title || !details || !actions) return;
  if (!row) {
   title.textContent = 'Select a node'; roleBadge.textContent = 'None'; roleBadge.className = 'badge';
   details.replaceChildren(); actions.replaceChildren(); return;
  }
  const s = row.status, d = row.diagnostics, f = row.fault?.active ? row.fault : null;
  const fullPart = !!(s && typeof isFullPartition === 'function' && isFullPartition(row));
  const leaderRow = summarizeCluster(rows).leader;
  const member = leaderRow?.status?.peers?.find(p => p.id === row.peer.id);
  const hintInfo = typeof membershipHint === 'function' ? membershipHint(rows, row.peer.id) : null;
  const retired = hintInfo?.state === 'retired';
  const peerProg = leaderRow?.diagnostics?.peer_progress?.[row.peer.id];
  title.textContent = row.peer.id;
  const roleLabel = !s ? 'Offline' : retired ? 'Retired' : fullPart ? `Partitioned (${s.role})` : member?.learner ? 'Learner' : (leaderRow?.status && !member) ? 'Not member' : (s.role || 'follower');
  roleBadge.textContent = roleLabel;
  roleBadge.className = 'badge ' + (!s || retired || fullPart ? 'err' : f ? 'warn' : s.role === 'leader' ? 'ok' : s.role === 'candidate' ? 'warn' : 'info');
  hint.textContent = `${row.peer.http_address} · gRPC ${row.peer.grpc_address}` + (row.managed ? ' · Console-managed' : ' · External process');

  details.replaceChildren();
  const faultText = f
   ? `${f.action}${f.peer ? ' -> ' + f.peer : ' (all)'}${f.delay_ms ? ' ' + f.delay_ms + 'ms' : ''}${f.drop_percent ? ' ' + f.drop_percent + '% drop' : ''} · ${Math.max(1, Math.ceil((f.remaining_ms || 0) / 1000))}s`
   : 'None';
  const pairs = [
   ['Term', s?.term ?? '—'],
   ['Role / Leader ID', s ? `${roleLabel} (Leader: ${s.leader_id || 'none'})` : 'Offline'],
   ['Active Fault Rule', faultText],
   ['Commit / Applied', s ? `${s.commit_index} / ${s.last_applied}` : '—'],
   ['Match / Next (Leader)', peerProg ? `${peerProg.match_index} / ${peerProg.next_index}` : '—'],
   ['Last Log / Snapshot', d ? `${d.LastIndex} / ${d.SnapshotIndex}` : '—'],
   ['Pending / Uncommitted', d ? `${d.pending} / ${d.UncommittedEntries}` : '—'],
   ['Commit Latency Avg', d?.commit_latency ? fmtNs(d.commit_latency.avg_ns) : '—'],
   ['WAL Append / HardState', d ? `${fmtNs(d.wal_append?.avg_ns)} / ${fmtNs(d.wal_hard_state?.avg_ns)}` : '—'],
   ['AE Sent / Failed', d ? `${d.append_entries_sent ?? 0} / ${d.append_entries_failed ?? 0}` : '—'],
   ['Heartbeats / RV Sent', d ? `${d.heartbeats_sent ?? 0} / ${d.request_vote_sent ?? 0}` : '—'],
   ['Elections / Leaderships', d ? `${d.Elections} / ${d.Leaderships}` : '—']
  ];
  for (const [k, v] of pairs) {
   details.append(clusterText('dt', k), clusterText('dd', String(v)));
  }

  actions.replaceChildren();
  const logBtn = clusterText('button', 'Inspect Log & WAL', 'button secondary');
  logBtn.type = 'button';
  logBtn.onclick = () => {
   showView('storage');
   if ($('storage-node-select')) $('storage-node-select').value = row.peer.id;
   window.refreshStorageInspector?.(row.peer.id);
  };
  actions.append(logBtn);

  if (hintInfo?.canJoin) {
   const joinBtn = clusterText('button', 'Join as learner', 'button secondary');
   joinBtn.type = 'button';
   joinBtn.onclick = () => window.safeMembershipTransition?.('join', row.peer.id);
   actions.append(joinBtn);
  }
  if (hintInfo?.canPromote) {
   const promoteBtn = clusterText('button', 'Promote to voter', 'button secondary');
   promoteBtn.type = 'button';
   promoteBtn.onclick = () => window.safeMembershipTransition?.('promote', row.peer.id);
   actions.append(promoteBtn);
  }
  if (row.deletable) {
   const deleteBtn = clusterText('button', 'Delete node', 'button secondary');
   deleteBtn.type = 'button';
   deleteBtn.onclick = () => window.deleteLocalNode?.(row.peer.id);
   actions.append(deleteBtn);
  }

  const metricsLink = document.createElement('a');
  metricsLink.href = row.peer.http_address + '/metrics';
  metricsLink.target = '_blank'; metricsLink.rel = 'noopener';
  metricsLink.className = 'button secondary';
  metricsLink.textContent = 'Metrics ↗';
  actions.append(metricsLink);

  if (row.managed) {
   for (const act of ['crash', 'restart']) {
    const b = clusterText('button', act === 'crash' ? 'Crash' : 'Restart', 'button secondary');
    b.type = 'button';
    b.onclick = () => processAction(row.peer.id, act);
    actions.append(b);
   }
  }
 }

 function renderReplicationBars(rows) {
  const box = $('replication-bars'), tag = $('rep-summary-tag');
  if (!box) return;
  if (!rows || rows.length === 0) {
   box.replaceChildren(clusterText('p', 'No cluster observations yet.', 'subdued'));
   return;
  }
  const leader = summarizeCluster(rows).leader;
  const maxIdx = Math.max(1, leader?.diagnostics?.LastIndex ?? leader?.status?.commit_index ?? 0, ...rows.map(r => r.status?.commit_index ?? 0));
  if (tag) tag.textContent = leader ? `Leader ${leader.peer.id} · Commit ${leader.status.commit_index} · Last ${leader.diagnostics?.LastIndex ?? leader.status.commit_index}` : 'Waiting for leader';
  box.replaceChildren();
  for (const r of rows) {
   const rowEl = document.createElement('div'); rowEl.className = 'rep-row';
   const label = clusterText('div', r.peer.id);
   const s = r.status;
   const track = document.createElement('div'); track.className = 'rep-track';
   const commitPct = s ? Math.min(100, Math.round((s.commit_index / maxIdx) * 100)) : 0;
   const appliedPct = s ? Math.min(100, Math.round((s.last_applied / maxIdx) * 100)) : 0;
   const cFill = document.createElement('div'); cFill.className = 'rep-fill-commit'; cFill.style.width = commitPct + '%';
   const aFill = document.createElement('div'); aFill.className = 'rep-fill-applied'; aFill.style.width = appliedPct + '%';
   track.append(cFill, aFill);
   const lag = (s && leader?.status) ? Math.max(0, leader.status.commit_index - s.last_applied) : null;
   const statText = s ? `Log ${r.diagnostics?.LastIndex ?? s.commit_index} · C${s.commit_index} · A${s.last_applied}` + (lag !== null ? ` (${lag} lag)` : '') : 'Offline';
   rowEl.append(label, track, clusterText('div', statText, 'mono subdued'));
   box.append(rowEl);
  }
 }

 window.selectInspectNode = id => {
  selectedInspectId = id;
  renderTopology(clusterRows);
  renderInspector(clusterRows);
 };

 $('topo-show-heartbeats')?.addEventListener('change', () => renderTopology(clusterRows));

 let pendingTopoRedraw = null;
 function topologyVisible() { return !document.hidden && toolVisible('cluster-topology-svg'); }
 function scheduleTopologyRedraw() {
  if (pendingTopoRedraw) return;
  pendingTopoRedraw = setTimeout(() => {
   pendingTopoRedraw = null;
   if (!topologyVisible()) return;
   renderCounters();
   renderTopology(clusterRows);
  }, 250);
 }

 window.addEventListener('raftkv:clusterupdate', ev => {
  const rows = ev.detail?.rows || [];
  if (toolVisible('replication-bars')) renderReplicationBars(rows);
  if (!topologyVisible()) return;
  renderCounters();
  renderTopology(rows);
  renderInspector(rows);
 });
 window.addEventListener('raftkv:eventsupdate', ev => {
  if (ev.detail?.event) spawnPacketForEvent(ev.detail.event);
  if (topologyVisible()) scheduleTopologyRedraw();
 });
 function showTopology() {
  if (!topologyVisible()) return;
  scheduleTopologyRedraw();
  renderInspector(clusterRows);
 }
 window.addEventListener('raftkv:presenttool', () => {
  showTopology();
  if (toolVisible('replication-bars')) renderReplicationBars(clusterRows);
 });
 window.addEventListener('raftkv:viewchange', showTopology);
 document.addEventListener('visibilitychange', showTopology);
})();
