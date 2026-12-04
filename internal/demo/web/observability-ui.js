'use strict';
(function () {
 window.recentClusterEvents = [];
 let sseSource = null, ssePaused = false, lastEventId = 0, totalDropped = 0;
 let cachedTraces = [], selectedTraceId = '', clusterRefreshTimer = null;

 const liveJourneyState = {
  reqId: '',
  op: '',
  key: '',
  term: null,
  logIndex: null,
  nodeId: '',
  stages: new Map(),
  peers: new Map()
 };

 const structuralEvents = new Set([
  'election_started', 'leader_elected', 'term_changed', 'node_role_changed',
  'membership_proposed', 'membership_applied', 'node_recovered', 'node_stopped',
  'bridge_peer_unreachable', 'bridge_peer_reconnected'
 ]);

 function fmtNs(ns) {
  if (!ns || ns <= 0) return '0 ms';
  if (ns < 1000) return `${ns} ns`;
  if (ns < 1000000) return `${(ns / 1000).toFixed(1)} µs`;
  return `${(ns / 1000000).toFixed(2)} ms`;
 }

 function isHeartbeatEvent(ev) {
  return ev && (ev.type === 'heartbeat_sent' || ev.type === 'heartbeat_received' || ev.type === 'heartbeat_response');
 }

 function shouldShowInFeed(ev) {
  if (!ev) return false;
  const excludeHb = $('sse-exclude-heartbeats')?.checked;
  if (excludeHb && isHeartbeatEvent(ev)) return false;
  const nodeF = $('sse-filter-node')?.value || '';
  const catF = $('sse-filter-category')?.value || '';
  if (nodeF && ev.node_id !== nodeF) return false;
  if (catF && ev.category !== catF) return false;
  return true;
 }

 function buildEventRowElement(ev) {
  const row = document.createElement('div');
  row.className = 'event-row';
  const ts = ev.timestamp ? new Date(ev.timestamp).toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '';
  const typeEl = clusterText('span', ev.type || '', 'event-type cat-' + (ev.category || 'lifecycle'));
  const parts = [`T${ev.term ?? 0}`, ev.role || ''];
  if (ev.peer_id) parts.push(`peer=${ev.peer_id}`);
  if (ev.request_id) parts.push(`req=${ev.request_id}`);
  if (ev.duration_ns > 0) parts.push(fmtNs(ev.duration_ns));
  if (ev.error) parts.push(`err=${ev.error}`);
  if (ev.attributes) {
   for (const [k, v] of Object.entries(ev.attributes)) {
    if (k === 'node_event_id') continue;
    parts.push(`${k}=${typeof v === 'object' ? JSON.stringify(v) : v}`);
   }
  }
  row.append(
   clusterText('span', `#${ev.id ?? '?'}`, 'event-id'),
   clusterText('span', ts, 'event-time'),
   clusterText('span', ev.node_id || '—', 'event-node'),
   typeEl,
   clusterText('span', parts.filter(Boolean).join(' · '), 'event-detail')
  );
  return row;
 }

 function rerenderFeed() {
  const feed = $('sse-feed');
  if (!feed) return;
  const matching = window.recentClusterEvents.filter(shouldShowInFeed).slice(-250).reverse();
  if (matching.length === 0) {
   feed.replaceChildren(clusterText('div', 'No events match the current stream filter.', 'subdued'));
   return;
  }
  feed.replaceChildren(...matching.map(buildEventRowElement));
 }

 function syncNodeSelectors(rows) {
  const ids = (rows || []).map(r => r.peer.id);
  for (const selId of ['sse-filter-node', 'storage-node-select', 'fault-target-node', 'fault-peer']) {
   const sel = $(selId);
   if (!sel) continue;
   const cur = sel.value;
   const keepAll = selId === 'sse-filter-node' || selId === 'fault-peer';
   sel.replaceChildren();
   if (keepAll) {
    const opt = document.createElement('option'); opt.value = ''; opt.textContent = 'All nodes'; sel.append(opt);
   }
   for (const id of ids) {
    const opt = document.createElement('option'); opt.value = id; opt.textContent = id; sel.append(opt);
   }
   if (ids.includes(cur)) sel.value = cur;
   else if (!keepAll && ids.length > 0) sel.value = ids[0];
  }
  if (toolVisible('storage-refresh') && ids.length > 0 && $('wal-details')?.textContent.includes('Not loaded')) {
   refreshStorageInspector();
  }
 }

 function appendEventRow(ev) {
  window.recentClusterEvents.push(ev);
  if (window.recentClusterEvents.length > 400) window.recentClusterEvents.shift();

  if (ssePaused || document.hidden || !toolVisible('sse-feed') || !shouldShowInFeed(ev)) return;
  const feed = $('sse-feed');
  if (!feed) return;
  if (feed.firstElementChild?.classList.contains('subdued')) feed.replaceChildren();

  feed.prepend(buildEventRowElement(ev));
  while (feed.children.length > 250) feed.lastElementChild.remove();
 }

 function scheduleClusterRefresh() {
  if (clusterRefreshTimer) return;
  clusterRefreshTimer = setTimeout(() => {
   clusterRefreshTimer = null;
   if (typeof refreshCluster === 'function' && typeof anyClusterViewVisible === 'function' && anyClusterViewVisible()) {
    refreshCluster();
   }
  }, 140);
 }

 // --- Live PUT / Request Lifecycle Visualizer (#4) ---
 function renderJourney() {
  const pipe = $('journey-pipeline');
  const meta = $('journey-meta');
  const followers = $('journey-followers');
  if (!pipe) return;

  if (!liveJourneyState.reqId) {
   pipe.querySelectorAll('.journey-step').forEach(el => {
    el.className = 'journey-step idle';
    el.querySelector('small').textContent = '—';
   });
   return;
  }

  if (meta) {
   const parts = [`${liveJourneyState.op} ${liveJourneyState.key}`, `req=${liveJourneyState.reqId}`];
   if (liveJourneyState.nodeId) parts.push(`leader=${liveJourneyState.nodeId}`);
   if (liveJourneyState.term) parts.push(`T${liveJourneyState.term}`);
   if (liveJourneyState.logIndex) parts.push(`log #${liveJourneyState.logIndex}`);
   meta.textContent = parts.join(' · ');
  }

  pipe.querySelectorAll('.journey-step').forEach(el => {
   const name = el.dataset.stage;
   const info = liveJourneyState.stages.get(name);
   if (info) {
    el.className = 'journey-step ' + (info.status || 'done');
    el.querySelector('small').textContent = info.note || 'completed';
   } else {
    el.className = 'journey-step idle';
    el.querySelector('small').textContent = 'waiting…';
   }
  });

  if (followers) {
   if (liveJourneyState.peers.size === 0) {
    followers.textContent = 'No follower replication RPCs observed for this request yet.';
    followers.className = 'journey-followers subdued';
   } else {
    followers.className = 'journey-followers';
    followers.replaceChildren(clusterText('span', 'Follower replication:', 'subdued'));
    for (const [peerId, st] of liveJourneyState.peers.entries()) {
     const cls = st.ack === true ? 'ok' : st.ack === false ? 'err' : 'info';
     const msg = st.ack === true
      ? `${peerId}: ACK (match #${st.matchedIndex ?? '?'}, ${fmtNs(st.durationNs)})`
      : st.ack === false
       ? `${peerId}: rejected/error`
       : `${peerId}: AppendEntries sent`;
     followers.append(clusterText('span', msg, 'badge ' + cls));
    }
   }
  }
 }

 function applyTraceToJourney(tr) {
  if (!tr || tr.request_id !== liveJourneyState.reqId) return;
  liveJourneyState.nodeId = tr.node_id || liveJourneyState.nodeId;
  liveJourneyState.term = tr.term || liveJourneyState.term;
  liveJourneyState.logIndex = tr.log_index || liveJourneyState.logIndex;
  for (const st of (tr.stages || [])) {
   const det = st.details || {};
   if (st.stage === 'received') {
    liveJourneyState.stages.set('received', { status: 'done', note: `${tr.method || ''} received` });
   } else if (st.stage === 'wal_appended') {
    liveJourneyState.stages.set('wal_appended', { status: 'done', note: st.duration_ns > 0 ? fmtNs(st.duration_ns) : 'fsynced' });
   } else if (st.stage === 'proposed') {
    liveJourneyState.stages.set('proposed', { status: 'done', note: `Idx #${det.log_index ?? tr.log_index ?? '?'} · T${det.term ?? tr.term ?? '?'}` });
   } else if (st.stage === 'replication_sent' && det.peer_id) {
    const cur = liveJourneyState.peers.get(det.peer_id) || {};
    liveJourneyState.peers.set(det.peer_id, cur);
    if (!liveJourneyState.stages.has('replicated')) {
     liveJourneyState.stages.set('replicated', { status: 'active', note: `sent to ${liveJourneyState.peers.size} peer(s)` });
    }
   } else if (st.stage === 'replicated' && det.peer_id) {
    liveJourneyState.peers.set(det.peer_id, {
     ack: det.success !== false,
     matchedIndex: det.matched_index,
     durationNs: st.duration_ns || 0
    });
    const acks = [...liveJourneyState.peers.values()].filter(p => p.ack === true).length;
    liveJourneyState.stages.set('replicated', {
     status: det.success === false ? 'failed' : 'done',
     note: `${acks} peer ACK (${fmtNs(st.duration_ns)})`
    });
   } else if (st.stage === 'committed') {
    liveJourneyState.stages.set('committed', { status: 'done', note: `${det.source || 'quorum'} · ${fmtNs(st.duration_ns)}` });
   } else if (st.stage === 'applied') {
    liveJourneyState.stages.set('applied', { status: 'done', note: st.duration_ns > 0 ? fmtNs(st.duration_ns) : `idx #${det.index ?? '?'}` });
   } else if (st.stage === 'proposal_rejected' || st.stage === 'proposal_timed_out') {
    liveJourneyState.stages.set('committed', { status: 'failed', note: st.stage === 'proposal_timed_out' ? 'timeout (no quorum)' : 'rejected' });
   } else if (st.stage === 'responded') {
    const ok = tr.http_status > 0 && tr.http_status < 500 && tr.outcome === 'committed';
    liveJourneyState.stages.set('responded', { status: ok ? 'done' : 'failed', note: `HTTP ${tr.http_status} · ${fmtNs(tr.total_duration_ns)}` });
   }
  }
  renderJourney();
 }

 window.liveJourney = {
  start(reqId, op, key) {
   liveJourneyState.reqId = reqId;
   liveJourneyState.op = op;
   liveJourneyState.key = key;
   liveJourneyState.term = null;
   liveJourneyState.logIndex = null;
   liveJourneyState.nodeId = '';
   liveJourneyState.stages = new Map([['received', { status: 'done', note: `${op} sent` }]]);
   liveJourneyState.peers = new Map();
   renderJourney();
  },
  onEvent(ev) {
   if (!liveJourneyState.reqId || ev.request_id !== liveJourneyState.reqId) return;
   liveJourneyState.nodeId = ev.node_id || liveJourneyState.nodeId;
   if (ev.term > 0) liveJourneyState.term = ev.term;
   if (ev.type === 'proposal_accepted') {
    liveJourneyState.logIndex = ev.attributes?.log_index || liveJourneyState.logIndex;
    liveJourneyState.stages.set('proposed', { status: 'done', note: `Idx #${liveJourneyState.logIndex} · T${ev.term}` });
    // Leader WAL append precedes proposal_accepted cleanly in real execution.
    if (!liveJourneyState.stages.has('wal_appended')) {
     const recentWal = [...window.recentClusterEvents].reverse().find(w =>
      w.type === 'wal_entries_appended' && w.node_id === ev.node_id &&
      w.attributes?.first_index <= liveJourneyState.logIndex && w.attributes?.last_index >= liveJourneyState.logIndex
     );
     if (recentWal) {
      liveJourneyState.stages.set('wal_appended', { status: 'done', note: recentWal.duration_ns > 0 ? fmtNs(recentWal.duration_ns) : 'fsynced' });
     }
    }
   } else if (ev.type === 'append_entries_sent' && ev.peer_id) {
    if (!liveJourneyState.peers.has(ev.peer_id)) liveJourneyState.peers.set(ev.peer_id, {});
    if (!liveJourneyState.stages.has('replicated')) {
     liveJourneyState.stages.set('replicated', { status: 'active', note: `replicating (${liveJourneyState.peers.size})` });
    }
   } else if (ev.type === 'append_entries_response' && ev.peer_id) {
    const ok = ev.attributes?.success !== false;
    liveJourneyState.peers.set(ev.peer_id, { ack: ok, matchedIndex: ev.attributes?.matched_index, durationNs: ev.duration_ns || 0 });
    const acks = [...liveJourneyState.peers.values()].filter(p => p.ack === true).length;
    liveJourneyState.stages.set('replicated', { status: ok ? 'done' : 'failed', note: `${acks} peer ACK (${fmtNs(ev.duration_ns)})` });
   } else if (ev.type === 'request_committed') {
    liveJourneyState.stages.set('committed', { status: 'done', note: `quorum · ${fmtNs(ev.duration_ns)}` });
   } else if (ev.type === 'entry_applied') {
    liveJourneyState.stages.set('applied', { status: 'done', note: ev.duration_ns > 0 ? fmtNs(ev.duration_ns) : `idx #${ev.attributes?.index ?? '?'}` });
   }
   renderJourney();
  },
  async finish(reqId, ok, statusOrErr) {
   if (liveJourneyState.reqId !== reqId) return;
   if (!liveJourneyState.stages.has('responded')) {
    liveJourneyState.stages.set('responded', {
     status: ok ? 'done' : 'failed',
     note: ok ? 'acknowledged' : String(statusOrErr || 'error').slice(0, 32)
    });
    renderJourney();
   }
   // Fetch authoritative sorted RequestTrace (retry briefly if async SSE stages are still landing).
   for (let attempt = 0; attempt < 4; attempt++) {
    await new Promise(r => setTimeout(r, attempt === 0 ? 90 : 140));
    try {
     const res = await request(`cluster/traces?request_id=${encodeURIComponent(reqId)}`);
     const tr = res.traces?.[0];
     if (tr) {
      applyTraceToJourney(tr);
      const hasTerminal = tr.stages?.some(s => s.stage === 'applied' || s.stage === 'proposal_timed_out' || s.stage === 'proposal_rejected');
      if (hasTerminal) break;
     }
    } catch (_) { break; }
   }
   if (toolVisible('trace-waterfall')) refreshTraces();
  }
 };

 function connectSSE() {
  if (location.protocol === 'file:' || typeof EventSource === 'undefined') return;
  if (sseSource) { sseSource.close(); sseSource = null; }
  // Always receive real SSE events on the client bus so topology animations reflect
  // actual heartbeats too; #sse-exclude-heartbeats controls the log feed display only.
  const sinceParam = lastEventId > 0 ? `?since=${lastEventId}` : '?initial=recent';
  const url = `/demo/api/cluster/events${sinceParam}`;
  const statusEl = $('sse-status');
  if (statusEl) { statusEl.textContent = 'Connecting…'; statusEl.className = 'badge info'; }

  sseSource = new EventSource(url);
  let lastBadgeUpdate = -Infinity;
  sseSource.addEventListener('raft_event', e => {
   try {
    const ev = JSON.parse(e.data);
    if (ev.id > lastEventId) lastEventId = ev.id;
    if (statusEl && !document.hidden && toolVisible('sse-feed') && performance.now()-lastBadgeUpdate >= 250) {
     lastBadgeUpdate = performance.now();
     statusEl.textContent = `Live · #${lastEventId}`; statusEl.className = 'badge ok';
    }
    appendEventRow(ev);
    window.liveJourney?.onEvent(ev);
    if (structuralEvents.has(ev.type)) scheduleClusterRefresh();
    window.dispatchEvent(new CustomEvent('raftkv:eventsupdate', { detail: { event: ev } }));
   } catch (_) {}
  });
  sseSource.addEventListener('heartbeat', e => {
   try {
    const hb = JSON.parse(e.data);
    if (statusEl) { statusEl.textContent = `Live · #${lastEventId}`; statusEl.className = 'badge ok'; }
    if (hb.stats && $('sse-stats')) {
     const s = hb.stats;
     $('sse-stats').textContent = `Emitted ${s.emitted_total} · Buffered ${s.buffered}/${s.capacity} · Evicted ${s.ring_evicted_total}`;
    }
   } catch (_) {}
  });
  sseSource.addEventListener('events_dropped', e => {
   try {
    const d = JSON.parse(e.data);
    totalDropped += d.dropped || 0;
    if ($('sse-drops')) { $('sse-drops').textContent = `Drops: ${totalDropped}`; $('sse-drops').className = 'badge warn'; }
   } catch (_) {}
  });
  sseSource.addEventListener('stream_gap', e => {
   try {
    const g = JSON.parse(e.data);
    appendEventRow({ id: lastEventId, timestamp: new Date().toISOString(), node_id: 'bridge', category: 'bridge', type: 'stream_gap', attributes: g });
   } catch (_) {}
  });
  sseSource.onerror = () => {
   if (statusEl) { statusEl.textContent = 'Reconnecting…'; statusEl.className = 'badge warn'; }
  };
 }

 $('sse-exclude-heartbeats')?.addEventListener('change', rerenderFeed);
 $('sse-filter-node')?.addEventListener('change', rerenderFeed);
 $('sse-filter-category')?.addEventListener('change', rerenderFeed);
 $('sse-pause')?.addEventListener('click', () => {
  ssePaused = !ssePaused;
  $('sse-pause').textContent = ssePaused ? 'Resume stream' : 'Pause stream';
  if (!ssePaused) rerenderFeed();
 });
 $('sse-clear')?.addEventListener('click', () => {
  $('sse-feed')?.replaceChildren(clusterText('div', 'View cleared. Waiting for next event…', 'subdued'));
 });

 function renderTraceWaterfall(trace) {
  const box = $('trace-waterfall'), heading = $('trace-detail-heading');
  if (!box) return;
  if (!trace) {
   box.replaceChildren(clusterText('p', 'Select a trace to inspect pipeline stage timestamps.', 'subdued'));
   return;
  }
  if (heading) heading.textContent = `${trace.request_id} · ${trace.method || 'OP'} ${trace.key || ''} · ${trace.outcome} (${fmtNs(trace.total_duration_ns)})`;
  box.replaceChildren();
  const stages = trace.stages || [];
  const t0 = stages.length > 0 ? Date.parse(stages[0].timestamp) : Date.parse(trace.started_at);
  const totalNs = Math.max(1, trace.total_duration_ns || 1000000);
  for (const st of stages) {
   const row = document.createElement('div'); row.className = 'wf-stage';
   const relMs = Number.isFinite(t0) ? Math.max(0, Date.parse(st.timestamp) - t0) : 0;
   const pct = st.duration_ns > 0 ? Math.min(100, Math.max(4, Math.round((st.duration_ns / totalNs) * 100))) : 8;
   const barWrap = document.createElement('div'); barWrap.className = 'wf-bar-wrap';
   const bar = document.createElement('div'); bar.className = 'wf-bar'; bar.style.width = pct + '%';
   barWrap.append(bar);
   const meta = st.duration_ns > 0 ? fmtNs(st.duration_ns) : `+${relMs} ms`;
   const extra = st.details ? ' · ' + Object.entries(st.details).map(([k, v]) => `${k}=${v}`).join(' ') : '';
   const label = clusterText('strong', st.stage + (st.details?.peer_id ? ` (${st.details.peer_id})` : ''));
   label.title = (st.node_id ? `[${st.node_id}]` : '') + extra;
   row.append(label, barWrap, clusterText('span', meta, 'mono subdued'));
   box.append(row);
  }
 }

 async function refreshTraces() {
  try {
   const res = await request('cluster/traces?limit=40');
   cachedTraces = res.traces || [];
   const list = $('trace-list');
   if (!list) return;
   list.replaceChildren();
   if (cachedTraces.length === 0) {
    list.append(clusterText('div', 'No traced requests recorded yet.', 'card-body subdued'));
    renderTraceWaterfall(null);
    return;
   }
   if (!selectedTraceId || !cachedTraces.some(t => t.request_id === selectedTraceId)) {
    selectedTraceId = cachedTraces[0].request_id;
   }
   for (const tr of cachedTraces) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'trace-item' + (tr.request_id === selectedTraceId ? ' active' : '');
    const left = clusterText('span', `${tr.method || 'KV'} ${tr.key || tr.request_id}`);
    const badge = clusterText('span', `${tr.outcome} · ${fmtNs(tr.total_duration_ns)}`, 'badge ' + (tr.outcome === 'committed' ? 'ok' : tr.outcome === 'redirected' ? 'warn' : 'err'));
    btn.append(left, badge);
    btn.onclick = () => { selectedTraceId = tr.request_id; renderTraceWaterfall(tr); refreshTracesSelectionOnly(); };
    list.append(btn);
   }
   renderTraceWaterfall(cachedTraces.find(t => t.request_id === selectedTraceId));
  } catch (_) {}
 }

 function refreshTracesSelectionOnly() {
  document.querySelectorAll('#trace-list .trace-item').forEach((el, idx) => {
   el.classList.toggle('active', cachedTraces[idx]?.request_id === selectedTraceId);
  });
 }

 window.selectTraceById = async id => {
  selectedTraceId = id;
  await refreshTraces();
 };

 $('trace-refresh')?.addEventListener('click', refreshTraces);
 $('trace-run-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const leader = clusterLeader();
  if (!leader) { toast('No reachable leader for traced command.', true); return; }
  const op = $('trace-op').value, key = $('trace-key').value, value = $('trace-value').value;
  const reqId = 'tr-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 6);
  window.liveJourney?.start(reqId, op, key);
  try {
   const res = await requestDetailed('cluster/command', { node: leader.peer.id, operation: op, key, value }, { 'X-Request-ID': reqId });
   selectedTraceId = res.requestId || reqId;
   window.liveJourney?.finish(selectedTraceId, true, res);
   toast(`Traced ${op} acknowledged (${selectedTraceId})`);
   setTimeout(refreshTraces, 180);
  } catch (err) {
   window.liveJourney?.finish(reqId, false, err.message);
   toast(err.message, true);
   setTimeout(refreshTraces, 180);
  }
 });

 async function refreshStorageInspector(explicitNode) {
  const nodeId = explicitNode || $('storage-node-select')?.value;
  if (!nodeId) return;
  const from = $('log-from-index')?.value || '';
  const kindF = $('log-filter-kind')?.value || '';
  try {
   const [logRes, walRes] = await Promise.all([
    request(`cluster/logs?node=${encodeURIComponent(nodeId)}${from ? '&from=' + encodeURIComponent(from) : ''}&limit=150`),
    request(`cluster/wal?node=${encodeURIComponent(nodeId)}`)
   ]);
   const tbody = $('log-table-body');
   const badge = $('log-summary-badge');
   if (badge) badge.textContent = `${logRes.node_id} · Base ${logRes.base_index} · Last ${logRes.last_index} · Commit ${logRes.commit_index} · Applied ${logRes.last_applied}`;
   if ($('storage-commit-split')) {
    const baseIdx = logRes.base_index || 0;
    const commitIdx = logRes.commit_index || 0;
    const lastIdx = logRes.last_index || 0;
    const committedSuffix = Math.max(0, Math.min(commitIdx, lastIdx) - baseIdx);
    const uncommittedTail = Math.max(0, lastIdx - commitIdx);
    $('storage-commit-split').textContent = `Compacted in snapshot: 1..${baseIdx} · Committed WAL suffix: ${committedSuffix} · Uncommitted tail: ${uncommittedTail} (${uncommittedTail === 0 ? 'all suffix entries committed' : 'pending quorum commit'})`;
   }
   if (tbody) {
    tbody.replaceChildren();
    const rows = (logRes.entries || []).filter(e => !kindF || e.kind === kindF);
    if (rows.length === 0) {
     const tr = document.createElement('tr'), td = document.createElement('td');
     td.colSpan = 7; td.className = 'subdued'; td.textContent = 'No log entries in active suffix (entries may be compacted into snapshot).';
     tr.append(td); tbody.append(tr);
    } else {
     for (const entry of rows) {
      const tr = document.createElement('tr');
      const summary = entry.kind === 'command'
       ? `${entry.operation || ''} ${entry.key || ''}`
       : entry.kind === 'configuration'
        ? `${entry.member_op || ''} ${entry.member_id || ''}`
        : 'leader noop';
      const tdCommitted = document.createElement('td');
      tdCommitted.append(clusterText('span', entry.committed ? 'yes' : 'no', entry.committed ? 'badge ok' : 'badge warn'));
      const tdApplied = document.createElement('td');
      tdApplied.append(clusterText('span', entry.applied ? 'yes' : 'no', entry.applied ? 'badge ok' : 'badge'));
      tr.append(
       clusterText('td', String(entry.index), 'mono'),
       clusterText('td', String(entry.term), 'mono'),
       clusterText('td', entry.kind),
       clusterText('td', summary, 'mono'),
       clusterText('td', `${entry.size_bytes} B`, 'mono'),
       tdCommitted,
       tdApplied
      );
      tbody.append(tr);
     }
    }
   }

   const w = walRes.wal || {}, sn = walRes.snapshot || {};
   const walBadge = $('wal-health-badge');
   if (walBadge) {
    walBadge.textContent = w.poisoned ? 'POISONED' : w.closed ? 'Closed' : 'Healthy';
    walBadge.className = 'status-tag ' + (w.poisoned ? 'failed' : 'passed');
   }
   if ($('wal-details')) {
    $('wal-details').replaceChildren();
    for (const [k, v] of [
     ['Magic Header', w.magic_header || '—'],
     ['File Size', `${w.file_size_bytes ?? 0} bytes`],
     ['HardState Term / Vote', w.hard_state ? `T${w.hard_state.Term} · ${w.hard_state.VotedFor || 'none'}` : '—'],
     ['Suffix Entries', `${w.active_suffix_entries ?? 0} (${w.first_suffix_index ?? 0}..${w.last_suffix_index ?? 0})`],
     ['Record Frames (HS / App / Snap)', `${w.hard_state_records ?? 0} / ${w.append_records ?? 0} / ${w.snapshot_records ?? 0}`],
     ['Compactions / Trimmed Tail', `${w.compactions_total ?? 0} / ${w.trimmed_tail_bytes ?? 0} B`],
     ['Sync Count', String(w.sync_count ?? 0)],
     ['Sync Latency (Last / Avg / Max)', `${fmtNs(w.sync_last_ns)} / ${fmtNs(w.sync_avg_ns)} / ${fmtNs(w.sync_max_ns)}`]
    ]) $('wal-details').append(clusterText('dt', k), clusterText('dd', v));
   }

   const snapBadge = $('snapshot-health-badge');
   if (snapBadge) {
    snapBadge.textContent = sn.has_snapshot ? `Index ${sn.last_included_index}` : 'None yet';
    snapBadge.className = 'status-tag ' + (sn.has_snapshot ? 'passed' : 'neutral');
   }
   if ($('snapshot-details')) {
    $('snapshot-details').replaceChildren();
    for (const [k, v] of [
     ['Has Snapshot', sn.has_snapshot ? 'Yes' : 'No'],
     ['Included Index / Term', `${sn.last_included_index ?? 0} / ${sn.last_included_term ?? 0}`],
     ['Payload / Config Bytes', `${sn.data_bytes ?? 0} B / ${sn.config_bytes ?? 0} B`],
     ['Keys Captured', String(sn.key_count ?? 0)],
     ['Peers in Snapshot', (sn.peers || []).map(p => p.id + (p.learner ? '(L)' : '')).join(', ') || '—'],
     ['Retired IDs', (sn.removed || []).join(', ') || 'none']
    ]) $('snapshot-details').append(clusterText('dt', k), clusterText('dd', v));
   }
  } catch (err) { toast(err.message, true); }
 }

 window.refreshStorageInspector = refreshStorageInspector;
 $('storage-refresh')?.addEventListener('click', () => refreshStorageInspector());
 $('storage-node-select')?.addEventListener('change', () => refreshStorageInspector());
 $('log-filter-kind')?.addEventListener('change', () => refreshStorageInspector());
 async function runStorageVerification() {
  const btn = $('storage-verify-btn'), tag = $('storage-verify-status'), box = $('storage-verify-results');
  if (!box) return null;
  if (btn) btn.disabled = true;
  if (tag) { tag.textContent = 'Running…'; tag.className = 'status-tag'; }
  try {
   const rep = await request('cluster/storage/verify', {});
   box.replaceChildren();
   for (const c of (rep.checks || [])) {
    const row = document.createElement('div'); row.className = 'verify-row';
    row.append(
     clusterText('strong', c.name),
     clusterText('span', c.passed ? 'PASS' : 'FAIL', 'badge ' + (c.passed ? 'ok' : 'err')),
     clusterText('span', `${c.duration_ms} ms`, 'mono subdued'),
     clusterText('span', c.passed ? c.evidence : (c.error || 'Failed'), 'subdued')
    );
    box.append(row);
   }
   if (tag) {
    tag.textContent = `${rep.overall} (${rep.passed_count}/${rep.total_count} · ${rep.duration_ms} ms)`;
    tag.className = 'status-tag ' + (rep.overall === 'PASSED' ? 'passed' : 'failed');
   }
   toast(`Storage verification ${rep.overall}: ${rep.passed_count}/${rep.total_count} checks passed.`);
   return rep;
  } catch (err) {
   if (tag) { tag.textContent = 'Failed'; tag.className = 'status-tag failed'; }
   toast(err.message, true);
   throw err;
  } finally { if (btn) btn.disabled = false; }
 }
 window.raftkvRunStorageVerify = runStorageVerification;
 $('storage-verify-btn')?.addEventListener('click', () => { runStorageVerification().catch(() => {}); });

 window.addEventListener('raftkv:clusterupdate', ev => syncNodeSelectors(ev.detail?.rows || []));
 window.addEventListener('raftkv:presenttool', () => {
  if (toolVisible('storage-refresh') && $('storage-node-select').value) refreshStorageInspector();
  if (toolVisible('trace-waterfall')) refreshTraces();
  if (toolVisible('sse-feed') && !ssePaused) rerenderFeed();
 });
 window.addEventListener('raftkv:viewchange', ev => {
  if (ev.detail?.view === 'observability') {
   if (!ssePaused) rerenderFeed();
   refreshTraces();
  }
  if (ev.detail?.view === 'storage') refreshStorageInspector();
 });

 document.addEventListener('visibilitychange', () => {
  if (!document.hidden && toolVisible('sse-feed') && !ssePaused) rerenderFeed();
 });

 if (location.protocol !== 'file:') {
  request('cluster/capabilities').then(caps => {
   if (caps && caps.observability_sse) connectSSE();
   else if ($('sse-status')) { $('sse-status').textContent = 'Unavailable'; $('sse-status').className = 'badge'; }
  }).catch(() => {
   if ($('sse-status')) { $('sse-status').textContent = 'Standalone mode'; $('sse-status').className = 'badge'; }
  });
 }
})();
