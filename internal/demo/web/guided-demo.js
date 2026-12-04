'use strict';
(function () {
 const STEPS = [
  { id: 1, title: 'Cluster startup & leader election', view: 'cluster', desc: 'Verify voting quorum, current term, and elected Raft leader across real nodes.' },
  { id: 2, title: 'Replicated PUT / GET / DELETE', view: 'cluster', desc: 'Commit PUT, verify exact GET readback, and confirm DELETE -> 404 consistency.' },
  { id: 3, title: 'Live request lifecycle & RPC animations', view: 'observability', desc: 'Trace live PUT stages across WAL append, peer AppendEntries/ACK packets, commit, and apply.' },
  { id: 4, title: 'Learner admission & promotion', view: 'cluster', desc: 'Spawn a local node, admit as learner, sync log/snapshot, promote via joint consensus, and finalize.' },
  { id: 5, title: 'Leader crash & re-election', view: 'cluster', desc: 'Crash the active managed leader, watch majority elect a new leader, restart old leader, and clean up temp node.' },
  { id: 6, title: 'Network partition & minority rejection', view: 'faults', desc: 'Isolate current leader into a minority partition, confirm minority write rejection while majority commits.' },
  { id: 7, title: 'Partition healing & log reconciliation', view: 'cluster', desc: 'Heal injected partition, watch old leader step down and catch up to full applied parity.' },
  { id: 8, title: 'WAL recovery, snapshots & log compaction', view: 'storage', desc: 'Inspect WAL headers, snapshot boundaries, compacted log prefixes, and live follower restart replay.' },
  { id: 9, title: 'Storage durability verification', view: 'storage', desc: 'Run isolated Phase 5 disk WAL, partial-write trim, CRC corruption, snapshot, and crash recovery checks.' },
  { id: 10, title: 'Automated Raft invariant verification', view: 'verification', desc: 'Run all live assertions + 13 backend property & fault simulation checks including Leader Append-Only.' },
  { id: 11, title: 'Performance benchmarking & evidence export', view: 'performance', desc: 'Compare Healthy vs Partitioned vs Artificial Latency throughput/latencies and export final JSON/Markdown evidence.' }
 ];

 const state = {
  running: false,
  stopRequested: false,
  nextIdx: 0,
  results: STEPS.map(s => ({ id: s.id, title: s.title, status: 'PENDING', durationMs: 0, evidence: 'Waiting to run.' })),
  caps: null,
  cleanup: {
   createdTempNode: null,
   faultsInjected: false,
   stoppedNodes: new Set(),
   tempKeys: new Set()
  },
  evidence: {
   startedAt: null,
   completedAt: null,
   clusterSummary: '',
   storageReport: null,
   verificationReport: null,
   benchmarkReport: null,
   steps: []
  }
 };

 const pause = ms => new Promise(r => setTimeout(r, ms));
 function nowIso() { return new Date().toISOString(); }

 async function waitFor(predicate, label, timeoutMs = 18000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
   if (state.stopRequested) throw new Error('Demonstration stopped by user');
   await refreshCluster();
   const val = predicate();
   if (val) return val;
   await pause(280);
  }
  throw new Error(`${label} timed out after ${Math.round(timeoutMs / 1000)}s`);
 }

 async function loadCaps() {
  if (!state.caps) {
   try { state.caps = await request('cluster/capabilities'); } catch (_) { state.caps = {}; }
  }
  return state.caps;
 }

 function downloadText(name, mime, text) {
  const url = URL.createObjectURL(new Blob([text], { type: mime }));
  const a = document.createElement('a'); a.href = url; a.download = name; a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
 }

 function formatDemoEvidenceMarkdown() {
  const lines = [
   '# Dynamic Raft KV — Phase 8 Automated Demonstration Evidence',
   '',
   `- **Started:** ${state.evidence.startedAt || nowIso()}`,
   `- **Completed:** ${state.evidence.completedAt || nowIso()}`,
   `- **Final Cluster Summary:** ${state.evidence.clusterSummary || summarizeCluster(clusterRows || []).message}`,
   '',
   '## Guided Demonstration Steps (11 / 11)',
   '',
   '| # | Step | Status | Duration | Evidence |',
   '|---:|---|---|---:|---|'
  ];
  for (const r of state.results) {
   const ev = String(r.evidence || '').replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
   lines.push(`| ${r.id} | ${r.title} | ${r.status} | ${r.durationMs} ms | ${ev} |`);
  }
  if (state.evidence.storageReport) {
   const sr = state.evidence.storageReport;
   lines.push('', `## Phase 5 Storage Verification`, '', `- **Result:** ${sr.overall} (${sr.passed_count}/${sr.total_count} in ${sr.duration_ms} ms)`);
  }
  if (state.evidence.verificationReport) {
   lines.push('', formatVerificationReportMarkdown(state.evidence.verificationReport));
  }
  if (state.evidence.benchmarkReport) {
   lines.push('', formatBenchmarkReportMarkdown(state.evidence.benchmarkReport));
  }
  lines.push('');
  return lines.join('\n');
 }

 function renderDemoUI() {
  const list = $('guided-demo-steps'), st = $('guided-demo-status'), dock = $('guided-demo-dock'), dockTxt = $('guided-demo-dock-text');
  const passed = state.results.filter(r => r.status === 'PASS').length;
  const failed = state.results.filter(r => r.status === 'FAIL').length;
  const skipped = state.results.filter(r => r.status === 'SKIP').length;
  if (st) {
   st.textContent = state.running
    ? `Running step ${Math.min(11, state.nextIdx + 1)}/11…`
    : failed > 0 ? `FAILED (${passed} PASS · ${failed} FAIL)`
    : passed > 0 ? `Completed (${passed}/11 PASS${skipped ? `, ${skipped} SKIP` : ''})` : 'Ready (11 steps)';
   st.className = 'status-tag ' + (failed > 0 ? 'failed' : passed === STEPS.length ? 'passed' : '');
  }
  if (dock && dockTxt) {
   dock.hidden = !(state.running || passed > 0 || failed > 0);
   const activeStep = STEPS[Math.min(STEPS.length - 1, state.nextIdx)];
   dockTxt.textContent = state.running
    ? `Guided Demo [${activeStep.id}/11]: ${activeStep.title} — ${activeStep.desc}`
    : `Guided Demo: ${passed}/11 passed${failed ? `, ${failed} failed` : ''}${skipped ? `, ${skipped} skipped` : ''}.`;
  }
  if (list) {
   list.replaceChildren();
   for (let i = 0; i < STEPS.length; i++) {
    const s = STEPS[i], r = state.results[i];
    const row = document.createElement('div');
    row.className = 'verify-row';
    const cls = r.status === 'PASS' ? 'ok' : r.status === 'SKIP' ? 'warn' : r.status === 'FAIL' ? 'err' : '';
    const titleEl = clusterText('strong', `${s.id}. ${s.title}`);
    titleEl.style.cursor = 'pointer';
    titleEl.onclick = () => showView(s.view);
    row.append(
     titleEl,
     clusterText('span', r.status, 'badge ' + cls),
     clusterText('span', `${r.durationMs} ms`, 'mono subdued'),
     clusterText('span', r.evidence, 'subdued')
    );
    list.append(row);
   }
  }
  const hasAnyEvidence = passed > 0 || !!state.evidence.verificationReport || !!state.evidence.benchmarkReport;
  if ($('guided-demo-export-json')) $('guided-demo-export-json').disabled = !hasAnyEvidence;
  if ($('guided-demo-export-md')) $('guided-demo-export-md').disabled = !hasAnyEvidence;
  if ($('guided-demo-run-all')) $('guided-demo-run-all').disabled = state.running;
  if ($('guided-demo-next')) $('guided-demo-next').disabled = state.running || state.nextIdx >= STEPS.length;
  if ($('guided-demo-stop')) $('guided-demo-stop').disabled = !state.running;
  if ($('guided-demo-recover')) $('guided-demo-recover').disabled = state.running;
 }

 async function safeCmd(nodeId, operation, key, value, reqId) {
  const headers = reqId ? { 'X-Request-ID': reqId } : {};
  return await requestDetailed('cluster/command', { node: nodeId, operation, key, value }, headers);
 }

 async function removeTempNodeCleanly(id) {
  if (!id) return;
  await refreshCluster();
  const leader = clusterLeader();
  if (!leader) return;
  const isMember = leader.status.peers.some(p => p.id === id);
  if (isMember) {
   await waitFor(() => {
    const l = clusterLeader();
    return l && !l.status.membership_pending;
   }, 'stable membership before cleanup', 15000);
   await request('cluster/membership/transition', { action: 'remove', member: id, timeout_ms: 20000 });
  }
  try { await request('cluster/process', { action: 'crash', id }); } catch (_) {}
  state.cleanup.createdTempNode = null;
  await refreshCluster();
 }

 async function safeRecoverCluster(notes) {
  const logNote = msg => { if (notes) notes.push(msg); };
  const caps = await loadCaps();
  if (caps.fault_injection) {
   try {
    await request('cluster/faults', { action: 'heal' });
    state.cleanup.faultsInjected = false;
    logNote('healed active faults');
   } catch (e) { logNote('fault heal err: ' + e.message); }
  }
  if (caps.local_processes) {
   for (const id of [...state.cleanup.stoppedNodes]) {
    try {
     await request('cluster/process', { action: 'restart', id });
     state.cleanup.stoppedNodes.delete(id);
     logNote(`restarted ${id}`);
    } catch (e) { logNote(`restart ${id} err: ${e.message}`); }
   }
   await refreshCluster();
   // Restart any offline bootstrap/existing managed member excluding already-retired IDs.
   const l = clusterLeader();
   const retired = new Set(l?.diagnostics?.retired_ids || []);
   for (const row of (clusterRows || [])) {
    if (row.managed && !row.status && !retired.has(row.peer.id) && row.peer.id !== state.cleanup.createdTempNode) {
     if (l?.status?.peers?.some(p => p.id === row.peer.id)) {
      try {
       await request('cluster/process', { action: 'restart', id: row.peer.id });
       logNote(`restored offline member ${row.peer.id}`);
      } catch (_) {}
     }
    }
   }
   if (state.cleanup.createdTempNode) {
    try {
     await removeTempNodeCleanly(state.cleanup.createdTempNode);
     logNote('cleaned temporary demo node');
    } catch (e) { logNote('temp node cleanup: ' + e.message); }
   }
  }
  await refreshCluster();
  const l = clusterLeader();
  if (l && state.cleanup.tempKeys.size > 0) {
   for (const k of [...state.cleanup.tempKeys]) {
    try {
     await safeCmd(l.peer.id, 'DELETE', k);
     state.cleanup.tempKeys.delete(k);
    } catch (_) {}
   }
  }
 }

 // Observation waits are outside protocol deadlines. Raft continues normally.
 async function observe(message) {
  if ($('guided-pace').value !== 'slow') return;
  const seconds=Math.min(60,Math.max(1,Number($('guided-dwell').value)||8));
  const deadline=performance.now()+1000*seconds;
  while(performance.now()<deadline && $('guided-pace').value==='slow'){
   if(state.stopRequested)throw Error('Demonstration stopped by user');
   const text=message+' · '+Math.ceil((deadline-performance.now())/1000)+' s';
   $('guided-demo-status').textContent=text;
   $('guided-demo-dock-text').textContent=text;
   await pause(150);
  }
 }
 async function executeStep(stepIndex) {
  const step = STEPS[stepIndex];
  const res = state.results[stepIndex];
  const t0 = performance.now();
  const caps = await loadCaps();
  showView(step.view);
  res.status = 'RUNNING';
  res.evidence = step.desc;
  renderDemoUI();

  try {
   let out = { status: 'PASS', evidence: '' };
   await observe(step.title+' — '+step.desc);

   if (step.id === 1) {
    await safeRecoverCluster();
    const leader = await waitFor(() => clusterLeader(), 'leader election', 45000);
    const summary = summarizeCluster(clusterRows || []);
    if (summary.quorumLost) throw new Error('Quorum not healthy: ' + summary.message);
    out.evidence = `Leader ${leader.peer.id} active at term ${leader.status.term}; ${summary.available}/${summary.required} voters communicating.`;
   }

   else if (step.id === 2) {
    const leader = await waitFor(() => clusterLeader(), 'leader for CRUD');
    const key = `guided-crud-${Date.now()}`;
    const val = `raft-replicated-${Math.random().toString(36).slice(2, 7)}`;
    state.cleanup.tempKeys.add(key);
    await safeCmd(leader.peer.id, 'PUT', key, val);
    await observe('PUT acknowledged. Inspect the commit and applied indices before GET.');
    const got = await safeCmd(leader.peer.id, 'GET', key);
    if (!got.data.found || got.data.value !== val) throw new Error('GET readback mismatch');
    await safeCmd(leader.peer.id, 'DELETE', key);
    state.cleanup.tempKeys.delete(key);
    const missing = await fetch('/demo/api/cluster/command', {
     method: 'POST', headers: { 'Content-Type': 'application/json' },
     body: JSON.stringify({ node: leader.peer.id, operation: 'GET', key }),
     signal: AbortSignal.timeout(8000)
    });
    if (missing.status !== 404) throw new Error(`Expected GET 404 after DELETE, got ${missing.status}`);
    out.evidence = `Committed PUT -> exact GET (${val}) -> DELETE -> verified GET 404 on leader ${leader.peer.id}.`;
   }

   else if (step.id === 3) {
    showView('cluster');
    const leader = await waitFor(() => clusterLeader(), 'leader for trace');
    const key = `guided-trace-${Date.now()}`;
    const reqId = `guided-${Date.now().toString(36)}`;
    state.cleanup.tempKeys.add(key);
    window.liveJourney?.start(reqId, 'PUT', key);
    const putRes = await safeCmd(leader.peer.id, 'PUT', key, 'traced-rpc', reqId);
    window.liveJourney?.finish(reqId, true, putRes);
    await observe('PUT acknowledged. Follow the stages before opening the waterfall.');
    await pause(200);
    showView('observability');
    await window.selectTraceById?.(reqId);
    const tr = await request(`cluster/traces?request_id=${encodeURIComponent(reqId)}`);
    const stages = (tr.traces?.[0]?.stages || []).map(s => s.stage);
    if (stages.length === 0) throw new Error('No trace stages recorded for guided PUT');
    await safeCmd(leader.peer.id, 'DELETE', key);
    state.cleanup.tempKeys.delete(key);
    out.evidence = `Captured trace ${reqId} (${stages.length} stages: ${stages.join(' -> ')}) & live RPC animations.`;
   }

   else if (step.id === 4) {
    if (!caps.local_processes) {
     out = { status: 'SKIP', evidence: 'Local process manager disabled; start with --demo-node-seed to test live member spawn.' };
    } else {
     await waitFor(() => {
      const l = clusterLeader();
      return l && !l.status.membership_pending;
     }, 'stable membership');
     const peer = await request('cluster/process', { action: 'create' });
     state.cleanup.createdTempNode = peer.id;
     if ($('guided-pace').value==='slow') {
      await safeMembershipTransition('join',peer.id,{manageBusy:false});
      await observe(peer.id+' is admitted as a learner. Inspect its applied index before promotion.');
     }
     const trRes = await safeMembershipTransition('admit_and_promote',peer.id,{manageBusy:false,timeoutMs:25000});
     const stages = Array.isArray(trRes.stages) ? trRes.stages.map(s => s.step).join(' -> ') : 'admit -> sync -> promote';
     await refreshCluster();
     out.evidence = `Created managed node ${peer.id} (${peer.http_address}), admitted as learner, caught up, and promoted via joint consensus (${stages}).`;
    }
   }

   else if (step.id === 5) {
    const oldLeader = await waitFor(() => clusterLeader(), 'leader before crash');
    const voters = oldLeader.status.peers.filter(p => !p.learner);
    const oldRow = (clusterRows || []).find(r => r.peer.id === oldLeader.peer.id);
    if (voters.length < 3) {
     throw new Error('Need >=3 voters to survive leader crash safely');
    }
    const oldTerm = oldLeader.status.term;
    if (oldRow?.managed && caps.local_processes) {
     const crashedId = oldLeader.peer.id;
     state.cleanup.stoppedNodes.add(crashedId);
     await request('cluster/process', { action: 'crash', id: crashedId });
     const newLeader = await waitFor(() => {
      const l = clusterLeader();
      return l && l.peer.id !== crashedId && l.status.term > oldTerm ? l : null;
     }, 'new leader election', Math.max(18000, 2*(oldLeader.status.election_max_ms || 0)+5000));
     await observe('Majority elected '+newLeader.peer.id+' in term '+newLeader.status.term+'. The former leader is offline.');
     await request('cluster/process', { action: 'restart', id: crashedId });
     state.cleanup.stoppedNodes.delete(crashedId);
     await waitFor(() => {
      const r = (clusterRows || []).find(x => x.peer.id === crashedId)?.status;
      const l = clusterLeader();
      return r && l && r.last_applied >= l.status.commit_index;
     }, 'crashed leader recovery & catch-up', 18000);
     if (state.cleanup.createdTempNode) {
      await removeTempNodeCleanly(state.cleanup.createdTempNode);
     }
     out.evidence = `Crashed managed leader ${crashedId} (T${oldTerm}); majority elected ${newLeader.peer.id} (T${newLeader.status.term}); restarted ${crashedId} and caught up cleanly.`;
    } else if (caps.fault_injection) {
     // External non-managed leader: force leader outage via partition to prove re-election, plus managed crash/restart if available.
     const outId = oldLeader.peer.id;
     state.cleanup.faultsInjected = true;
     await request('cluster/faults', { action: 'partition', node: outId, ttl_seconds: Math.max(15, Math.ceil(3*(oldLeader.status.election_max_ms || 0)/1000)) });
     const newLeader = await waitFor(() => {
      const l = clusterLeader();
      return l && l.peer.id !== outId && l.status.term > oldTerm ? l : null;
     }, 'failover election during leader outage', Math.max(18000, 2*(oldLeader.status.election_max_ms || 0)+5000));
     await request('cluster/faults', { action: 'heal' });
     state.cleanup.faultsInjected = false;
     await waitFor(() => {
      const r = (clusterRows || []).find(x => x.peer.id === outId)?.status;
      return r && !isFullPartition({ fault: (clusterRows || []).find(x => x.peer.id === outId)?.fault }) && r.last_applied >= newLeader.status.commit_index;
     }, 'recovered external leader reconciliation', 15000);
     if (caps.local_processes && state.cleanup.createdTempNode) {
      const cid = state.cleanup.createdTempNode;
      state.cleanup.stoppedNodes.add(cid);
      await request('cluster/process', { action: 'crash', id: cid });
      await request('cluster/process', { action: 'restart', id: cid });
      state.cleanup.stoppedNodes.delete(cid);
      await waitFor(() => {
       const r = (clusterRows || []).find(x => x.peer.id === cid)?.status;
       const l = clusterLeader();
       return r && l && r.last_applied >= l.status.commit_index;
      }, 'managed node crash recovery', 15000);
      await removeTempNodeCleanly(cid);
     }
     out.evidence = `Triggered leader outage on external ${outId} (T${oldTerm}); re-elected ${newLeader.peer.id} (T${newLeader.status.term}), recovered & verified managed node restart cleanly.`;
    } else {
     out = { status: 'SKIP', evidence: 'Leader is externally started and fault injection is disabled; run via run-local-demo launcher for supervised leader crash.' };
    }
   }

   else if (step.id === 6) {
    if (!caps.fault_injection) {
     out = { status: 'SKIP', evidence: 'Fault injection disabled; launch with -EnableFaults or RAFTKV_DEMO_FAULTS=1.' };
    } else {
     const oldLeader = await waitFor(() => clusterLeader(), 'leader before partition');
     const voters = oldLeader.status.peers.filter(p => !p.learner);
     if (voters.length < 3) throw new Error('Need >=3 voters to isolate old leader into minority');
     const oldId = oldLeader.peer.id;
     const oldTerm = oldLeader.status.term;
     state.cleanup.faultsInjected = true;
     await request('cluster/faults', { action: 'partition', node: oldId, ttl_seconds: Math.max(20, Math.ceil(3*(oldLeader.status.election_max_ms || 0)/1000)) });
     const newLeader = await waitFor(() => {
      const l = clusterLeader();
      return l && l.peer.id !== oldId && l.status.term > oldTerm ? l : null;
     }, 'majority failover during partition', Math.max(15000, 2*(oldLeader.status.election_max_ms || 0)+5000));

     // Verify minority node rejects writes safely while majority commits cleanly.
     const minResp = await fetch('/demo/api/cluster/command', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ node: oldId, operation: 'PUT', key: 'guided-minority-blocked', value: 'must-reject' }),
      signal: AbortSignal.timeout(8000)
     });
     if (minResp.ok) throw new Error('Isolated minority leader unexpectedly accepted write!');
     const majKey = `guided-part-${Date.now()}`;
     state.cleanup.tempKeys.add(majKey);
     await safeCmd(newLeader.peer.id, 'PUT', majKey, 'majority-committed');
     out.evidence = `Partitioned ${oldId} (minority rejected PUT with HTTP ${minResp.status}); majority elected ${newLeader.peer.id} (T${newLeader.status.term}) and committed ${majKey}.`;
    }
   }

   else if (step.id === 7) {
    if (!caps.fault_injection) {
     out = { status: 'SKIP', evidence: 'Fault injection disabled; nothing to heal.' };
    } else {
     await request('cluster/faults', { action: 'heal' });
     state.cleanup.faultsInjected = false;
     const l = await waitFor(() => clusterLeader(), 'leader after heal');
     const targetCommit = l.status.commit_index;
     const memberIds = l.status.peers.map(p => p.id);
     await waitFor(() => memberIds.every(id => {
      const r = (clusterRows || []).find(x => x.peer.id === id);
      return r?.status && !isFullPartition(r) && r.status.last_applied >= targetCommit;
     }), 'all nodes healed & reconciled', 15000);
     for (const k of [...state.cleanup.tempKeys]) {
      await safeCmd(l.peer.id, 'DELETE', k);
      state.cleanup.tempKeys.delete(k);
     }
     out.evidence = `Healed faults; all ${memberIds.length} nodes cleared PARTITIONED status and reconciled through commit index ${targetCommit}.`;
    }
   }

   else if (step.id === 8) {
    const leader = await waitFor(() => clusterLeader(), 'leader for WAL/snapshot inspect');
    const logInfo = await request(`cluster/logs?node=${encodeURIComponent(leader.peer.id)}&limit=50`);
    const walInfo = await request(`cluster/wal?node=${encodeURIComponent(leader.peer.id)}`);
    if (walInfo.wal?.magic_header !== 'RAFTKV01' || walInfo.wal?.poisoned) {
     throw new Error('Unexpected or poisoned WAL state on leader');
    }
    window.refreshStorageInspector?.(leader.peer.id);
    // If a managed voter follower can safely restart without losing quorum, demonstrate live WAL replay recovery.
    const followers = leader.status.peers.filter(p => !p.learner && p.id !== leader.peer.id);
    const managedFollower = (clusterRows || []).find(r => r.managed && r.status && followers.some(f => f.id === r.peer.id));
    let recoveryNote = 'inspected WAL + compacted snapshot boundary';
    if (managedFollower && followers.length >= 2) {
     const fid = managedFollower.peer.id;
     state.cleanup.stoppedNodes.add(fid);
     await request('cluster/process', { action: 'crash', id: fid });
     await pause(250);
     await request('cluster/process', { action: 'restart', id: fid });
     state.cleanup.stoppedNodes.delete(fid);
     await waitFor(() => {
      const r = (clusterRows || []).find(x => x.peer.id === fid)?.status;
      return r && r.last_applied >= leader.status.commit_index;
     }, 'follower WAL replay recovery', 15000);
     recoveryNote = `restarted follower ${fid} and verified WAL+Snapshot replay through index ${leader.status.commit_index}`;
    }
    const snapIdx = logInfo.snapshot?.last_included_index ?? 0;
    out.evidence = `WAL ${walInfo.wal.magic_header} healthy (${walInfo.wal.tail_entries ?? 0} tail frames, snapshot idx ${snapIdx}); ${recoveryNote}.`;
   }

   else if (step.id === 9) {
    const rep = await (window.raftkvRunStorageVerify ? window.raftkvRunStorageVerify() : request('cluster/storage/verify', {}));
    state.evidence.storageReport = rep;
    if (!rep || rep.overall !== 'PASSED') {
     throw new Error(`Storage verification failed: ${rep?.passed_count}/${rep?.total_count}`);
    }
    out.evidence = `Passed ${rep.passed_count}/${rep.total_count} isolated disk WAL/corruption/snapshot/crash durability checks (${rep.duration_ms} ms).`;
   }

   else if (step.id === 10) {
    const rep = await (window.raftkvRunVerification ? window.raftkvRunVerification() : null);
    state.evidence.verificationReport = rep;
    if (!rep || rep.overall !== 'PASSED') {
     throw new Error(`Verification suite failed: ${rep?.passedCount}/${rep?.totalCount}`);
    }
    const b = rep.backend;
    out.evidence = `Passed ${rep.passedCount}/${rep.totalCount} live checks + ${b?.passed_count ?? 0}/${b?.total_count ?? 0} backend invariant/simulation checks (seed ${b?.seed ?? '—'}).`;
   }

   else if (step.id === 11) {
    const rep = window.raftkvRunBenchmark
     ? await (async () => {
        if ($('perf-count')) $('perf-count').value = '16';
        if ($('perf-concurrency')) $('perf-concurrency').value = '3';
        if ($('perf-mix')) $('perf-mix').value = 'mixed_crud';
        return await window.raftkvRunBenchmark(caps.fault_injection ? 'compare_all' : 'healthy');
       })()
     : await request('cluster/benchmark', { scenario: caps.fault_injection ? 'compare_all' : 'healthy', mix: 'mixed_crud', operations: 16, concurrency: 3, delay_ms: 25 });
    state.evidence.benchmarkReport = rep;
    state.evidence.completedAt = nowIso();
    state.evidence.clusterSummary = summarizeCluster(clusterRows || []).message;
    state.evidence.steps = state.results.slice();
    const first = rep?.runs?.find(r => !r.skipped);
    out.evidence = rep
     ? `Benchmarked ${(rep.runs || []).filter(r => !r.skipped).length} scenario(s)${first ? ` (${Number(first.throughput_ops_sec).toFixed(1)} ops/s baseline)` : ''}; cleaned ${rep.cleaned_keys ?? 0} keys; final evidence ready.`
     : 'Benchmark did not return a report.';
    if (!rep) throw new Error('Benchmark failed to produce report');
   }

   res.status = out.status;
   res.evidence = out.evidence;
  } catch (err) {
   res.status = 'FAIL';
   res.evidence = err.message;
   // Safe recovery guarantee: never leave faults active or nodes offline when any step fails.
   const recoveryNotes = [];
   await safeRecoverCluster(recoveryNotes);
   if (recoveryNotes.length > 0) {
    res.evidence += ` [Auto-recovered: ${recoveryNotes.join(', ')}]`;
   }
   throw err;
  } finally {
   res.durationMs = Math.round(performance.now() - t0);
   state.evidence.steps = state.results.slice();
   renderDemoUI();
  }
 }

 let hold = false;
 $('guided-hold').onclick = () => {
  hold = !hold;
  $('guided-hold').textContent = hold ? 'Resume sequence' : 'Pause after step';
 };
 async function runAllDemo() {
  if (state.running) return;
  if (state.nextIdx >= STEPS.length) {
   state.nextIdx = 0;
   state.results = STEPS.map(s => ({ id: s.id, title: s.title, status: 'PENDING', durationMs: 0, evidence: 'Waiting to run.' }));
  }
  state.running = true;
  state.stopRequested = false;
  if (!state.evidence.startedAt) state.evidence.startedAt = nowIso();
  renderDemoUI();
  try {
   $('guided-hold').disabled=false;
   while (state.nextIdx < STEPS.length && !state.stopRequested) {
    while(hold && !state.stopRequested) {
     $('guided-demo-status').textContent='Paused before step '+(state.nextIdx+1);
     await pause(150);
    }
    if(state.stopRequested)break;
    await executeStep(state.nextIdx);
    state.nextIdx++;
    await observe(state.results[state.nextIdx-1].evidence);
   }
   if (!state.stopRequested) toast('Phase 8 Guided Demonstration completed cleanly.');
   showView('cluster');
  } catch (err) {
   toast(`Guided demo stopped at step ${state.nextIdx + 1}: ${err.message}`, true);
  } finally {
   hold=false;$('guided-hold').disabled=true;$('guided-hold').textContent='Pause after step';
   await safeRecoverCluster();
   state.running = false;
   state.stopRequested = false;
   renderDemoUI();
  }
 }

 async function stepNextDemo() {
  if (state.running || state.nextIdx >= STEPS.length) return;
  state.running = true;
  state.stopRequested = false;
  if (!state.evidence.startedAt) state.evidence.startedAt = nowIso();
  renderDemoUI();
  try {
   await executeStep(state.nextIdx);
   state.nextIdx++;
  } catch (err) {
   toast(`Step ${state.nextIdx + 1} failed: ${err.message}`, true);
  } finally {
   state.running = false;
   state.stopRequested = false;
   renderDemoUI();
  }
 }

 $('guided-demo-launch-btn')?.addEventListener('click', () => {
  const card = $('guided-demo-card');
  if (card) {
   card.hidden = false;
   card.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
  renderDemoUI();
 });
 $('guided-demo-run-all')?.addEventListener('click', runAllDemo);
 $('guided-demo-next')?.addEventListener('click', stepNextDemo);
 $('guided-demo-stop')?.addEventListener('click', () => { state.stopRequested = true; });
 $('guided-demo-recover')?.addEventListener('click', async () => {
  if (state.running) return;
  const notes = [];
  await safeRecoverCluster(notes);
  state.nextIdx = 0;
  state.results = STEPS.map(s => ({ id: s.id, title: s.title, status: 'PENDING', durationMs: 0, evidence: 'Waiting to run.' }));
  state.evidence = { startedAt: null, completedAt: null, clusterSummary: '', storageReport: null, verificationReport: null, benchmarkReport: null, steps: [] };
  renderDemoUI();
  toast(notes.length ? `Cluster recovered (${notes.join(', ')}).` : 'Cluster healthy and demo reset cleanly.');
 });
 $('guided-demo-dock-cluster')?.addEventListener('click', () => showView('cluster'));
 $('guided-demo-export-json')?.addEventListener('click', () => {
  downloadText('raftkv-phase8-demo-evidence.json', 'application/json', JSON.stringify(state.evidence, null, 2));
 });
 $('guided-demo-export-md')?.addEventListener('click', () => {
  downloadText('raftkv-phase8-demo-evidence.md', 'text/markdown', formatDemoEvidenceMarkdown());
 });

 renderDemoUI();
})();
