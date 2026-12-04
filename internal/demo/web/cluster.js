'use strict';
let clusterRows = [], clusterLoading = false, clusterBusy = false;
window.lastClusterTraceId = '';
const clusterLeader = () => summarizeCluster(clusterRows).leader;
function clusterText(tag, text, className = '') { const e = document.createElement(tag); e.textContent = text; e.className = className; return e; }
function anyClusterViewVisible() {
 return ['view-presenter', 'view-cluster', 'view-faults', 'view-performance', 'view-verification', 'view-observability', 'view-storage'].some(id => !$(id)?.hidden);
}

async function refreshCluster() {
 if (clusterLoading) return; clusterLoading = true;
 try {
  clusterRows = await request('cluster/status');
  const summary = summarizeCluster(clusterRows), leader = summary.leader, status = leader?.status;
  $('cluster-quorum').textContent = summary.message;
  if (anyClusterViewVisible()) { $('connection').textContent = status ? 'Live cluster connected' : 'Waiting for leader'; $('connection').className = 'connection ' + (status ? 'online' : 'offline'); }
  $('cluster-leader').textContent = status?.id || 'No leader';
  $('cluster-term').textContent = status ? 'Term ' + status.term : 'Waiting for quorum / election';
  $('cluster-voters').textContent = status ? status.peers.filter(p => !p.learner).length : '—';
  const outgoingCount = status?.outgoing_voters?.length || 0;
  if ($('cluster-outgoing-note')) {
   $('cluster-outgoing-note').textContent = outgoingCount > 0
    ? `Joint consensus (${outgoingCount} outgoing voters)`
    : 'Learners do not count toward quorum';
  }
  $('cluster-transition').textContent = status ? (status.membership_pending ? 'Changing' : 'Stable') : 'Unknown';
  $('cluster-updated').textContent = 'Updated ' + new Date().toLocaleTimeString();
  const selected = $('cluster-member').value; $('cluster-member').replaceChildren(); $('cluster-nodes').replaceChildren();
  const retiredIDs = new Set(leader?.diagnostics?.retired_ids || []);
  for (const row of clusterRows) {
   const p = row.peer, s = row.status, member = status?.peers.find(m => m.id === row.peer.id);
   const retired = !!(s && !member && retiredIDs.has(p.id));
   const fullPart = !!(s && isFullPartition(row));
   const f = row.fault?.active ? row.fault : null;
   const option = document.createElement('option'); option.value = p.id; option.textContent = p.id; $('cluster-member').append(option);
   const cardRoleCls = !s ? 'offline' : retired ? 'retired' : fullPart ? 'partitioned' : !member && status ? 'not-member' : member?.learner ? 'learner' : (s.role || 'follower');
   const card = clusterText('article', '', 'cluster-node ' + cardRoleCls);
   card.style.cursor = 'pointer';
   card.onclick = ev => { if (ev.target.tagName !== 'BUTTON' && ev.target.tagName !== 'A') window.selectInspectNode?.(p.id); };
   const roleText = !s ? 'Offline' : retired ? 'Retired' : fullPart ? `Partitioned (${s.role})` : !member && status ? 'Not a member' : member?.learner ? 'Learner' : s.role;
   const heading = clusterText('h3', p.id); heading.append(clusterText('span', roleText, 'role')); card.append(heading);
   const dl = document.createElement('dl');
   for (const [k, v] of [['Term', s?.term ?? '—'], ['Log index', row.diagnostics?.LastIndex ?? s?.commit_index ?? '—'], ['Commit index', s?.commit_index ?? '—'], ['Applied index', s?.last_applied ?? '—'], ['Catch-up', s && status ? Math.max(0, status.commit_index - s.last_applied) + ' behind' : '—']]) { dl.append(clusterText('dt', k), clusterText('dd', String(v))); }
   if (f) { dl.append(clusterText('dt', 'Fault'), clusterText('dd', `${f.action}${f.peer ? '->' + f.peer : ''} (${Math.max(1, Math.ceil((f.remaining_ms || 0) / 1000))}s)`)); }
   if (row.diagnostics) { const d = row.diagnostics; for (const [k, v] of [['Pending requests', d.pending], ['Uncommitted entries', d.UncommittedEntries], ['Snapshot index', d.SnapshotIndex]]) dl.append(clusterText('dt', k), clusterText('dd', String(v))); }
   card.append(dl, clusterText('p', p.http_address, 'address'), clusterText('p', 'gRPC ' + p.grpc_address, 'address'));
   if (row.managed) {
    const controls = clusterText('div', '', 'demo-test-actions');
    for (const action of ['crash', 'restart']) {
     const b = clusterText('button', action === 'crash' ? 'Crash process' : 'Restart process', 'button secondary');
     b.onclick = () => processAction(p.id, action);
     controls.append(b);
    }
    if (row.deletable) {
     const delBtn = clusterText('button', 'Delete node', 'button secondary');
     delBtn.onclick = () => window.deleteLocalNode?.(p.id);
     controls.append(delBtn);
    }
    card.append(controls);
   }
   const metrics = document.createElement('a'); metrics.href = p.http_address + '/metrics'; metrics.target = '_blank'; metrics.rel = 'noopener'; metrics.textContent = 'View metrics ↗'; metrics.className = 'address'; card.append(metrics);
   $('cluster-nodes').append(card);
  }
  if (clusterRows.some(r => r.peer.id === selected)) $('cluster-member').value = selected;
  else if (clusterRows.some(r => r.peer.id === 'node4')) $('cluster-member').value = 'node4';
  updateMembershipReadiness();
  window.dispatchEvent(new CustomEvent('raftkv:clusterupdate', { detail: { rows: clusterRows, summary } }));
 } catch (e) {
  clusterRows = []; $('cluster-updated').textContent = e.message; $('cluster-leader').textContent = 'Unavailable';
  $('cluster-term').textContent = 'Status unavailable'; $('cluster-voters').textContent = '—'; $('cluster-transition').textContent = 'Unknown';
  $('cluster-nodes').replaceChildren(); $('cluster-member').replaceChildren();
  $('cluster-quorum').textContent = 'Cannot reach the cluster bridge. Previous observations have been cleared. Check that the demo server is running.';
  if (anyClusterViewVisible()) { $('connection').textContent = 'Cluster unavailable'; $('connection').className = 'connection offline'; }
  window.dispatchEvent(new CustomEvent('raftkv:clusterupdate', { detail: { rows: [], summary: { leader: null, message: e.message } } }));
 } finally { clusterLoading = false; }
}

function updateMembershipReadiness() {
 const el = $('membership-readiness');
 const delBtn = $('delete-node');
 const memberId = $('cluster-member')?.value;
 const row = clusterRows.find(r => r.peer.id === memberId);
 if (delBtn) {
  delBtn.disabled = !row?.deletable || (typeof demonstrationBusy !== 'undefined' && demonstrationBusy);
  delBtn.title = row?.deletable
   ? 'Remove from membership (if needed), stop process, and delete local WAL data'
   : 'Only dynamically created console nodes (local-*) can be deleted from disk';
 }
 if (!el) return;
 const info = membershipHint(clusterRows, memberId);
 el.textContent = memberId ? info.text : '';
}
$('cluster-member')?.addEventListener('change', updateMembershipReadiness);

async function safeMembershipTransition(action, member, options = {}) {
 const manageBusy = options.manageBusy !== false;
 const timeoutMs = options.timeoutMs || 20000;
 if (manageBusy) {
  if (clusterBusy || (typeof demonstrationBusy !== 'undefined' && demonstrationBusy)) return null;
  clusterBusy = true;
  document.querySelectorAll('#cluster-kv button,#cluster-membership button').forEach(b => b.disabled = true);
 }
 $('cluster-result-label').textContent = `Running transition · ${action}`;
 $('inspect-last-trace').hidden = true;
 try {
  if (location.protocol === 'file:') throw new Error('Open http://127.0.0.1:8080/demo/ to use the Go engine.');
  const resp = await fetch('/demo/api/cluster/membership/transition', {
   method: 'POST',
   headers: { 'Content-Type': 'application/json' },
   body: JSON.stringify({ action, member, timeout_ms: timeoutMs }),
   signal: AbortSignal.timeout(timeoutMs + 2000)
  });
  const data = await resp.json();
  if (!resp.ok) throw new Error(data.error || 'Membership transition failed');
  $('cluster-result').textContent = JSON.stringify(data, null, 2);
  $('cluster-result-label').textContent = `Transition complete · ${action} · ${member}`;
  if(action==='join' && manageBusy){
   if($('manual-auto-promote').checked)window.scheduleLearnerPromotion(member);
   else window.dispatchEvent(new CustomEvent('raftkv:learnerfocus',{detail:{id:member,phase:'Admitted'}}));
  }
  if (manageBusy) toast(`Membership ${action} completed (${member}).`);
  return data;
 } catch (e) {
  $('cluster-result').textContent = e.message;
  $('cluster-result-label').textContent = 'Transition blocked / failed';
  if (manageBusy) toast(e.message, true);
  if (!manageBusy) throw e;
  return null;
 } finally {
  if (manageBusy) {
   clusterBusy = false;
   document.querySelectorAll('#cluster-kv button,#cluster-membership button').forEach(b => b.disabled = false);
   await refreshCluster();
  }
 }
}
window.safeMembershipTransition = safeMembershipTransition;

async function clusterCommand(command) {
 if (clusterBusy || (typeof demonstrationBusy !== 'undefined' && demonstrationBusy)) return;
 const leader = clusterLeader(); if (!leader) { toast('No reachable leader. Refresh status and wait for election.', true); return; }
 clusterBusy = true; document.querySelectorAll('#cluster-kv button,#cluster-membership button').forEach(b => b.disabled = true);
 $('cluster-result-label').textContent = 'Waiting for quorum';
 $('inspect-last-trace').hidden = true;
 const isKV = ['PUT', 'GET', 'DELETE'].includes(command.operation);
 const clientReqId = isKV ? ('ui-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 6)) : '';
 if (clientReqId) window.liveJourney?.start(clientReqId, command.operation, command.key);
 try {
  const headers = clientReqId ? { 'X-Request-ID': clientReqId } : {};
  const res = await requestDetailed('cluster/command', { node: leader.peer.id, ...command }, headers);
  $('cluster-result').textContent = JSON.stringify(res.data, null, 2);
  const reqId = res.requestId || clientReqId;
  window.lastClusterTraceId = reqId;
  $('cluster-result-label').textContent = reqId ? `Acknowledged · ${command.operation} · ${reqId}` : `Acknowledged · ${command.operation}`;
  if (reqId && isKV) {
   $('inspect-last-trace').hidden = false;
   window.liveJourney?.finish(reqId, true, res);
  }
  toast(['join', 'promote', 'remove'].includes(command.operation) ? 'Change acknowledged. Check membership status for completion.' : 'Command committed and applied.');
 } catch (e) {
  $('cluster-result').textContent = e.message; $('cluster-result-label').textContent = 'Not acknowledged'; toast(e.message, true);
  if (clientReqId) {
   $('inspect-last-trace').hidden = false;
   window.lastClusterTraceId = clientReqId;
   window.liveJourney?.finish(clientReqId, false, e.message);
  }
 } finally { clusterBusy = false; document.querySelectorAll('#cluster-kv button,#cluster-membership button').forEach(b => b.disabled = false); await refreshCluster(); if (isKV) setTimeout(() => { if (!clusterBusy && anyClusterViewVisible()) refreshCluster(); }, 260); }
}

$('inspect-last-trace')?.addEventListener('click', () => {
 showView('observability');
 if (window.lastClusterTraceId) window.selectTraceById?.(window.lastClusterTraceId);
});
window.refreshCluster = refreshCluster;
$('cluster-refresh').onclick = refreshCluster;
$('cluster-kv').onsubmit = e => { e.preventDefault(); clusterCommand({ operation: $('cluster-operation').value, key: $('cluster-key').value, value: $('cluster-value').value }); };
$('cluster-membership').onsubmit = e => { e.preventDefault(); const action = $('cluster-action').value, member = $('cluster-member').value; if (action === 'remove') { $('remove-node').click(); return; } safeMembershipTransition(action, member); };
refreshCluster();
window.addEventListener('raftkv:viewchange', () => { if (anyClusterViewVisible()) refreshCluster(); });
setInterval(() => { if (!document.hidden && anyClusterViewVisible()) refreshCluster(); }, 2000);
