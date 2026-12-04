'use strict';
(() => {
 const cases = [
 [
  "Cluster startup",
  "Architecture",
  1,
  "Start with three healthy voters. Identify the elected leader, enable heartbeats, and select a follower.",
  "Compare the term, last log, commit and applied indices. Each process owns its own durable log.",
  "cluster-topology-svg",
  "node-inspector"
 ],
 [
  "Elect a leader",
  "Consensus",
  2,
  "With a healthy majority, note the leader and term. Crash the leader, watch the election, then restart it.",
  "Find the vote requests and a leader in a higher term. The returning node should follow the elected leader.",
  "fault-process-list",
  "cluster-topology-svg",
  "sse-feed"
 ],
 [
  "Read and write a key",
  "State machine",
  2,
  "PUT student:101 = Alice, GET it, update it to Bob, then DELETE and GET again.",
  "Read back each value. The final GET should return HTTP 404 after the deletion commits.",
  "cluster-kv",
  "replication-bars"
 ],
 [
  "Follow one request",
  "Replication",
  2,
  "PUT demo:workflow = raft-consensus. Follow its request ID from the lifecycle panel to its trace and log entry.",
  "Show the log index, follower acknowledgements, commit, apply and client response for the same request.",
  "cluster-kv",
  "live-put-journey",
  "trace-waterfall",
  "log-table-body"
 ],
 [
  "Add a voter",
  "Membership",
  3,
  "Create a node. In Membership, turn off automatic promotion, join it as a learner, wait for catch-up, then promote it to a voter.",
  "Show that the learner does not count toward quorum. Point out joint consensus and the final stable voter count.",
  "cluster-membership",
  "replication-bars"
 ],
 [
  "Crash a follower",
  "Fault tolerance",
  2,
  "In a healthy five-voter cluster, crash one follower. PUT demo:follower-failure = success and GET it. Restart the follower.",
  "Four voters can still form a majority of three. Show the offline node catching up after restart.",
  "fault-process-list",
  "cluster-kv",
  "replication-bars"
 ],
 [
  "Replace a failed leader",
  "Failover",
  2,
  "Write demo:important = preserved. Crash the current leader, wait for its successor, then read the key and issue a new write. Restart the old leader.",
  "Compare leader IDs and terms. Use the successful read to demonstrate that the acknowledged value survived.",
  "cluster-kv",
  "fault-process-list",
  "cluster-topology-svg"
 ],
 [
  "Lose quorum",
  "Consistency",
  2,
  "With five voters, record the commit index and crash three followers. Attempt a write, inspect the index, then restart all three and read the earlier acknowledged key.",
  "The minority cannot confirm a commit. A timed-out proposal can still commit after recovery.",
  "fault-process-list",
  "cluster-kv",
  "replication-bars"
 ],
 [
  "Partition the leader",
  "Network isolation",
  3,
  "With fault injection enabled, isolate the leader for 120 seconds. Observe its HTTP status and write through the new majority leader.",
  "A partition blocks Raft messages while the processes keep running. The majority can elect a leader and commit writes. The isolated side needs communication to resume before it can catch up.",
  "fault-partition-form",
  "cluster-topology-svg",
  "cluster-kv"
 ],
 [
  "Heal the partition",
  "Log reconciliation",
  2,
  "Continue from the partition. Heal all faults, compare both logs and read the value written on the majority side.",
  "Watch the old leader step down and its applied index converge. Compare entries at the same index and term.",
  "fault-heal-all",
  "replication-bars",
  "log-table-body",
  "cluster-kv"
 ],
 [
  "Shape a network link",
  "Network timing",
  1,
  "Select leader to follower. Apply 150 ms delay, up to 50 ms jitter and 25% drop for 30 seconds. Issue several requests, then heal.",
  "Compare RPC errors and lag. A fast majority may still commit promptly despite one slow follower.",
  "fault-link-form",
  "cluster-kv",
  "fault-impact-summary"
 ],
 [
  "Recover from the WAL",
  "Durability",
  2,
  "Write demo:durability = persistent-data. Inspect a caught-up follower’s WAL, crash and restart it, then read the key.",
  "Show RAFTKV01, hard state and frame counts alongside the recovered applied index and acknowledged value.",
  "cluster-kv",
  "wal-details",
  "fault-process-list",
  "replication-bars"
 ],
 [
  "Inspect compaction",
  "Snapshots",
  2,
  "Select a node in Logs & WAL. Compare its snapshot boundary with the retained suffix, then run the durability suite.",
  "Show actual snapshot index and term. If the live boundary is zero, use the isolated suite’s snapshot and corruption results.",
  "snapshot-details",
  "storage-commit-split",
  "storage-verify-btn"
 ],
 [
  "Verify Raft properties",
  "Correctness",
  1,
  "Run the live checks, then the backend suite with seed 20261204 and 30 rounds. Export the results.",
  "Distinguish observed live checks from seeded simulations. Report actual passes, failures and skips.",
  "verify-run-all",
  "verify-backend-card",
  "verify-report-preview"
 ],
 [
  "Compare workloads",
  "Performance",
  2,
  "Use identical operation count, mix and concurrency for the three scenarios. Run the comparison and export its results.",
  "Compare throughput, successful operations and tail latency. Explain differences using the measured samples.",
  "perf-workload-form",
  "perf-compare-table"
 ],
 [
  "Export the experiment",
  "Evidence",
  1,
  "Use Step next or Run all in the guided demo. Inspect the recorded steps, recover the demo cluster and export JSON or Markdown.",
  "Show the recorded outcomes and recovery result. Keep failed and skipped steps visible when explaining the run.",
  "guided-demo-card"
 ]
];
 const labels = {
 "cluster-topology-svg": "Topology",
 "node-inspector": "Node inspector",
 "fault-process-list": "Process controls",
 "sse-feed": "Event stream",
 "cluster-kv": "Replicated KV",
 "replication-bars": "Replication progress",
 "live-put-journey": "Request lifecycle",
 "trace-waterfall": "Trace waterfall",
 "log-table-body": "Log explorer",
 "cluster-membership": "Membership",
 "fault-partition-form": "Partition controls",
 "fault-heal-all": "Healing controls",
 "fault-link-form": "Link shaping",
 "fault-impact-summary": "Fault impact",
 "wal-details": "WAL inspector",
 "snapshot-details": "Snapshot metadata",
 "storage-commit-split": "Log boundaries",
 "storage-verify-btn": "Durability suite",
 "verify-run-all": "Live checks",
 "verify-backend-card": "Seeded simulation",
 "verify-report-preview": "Verification report",
 "perf-workload-form": "Workload runner",
 "perf-compare-table": "Measured results",
 "guided-demo-card": "Guided demo"
};
 const short = [0, 3, 4, 5, 11, 15];
 const requested = Number(new URLSearchParams(location.search).get('case'));
 let current = Number.isInteger(requested) && requested >= 1 && requested <= cases.length ? requested - 1 : 0;
 let selectedTool = '';
 const mounted = new Map();
 const storageTools = new Set(['wal-details','snapshot-details','log-table-body','storage-commit-split']);
 function restorePanels() {
  for (const [card, placeholder] of mounted) placeholder.replaceWith(card);
  mounted.clear();
 }
 function mountPanel(id) {
  const card = $(id).closest('.card');
  if (mounted.has(card)) return;
  const placeholder = document.createComment('experiment panel');
  card.before(placeholder);
  mounted.set(card, placeholder);
  $('present-workbench').append(card);
 }
 function openTool(id) {
  selectedTool = id;
  restorePanels();
  if ($('view-presenter').hidden) return;
  if (storageTools.has(id)) mountPanel('storage-refresh');
  mountPanel(id);
  if (id === 'cluster-kv' || id === 'cluster-membership') mountPanel('cluster-result');
  if (id === 'perf-workload-form') mountPanel('perf-compare-table');
  for (const button of $('present-tools').children) {
   button.setAttribute('aria-pressed', String(button.dataset.tool === id));
  }
  $('present-membership').setAttribute('aria-pressed',String(id === 'cluster-membership'));
  $('present-processes').setAttribute('aria-pressed',String(id === 'fault-process-list'));
  window.dispatchEvent(new CustomEvent('raftkv:presenttool', {detail:{id}}));
 }
 function focusWorkbench() {
  $('present-workbench').scrollIntoView({block:'start'});
  $('present-workbench').focus({preventScroll:true});
 }
 $('present-open-tools').onclick = focusWorkbench;
 $('present-membership').onclick = () => {
  openTool('cluster-membership');
  focusWorkbench();
 };
 $('present-processes').onclick = () => {
  openTool('fault-process-list');
  focusWorkbench();
 };
 window.addEventListener('raftkv:viewchange', ({detail}) => {
  if (detail.view === 'presenter') openTool(selectedTool);
  else restorePanels();
 }, true);
 let completed = new Set();
 try { completed = new Set(JSON.parse(sessionStorage.getItem('presented-cases') || '[]')); } catch {}
 function quorum() {
  const voters = Number($('present-voters').value);
  $('present-failures').max = voters;
  const failed = Number($('present-failures').value), majority = Math.floor(voters / 2) + 1;
  $('present-majority').textContent = failed + ' failed · ' + (voters-failed) + ' online · ' + majority + ' required · quorum ' + (voters-failed >= majority ? 'available' : 'lost');
 }
 $('present-voters').onchange = quorum;
 $('present-failures').oninput = quorum;
 quorum();
 function render() {
  const route = $('present-route').value === 'short' ? short : cases.map((_, i) => i);
  if (!route.includes(current)) current = route[0];
  const [name, concept, minutes, action, evidence, ...targets] = cases[current];
  $('present-pick').replaceChildren(...route.map(i=>new Option((i+1)+'. '+cases[i][0],String(i))));
  $('present-pick').value=String(current);
  $('present-instruction').textContent=action;
  $('present-index').replaceChildren(...route.map(i => {
   const b = document.createElement('button');
   b.type = 'button';
   b.textContent = (completed.has(i) ? '✓ ' : String(i + 1).padStart(2,'0') + '  ') + cases[i][0];
   if (i === current) b.setAttribute('aria-current','step');
   b.onclick = () => {current = i; render();};
   return b;
  }));
  $('present-progress').textContent = route.filter(i => completed.has(i)).length + ' / ' + route.length + ' presented';
  $('present-concept').textContent = concept + ' · ' + minutes + ' min';
  $('present-title').textContent = name;
  window.dispatchEvent(new Event('raftkv:presentcase'));
  $('present-action').textContent = action;
  $('present-evidence').textContent = evidence;
  $('present-tools').replaceChildren(...targets.map(id => {
   const link = document.createElement('button');
   link.type = 'button'; link.className = 'button secondary'; link.textContent = labels[id];
   link.dataset.tool = id;
   link.onclick = () => openTool(id);
   return link;
  }));
  openTool(targets[0]);
  $('present-quorum').hidden = current !== 4 && current !== 7;
  $('present-done').checked = completed.has(current);
  $('present-next').disabled = current === route.at(-1);
  $('present-next').onclick = () => {current = route[route.indexOf(current)+1];render();};
 }
 $('present-done').onchange = e => {
  if(e.target.checked) completed.add(current); else completed.delete(current);
  try { sessionStorage.setItem('presented-cases', JSON.stringify([...completed])); } catch {}
  render();
 };
 $('present-pick').onchange=e=>{current=Number(e.target.value);render();};
 $('present-nav').onclick=()=>{
  const active=document.body.classList.toggle('present-menu-open');
  $('present-nav').setAttribute('aria-expanded',String(active));
 };
 window.addEventListener('raftkv:viewchange',()=>{document.body.classList.remove('present-menu-open');$('present-nav').setAttribute('aria-expanded','false');});
 $('present-route').onchange = render;
 render();
})();
