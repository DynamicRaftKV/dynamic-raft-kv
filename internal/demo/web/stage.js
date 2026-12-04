'use strict';
(() => {
 const board = $('stage-board'), status = $('stage-status');
 let paused = false, busy = false, promoting = false;
 let stopped = sessionStorage.getItem('stage-stopped') || '', previousLeader = '', previousTerm = 0;
 const queueKey = 'raftkv-promotion-queue';
 let queue = JSON.parse(sessionStorage.getItem(queueKey) || '{}');
 const save = () => sessionStorage.setItem(queueKey,JSON.stringify(queue));
 function schedule(id) {
  window.dispatchEvent(new CustomEvent("raftkv:learnerfocus",{detail:{id,phase:"Admitted"}}));
  const seconds=Number($('stage-delay').value);
  queue[id]=Date.now()+1000*(Number.isInteger(seconds)&&seconds>=1&&seconds<=120 ? seconds : 15);
  save();
 }
 window.scheduleLearnerPromotion=schedule;
 const note = message => {
  const line = document.createElement('li');
  line.textContent = new Date().toLocaleTimeString() + '  ' + message;
  $('stage-latest').textContent = message;
  $('stage-history').prepend(line);
  while ($('stage-history').children.length > 12) $('stage-history').lastChild.remove();
 };
 async function run(action) {
  if (paused || busy) return;
  busy = true;
  try {await action();} catch (error) {note(error.message);}
  finally {busy = false; await refreshCluster();}
 }
 async function render(rows) {
  if (paused) return;
  const s = summarizeCluster(rows), leader = s.leader, peers = leader?.status.peers || [];
  status.textContent = s.message;
  const roster = [];
  board.replaceChildren(...rows.map(row => {
   const member = peers.find(p => p.id === row.peer.id);
   const role = !row.status ? 'Offline' : !leader ? row.status.role : !member ? 'Outside membership' : member.learner ? 'Learner' : row.status.role;
   const node = clusterText('li',row.peer.id+' · '+role);
   node.dataset.role = role.toLowerCase();
   roster.push(node);
   const card = clusterText('article','','stage-node');card.dataset.role=role.toLowerCase();
   card.append(clusterText('strong',row.peer.id),clusterText('b',role),clusterText('small',row.status ? 'Term '+row.status.term+' · Applied '+row.status.last_applied : 'Waiting for process'));
   return card;
  }));
  $('present-nodes').replaceChildren(...roster);
  if (leader && previousLeader && leader.peer.id !== previousLeader && leader.status.term > previousTerm)
   note('Election observed: '+previousLeader+' → '+leader.peer.id+' · term '+previousTerm+' → '+leader.status.term);
  if (leader) {previousLeader=leader.peer.id;previousTerm=leader.status.term;}
  const lacksSpareVoter = !!leader && s.available - 1 < s.required;
  $('stage-quorum-help').hidden = !lacksSpareVoter;
  if (lacksSpareVoter) {
   $('stage-crash-reason').textContent = 'Crashing the leader would leave '+(s.available-1)+' reachable voters. An election needs '+s.required+'.';
  }
  if (!busy && rows.some(row => row.peer.id === stopped && row.status)) {
   stopped='';sessionStorage.removeItem('stage-stopped');
  }
  $('stage-kill').disabled=busy || !leader?.managed || leader.status.membership_pending || lacksSpareVoter;
  $('stage-restart').disabled=busy || !stopped;
  $('stage-add').disabled=busy || !leader || s.available<s.required;
  if (promoting || busy || !leader || leader.status.membership_pending) return;
  const messages=[];
  let candidate='';
  for (const [id, due] of Object.entries(queue)) {
   const member=peers.find(p=>p.id===id);
   if (!member?.learner) {delete queue[id];save();continue;}
   const ready=readyToPromote(rows,id);
   const seconds=Math.max(0,Math.ceil((due-Date.now())/1000));
   messages.push(id+' · '+seconds+' s · '+(ready?'caught up':'awaiting catch-up'));
   if (!candidate && !seconds && ready && s.available>=s.required) candidate=id;
  }
  $('stage-timer').textContent=messages.join(' / ');
  $('membership-promotion-status').textContent=messages.join(' / ');
  if(candidate) {
   promoting=true;
   try {
    await safeMembershipTransition('promote',candidate,{manageBusy:false});
    delete queue[candidate];note(candidate+' promoted to voting member.');
   } catch(error) {
    queue[candidate]=Date.now()+5000;note('Promotion pending: '+error.message);
   } finally {save();promoting=false;}
  }
 }
 $('stage-processes').onclick = () => $('present-processes').click();
 $('stage-add').onclick=()=>run(async()=>{
  const seconds=Number($('stage-delay').value);
  if (!Number.isInteger(seconds)||seconds<1||seconds>120)throw Error('Choose 1–120 seconds before promotion.');
  const peer=await request('cluster/process',{action:'create'});
  window.dispatchEvent(new CustomEvent('raftkv:learnerfocus',{detail:{id:peer.id,phase:'Started'}}));
  note('Started '+peer.id);
  await safeMembershipTransition('join',peer.id,{manageBusy:false});
  schedule(peer.id);
  note('Admitted '+peer.id+' as a non-voting learner.');
 });
 $('stage-kill').onclick=()=>run(async()=>{
  const s=summarizeCluster(await request('cluster/status')),l=s.leader;
  if (!l?.managed || l.status.membership_pending || s.available-1<s.required)throw Error('A managed leader and surviving majority are required.');
  if (!confirm('Crash '+l.peer.id+' and observe a real election?'))return;
  const latest=summarizeCluster(await request('cluster/status'));
  if(latest.leader?.peer.id!==l.peer.id || latest.leader.status.term!==l.status.term || latest.leader.status.membership_pending || latest.available-1<latest.required)
   throw Error('Leader or quorum changed while confirming. Review the current voters and retry.');
  await request('cluster/process',{action:'crash',id:l.peer.id});
  stopped=l.peer.id;sessionStorage.setItem('stage-stopped',stopped);note('Stopped leader '+stopped+' in term '+l.status.term);
 });
 $('stage-restart').onclick=()=>run(async()=>{
  await request('cluster/process',{action:'restart',id:stopped});
  note('Restarted '+stopped);stopped='';sessionStorage.removeItem('stage-stopped');
 });
 let pauseStarted=0;
 $('stage-pause').onclick=()=>{
  paused=!paused;
  if(paused)pauseStarted=Date.now();
  else { for(const id of Object.keys(queue))queue[id]+=Date.now()-pauseStarted; save(); }
  $('stage-pause').textContent=paused?'Resume live view':'Pause live view';
  if(paused){status.textContent='Display and promotion timer paused · cluster continues running';for(const id of ['stage-add','stage-kill','stage-restart'])$(id).disabled=true;}
  else refreshCluster();
 };
 window.addEventListener('raftkv:clusterupdate',e=>render(e.detail.rows));
 window.addEventListener('raftkv:viewchange',e=>{if(e.detail.view==='presenter')refreshCluster();});
})();
