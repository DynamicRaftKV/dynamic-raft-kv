'use strict';
(() => {
 const storeKey = 'raftkv-failover-evidence';
 let saved = {};
 try { saved = JSON.parse(sessionStorage.getItem(storeKey)) || {}; } catch {}
 let sample = saved.sample, campaign = saved.campaign, previous = saved.previous;
 let rows = [], leader = null, discovering = false, discovered = false, reading = false;
 let nextCheck = 0, revision = 0, feedback = '', paused = false;

 function save() {
  try { sessionStorage.setItem(storeKey, JSON.stringify({sample, campaign, previous})); } catch {}
 }
 function descriptor(row) {
  return {id:row.peer.id, term:row.status.term, voters:row.status.peers.filter(p=>!p.learner).map(p=>p.id),
   joint:!!row.status.membership_pending, min:row.status.election_min_ms, max:row.status.election_max_ms};
 }
 function render() {
  if (paused || $('view-presenter').hidden) return;
  const config = leader ? descriptor(leader) : campaign?.before || previous;
  const reachable = config?.voters.filter(id=>rows.some(r=>r.peer.id===id && r.status && !isFullPartition(r))).length;
  const needed = config && Math.floor(config.voters.length/2)+1;
  let state = leader ? 'Leader '+leader.peer.id+' · term '+leader.status.term : 'Waiting for a confirmed leader.';
  if (campaign && !campaign.after) {
   const elapsed = Math.max(0,Math.floor((Date.now()-campaign.start)/1000));
   const restarted=rows.some(r=>r.peer.id===campaign.before.id && r.status);
   state = campaign.before.id+(restarted?' reachable again':' offline')+' · '+elapsed+' s since observed outage. ';
   if (!rows.length) state += 'Cluster status unavailable.';
   else if (config.joint) state += 'Both voter configurations must reach a majority.';
   else if (reachable<needed) state += reachable+' reachable voters; '+needed+' required. Restart a voter or heal the partition.';
   else state += reachable+' reachable voters; '+needed+' required. Waiting for a majority to elect a successor.';
  } else if (campaign?.after && leader?.peer.id===campaign.after.id && leader.status.term===campaign.after.term) {
   state = campaign.before.id+' → '+campaign.after.id+' · term '+campaign.before.term+' → '+campaign.after.term+
    ' · successor observed after '+((campaign.end-campaign.start)/1000).toFixed(1)+' s';
  }
  $('failover-state').textContent=state;
  $('failover-timing').textContent=config?.min ? 'Follower timeout after the last leader heartbeat: '+config.min/1000+'–'+config.max/1000+' s. A split vote can require another round.' : '';
  const data=campaign?.sample || sample;
  $('failover-data').textContent=data ? data.key+' = '+(data.absent?'(deleted)':JSON.stringify(data.value))+' · '+data.operation+' acknowledged by '+data.node+(data.index?' at log #'+data.index:'') : 'Track an existing key or write a value using Replicated KV.';
  $('failover-check').textContent=feedback || campaign?.result || '';
  if (!$('failover-node-details').open) return;
  $('failover-nodes').replaceChildren(...rows.map(r=>{
   const s=r.status;
   const member=leader?.status.peers.find(p=>p.id===r.peer.id);
   const role=!s?'Offline':leader&&!member?'Outside membership':member?.learner?'Learner':s.role;
   const progress=!s?'Unreachable':!data?.index?'Index unavailable':leader&&!member?'Outside membership':
    s.last_applied>=data.index?'Applied through #'+data.index:s.commit_index>=data.index?'Committed, awaiting apply':'Awaiting commit';
   const line=document.createElement('tr');
   for(const cell of [r.peer.id,role,s?.commit_index??'—',s?.last_applied??'—',progress]) line.append(clusterText('td',String(cell)));
   return line;
  }));
 }
 async function readValue(node,key) {
  try {
   const res=await requestDetailed('cluster/command',{node,operation:'GET',key});
   return {absent:false,value:res.data.value??'',requestId:res.requestId};
  } catch(error) {
   if(error.status===404 && error.data?.op==='GET') return {absent:true};
   throw error;
  }
 }
 async function findIndex(record) {
  if (!record.requestId || record.index) return;
  const query=new URLSearchParams({node:record.node,request_id:record.requestId});
  for(const ms of [100,350,800]) {
   await new Promise(resolve=>setTimeout(resolve,ms));
   try {
    const {traces}=await request('cluster/traces?'+query);
    const trace=traces?.find(t=>t.request_id===record.requestId && t.log_index>0);
    if(trace) {record.index=trace.log_index;save();render();return;}
   } catch {return;}
  }
 }
 function track(record) {
  sample=record;feedback='';revision++;
  if(campaign?.after) campaign=null;
  save();render();void findIndex(record);
 }
 async function trackExisting(key,automatic) {
  const startRevision=revision, node=leader?.peer.id;
  if (!node) {if(!automatic){feedback='Wait for a leader before reading the key.';render();}return;}
  try {
   if (automatic) {
    const log=await request('cluster/logs?node='+encodeURIComponent(node)+'&limit=100');
    const seen=new Set();
    const entry=[...(log.entries||[])].reverse().find(e=>{
     if (!e.committed || !['PUT','DELETE'].includes(e.operation) || seen.has(e.key)) return false;
     seen.add(e.key);return e.operation==='PUT';
    });
    if (!entry) return;
    key=entry.key;
   }
   const value=await readValue(node,key);
   if (revision!==startRevision || (automatic && (sample||campaign))) return;
   if(value.absent) {feedback='Key '+key+' was absent when read through '+node+'.';render();return;}
   track({key,value:value.value,operation:'GET',node,requestId:value.requestId});
  } catch(error) {if(revision===startRevision){feedback=error.message;render();}}
 }
 async function verify(current, successor) {
  reading=true;
  try {
   const data=current.sample;
   const result=await readValue(successor.id,data.key);
   if (campaign!==current || leader?.peer.id!==successor.id || leader.status.term!==successor.term) return;
   const matches=!!data.absent===result.absent && (result.absent || result.value===data.value);
   current.result=matches?'Verified through '+successor.id+' in term '+successor.term+': '+data.key+' = '+(result.absent?'(absent)':JSON.stringify(result.value)):
    'Read through '+successor.id+' returned '+(result.absent?'(absent)':JSON.stringify(result.value))+'. The tracked value has changed.';
   current.checked=true;
  } catch(error) {current.result='Read pending: '+error.message;nextCheck=Date.now()+3000;}
  finally {reading=false;save();render();}
 }
 window.addEventListener('raftkv:acknowledged',({detail:d})=>track({
  key:d.key,value:d.value,absent:d.operation==='DELETE',operation:d.operation,node:d.node,requestId:d.requestId
 }));
 function begin(before,start) {
  campaign={before,start,sample,after:null,result:'Waiting to read through the successor.'};
  if(!sample) campaign.result='No key was tracked before the outage.';
  feedback='';nextCheck=0;$('failover-node-details').open=true;save();render();
 }
 window.addEventListener('raftkv:leadercrash',({detail})=>{
  if (!campaign || campaign.before.id!==detail.before.peer.id || campaign.before.term!==detail.before.status.term) begin(descriptor(detail.before),detail.start);
 });
 window.addEventListener('raftkv:clusterupdate',({detail})=>{
  rows=detail.rows;leader=detail.summary.leader;
  if (!rows.length) {render();return;}
  const priorRow=rows.find(r=>r.peer.id===previous?.id);
  if (previous && priorRow && !priorRow.status && (!campaign || campaign.before.id!==previous.id || campaign.before.term!==previous.term)) begin(previous,Date.now());
  if (leader) {
   const now=descriptor(leader);
   if (campaign && !campaign.after && now.term>campaign.before.term && now.id!==campaign.before.id) {
    campaign.after=now;campaign.end=Date.now();save();
   } else if(campaign && !campaign.after && now.id===campaign.before.id && priorRow?.status && now.term>campaign.before.term) {
    campaign=null;feedback=now.id+' recovered and regained leadership in term '+now.term+'.';save();
   }
   if(campaign?.after?.id===now.id && campaign.after.term===now.term && campaign.sample && !campaign.checked && !reading && Date.now()>=nextCheck) void verify(campaign,now);
   if(previous?.id!==now.id || previous?.term!==now.term || previous.voters.join()!==now.voters.join()){previous=now;save();}
   if(!sample && !campaign && !discovering && !discovered && !$('view-presenter').hidden){
    discovering=true;trackExisting('',true).finally(()=>{discovered=true;discovering=false;});
   }
  }
  render();
 });
 $('failover-track').onsubmit=e=>{e.preventDefault();revision++;void trackExisting($('failover-key').value,false);};
 $('failover-node-details').open=!!campaign;
 $('failover-node-details').ontoggle=render;
 $('stage-pause').addEventListener('click',()=>{paused=$('stage-pause').textContent.startsWith('Resume');render();});
 window.addEventListener('raftkv:viewchange',render);
})();
