'use strict';
(() => {
 const original=location.port==='8080';
 $('console-identity').textContent=(original?'Original cluster':location.port==='8088'?'Presentation cluster':'Cluster console')+' · '+location.host;
 $('console-presentation').href=original?'http://127.0.0.1:8088/demo/#presenter':'#presenter';
 $('banner-presentation').href=$('console-presentation').href;
 const scene=$('scene-map');
 const types=new Set(['election_started','vote_requested','vote_response','leader_elected']);
 const history=[], pins=new Map(JSON.parse(sessionStorage.getItem('scene-baselines') || '[]'));
 for(const pin of pins.values())pin.busy=false;
 let rows=[], recent=null, replay=null, cursor=0, interval=null, focus='', baselineQuorum=null;
 let oldLeader='', oldTerm=0, transition='', frozen=false;
 const caseName=()=>$('present-title').textContent;
 function snapshot() {
  const s=summarizeCluster(rows);
  return {id:s.leader?.peer.id,term:s.leader?.status.term,voters:s.votersCount,commit:s.leader?.status.commit_index,reachable:s.available,required:s.required};
 }
 function nodes() {
  const l=summarizeCluster(rows).leader;
  return rows.map(r=>{
   const member=l?.status.peers.find(p=>p.id===r.peer.id);
   const role=!r.status?'offline':l&&!member?'unadmitted':member?.learner?'learner':r.status.role;
   return {id:r.peer.id,role};
  });
 }
 function svg(tag,attrs,content) {
  const el=document.createElementNS('http://www.w3.org/2000/svg',tag);
  for(const [k,v] of Object.entries(attrs))el.setAttribute(k,v);
  if(content!==undefined)el.textContent=content;
  return el;
 }
 function describe(e) {
  if(!e)return 'Listening for election events.';
  const actions={vote_requested:'requested a vote from',vote_response:e.attributes?.granted?'received a grant from':'received a denial from',leader_elected:'became leader',election_started:'started an election'};
  return new Date(e.timestamp).toLocaleTimeString()+' · '+e.node_id+' '+actions[e.type]+' '+(e.peer_id||'')+' · term '+e.term;
 }
 let positions=new Map();
 function draw() {
  if(frozen&&!replay)return;
  const frame=replay?replay[cursor]:recent,e=frame?.event;
  const list=replay?frame.nodes:nodes(), s=replay?frame.summary:snapshot();
  const points=new Map(list.map((n,i)=>{
   const a=2*Math.PI*i/list.length-Math.PI/2;
   return [n.id,{x:420+Math.cos(a)*305,y:158+Math.sin(a)*103}];
  }));
  positions=points;scene.replaceChildren();
  const line=(a,b,color,width)=>scene.append(svg('line',{x1:a.x,y1:a.y,x2:b.x,y2:b.y,stroke:color,'stroke-width':width}));
  // Only draw an RPC link when a real request or response supplies both endpoints.
  if(e&&points.has(e.node_id)&&points.has(e.peer_id))line(points.get(e.node_id),points.get(e.peer_id),e.type==='vote_response'?'#6ce8bc':'#e6bc67',4);
  for(const n of list){
   const p=points.get(n.id);
   const role=replay&&e?.node_id===n.id&&e.role ? e.role : n.role;
   const color=({leader:'#6ce8bc',learner:'#c8a9ff',offline:'#8295aa',candidate:'#e6bc67'})[role]||'#94c6ff';
   const g=svg('g',{});g.append(svg('title',{},n.id+' · '+role),svg('circle',{cx:p.x,cy:p.y,r:23,fill:'#122c40',stroke:color,'stroke-width':n.id===focus?5:3}),svg('text',{x:p.x,y:p.y+5,'text-anchor':'middle',fill:color,'font-size':14},role.slice(0,1).toUpperCase()),svg('text',{x:p.x,y:p.y+40,'text-anchor':'middle',fill:'#fff','font-size':15},n.id.startsWith('local-')?'local-…'+n.id.slice(-6):n.id));scene.append(g);
  }
  $('scene-mode').textContent=replay?'Recorded election · '+(cursor+1)+' / '+replay.length:'Live election evidence';
  $('scene-head').textContent=replay?describe(e):transition||('Leader '+(s.id||'unconfirmed')+' · term '+(s.term??'—'));
  const candidate=replay?e.node_id:s.id, term=replay?(e.attributes?.request_term??e.term):s.term;
  const seq=replay?replay.slice(0,cursor+1):history;
  const grants=new Set(seq.map(f=>f.event).filter(v=>v.type==='vote_response'&&v.node_id===candidate&&v.attributes?.request_term===term&&v.attributes?.granted).map(v=>v.peer_id));
  $('scene-grants').textContent=grants.size+' peer grants observed · '+(candidate||'—')+' · term '+(term??'—');
  $('scene-reachable').textContent=s.id?s.reachable+' voters communicating / '+s.required+' required':'Majority unconfirmed';
  $('scene-event').textContent=describe(e);
  $('scene-back').disabled=!history.length||(!!replay&&cursor===0);
  $('scene-next').disabled=!replay||cursor>=replay.length-1;
  $('scene-play').disabled=!history.length;
 }
 function capture(){
  if(replay)return;
  // Group the newest campaign by candidate and requested term.
  const e=history.at(-1)?.event;if(!e)return;
  const term=e.attributes?.request_term??e.term;
  replay=history.filter(f=>f.event.node_id===e.node_id&&(f.event.attributes?.request_term??f.event.term)===term);
  cursor=replay.length-1;
 }
 function stop(){clearInterval(interval);interval=null;$('scene-play').textContent='Replay election slowly';}
 $('scene-back').onclick=()=>{stop();capture();cursor=Math.max(0,cursor-1);draw();};
 $('scene-next').onclick=()=>{stop();cursor=Math.min(replay.length-1,cursor+1);draw();};
 $('scene-play').onclick=()=>{if(interval){stop();return;}capture();cursor=0;draw();$('scene-play').textContent='Pause replay';interval=setInterval(()=>{if(cursor+1<replay.length){cursor++;draw();}else stop();},1400);};
 $('scene-live').onclick=()=>{stop();replay=null;if(frozen)$('stage-pause').click();draw();};
 $('scene-full').onclick=async()=>{try{if(document.fullscreenElement)await document.exitFullscreen();else await scene.parentElement.requestFullscreen();}catch(error){toast(error.message,true);}};
 // Coalesce visual pulses by direction. Raw election records still go to replay.
 const pendingTraffic = new Map();
 let trafficTimer = 0, sceneNearScreen = true, drawFrame = 0;
 new IntersectionObserver(([entry]) => { sceneNearScreen = entry.isIntersecting; },
  {rootMargin:'350px'}).observe(scene);
 function paintTraffic() {
  trafficTimer = 0;
  const messages = [...pendingTraffic.values()];
  pendingTraffic.clear();
  if (document.hidden || frozen || replay || !sceneNearScreen) return;
  for (const msg of messages) {
   const from = positions.get(msg.from), to = positions.get(msg.to);
   if (!from || !to) continue;
   const color = msg.kind === 'error' ? '#ff987e' : msg.direction === 'ack' ? '#7ee9be' : '#8acaff';
   const lane = svg('g', {'data-rpc':msg.code});
   lane.append(svg('line', {x1:from.x, y1:from.y, x2:to.x, y2:to.y, stroke:color, 'stroke-opacity':0.28, 'stroke-width':2}));
   const dot = svg('circle', {r:5, fill:color, cx:from.x, cy:from.y});
   lane.append(dot);
   scene.prepend(lane);
   const pulse = dot.animate([{transform:'translate(0px,0px)'}, {transform:'translate('+(to.x-from.x)+'px,'+(to.y-from.y)+'px)'}], 330);
   pulse.onfinish = () => lane.remove();
  }
 }
 window.addEventListener('raftkv:eventsupdate',({detail:{event:e}})=>{
  if (!document.hidden && !frozen && !replay && (sceneNearScreen || !$('view-presenter').hidden) && Date.now()-Date.parse(e.timestamp)<1500) {
   const msg=classifyMessageEvent(e);
   if (msg) {
    const key=msg.from+'→'+msg.to;
    if (pendingTraffic.size<16 || pendingTraffic.has(key)) pendingTraffic.set(key,msg);
    if (!trafficTimer) {
     $('scene-traffic').textContent=msg.label+' · '+msg.from+' → '+msg.to;
     trafficTimer=setTimeout(paintTraffic,220);
    }
   }
  }
  if(!types.has(e.type)||history.some(f=>f.event.id===e.id))return;
  recent={event:e,nodes:nodes(),summary:snapshot()};history.push(recent);if(history.length>600)history.shift();
  if (!drawFrame && !document.hidden && !replay && !frozen) {
   drawFrame=requestAnimationFrame(()=>{drawFrame=0;draw();});
  }
 });
 const phases=new Set();
 function markPhase(phase){
  phases.add(phase);
  $('learner-route').replaceChildren(...['Started','Admitted','Catching up','Eligible','Voting member'].map(label=>{
   const chip=clusterText('span',label);chip.dataset.observed=phases.has(label);return chip;
  }));
 }
 window.addEventListener('raftkv:learnerfocus',({detail})=>{
  if(focus!==detail.id){phases.clear();baselineQuorum=snapshot().required;}
  focus=detail.id;markPhase(detail.phase);learner();
 });

 function learner(){
  if(!focus)return;
  const s=summarizeCluster(rows), l=s.leader, r=rows.find(r=>r.peer.id===focus);
  const m=l?.status.peers.find(p=>p.id===focus);
  const hint=membershipHint(rows,focus), ready=readyToPromote(rows,focus);
  const phase=!l?'Waiting for leader':!m?'Started':!m.learner?'Voting member':ready?'Eligible':'Catching up';
  if(m){markPhase('Admitted');markPhase(phase);}
  $('scene-learner').textContent=focus+' · '+phase+' · applied '+(r?.status?.last_applied??'—')+' / leader commit '+(l?.status.commit_index??'—')+' · quorum '+(baselineQuorum??'—')+' → '+(l?s.required:'—');
  const progress=l?.diagnostics?.peer_progress?.[focus];
  $('scene-reason').textContent=!l?'Waiting for an authoritative membership observation.':!m?'Waiting for committed admission.':!m.learner?'Promotion committed. This node can vote.':!r?.status?'Waiting for learner status.':l.status.membership_pending?'Waiting for stable membership.':r.status.term!==l.status.term?'Waiting for the learner to observe the leader term.':ready?'Catch-up gate satisfied. '+$('stage-timer').textContent:progress?'Leader matched '+progress.match_index+' / '+l.diagnostics.LastIndex+'. '+hint.text:hint.text;
 }
 function summary(s){return 'Leader '+(s.id||'unconfirmed')+' · term '+(s.term??'—')+' · '+(s.voters??'—')+' voters · commit '+(s.commit??'—');}
 function evidence(){
  const name=caseName(),pin=pins.get(name);
  $('evidence-case').textContent='Evidence · '+name;
  $('evidence-read').disabled=!pin?.key||pin.busy;
  $('evidence-pin').disabled=!!pin?.busy;
  const box=$('evidence-summary');box.replaceChildren();
  $('quick-result').textContent=pin?.message||'';
  if(!pin)return;
  for(const text of [pin.key,pin.before&&'Before · '+summary(pin.before),pin.after&&'After · '+summary(pin.after),pin.check,pin.message].filter(Boolean))box.append(clusterText('p',text));
 }
 async function measure(write){
  const name=caseName(),existing=pins.get(name);
  const pin=write?{key:'demo:evidence:'+crypto.randomUUID(),value:crypto.randomUUID()}:existing;
  if(!pin||existing?.busy)return;
  pins.set(name,pin);pin.busy=true;pin.message=write?'Waiting for write acknowledgement…':'Reading through consensus…';evidence();
  try{
   const fresh=summarizeCluster(await request('cluster/status')),l=fresh.leader;
   if(!write)pin.after={id:l?.peer.id,term:l?.status.term,voters:fresh.votersCount,commit:l?.status.commit_index,reachable:fresh.available,required:fresh.required};
   pin.check='';
   if(!l)throw Error('Leader is unconfirmed.');
   const result=await request('cluster/command',{node:l.peer.id,operation:write?'PUT':'GET',key:pin.key,...write&&{value:pin.value}});
   if(!write&&(!result.found||result.value!==pin.value))throw Error('Returned value differs from the acknowledged value.');
   pin.message=write?'Write acknowledged by '+l.peer.id:'Exact value verified through '+l.peer.id;pin.ack=true;
   const observations=await request('cluster/status');
   const post=summarizeCluster(observations);const after={id:post.leader?.peer.id,term:post.leader?.status.term,voters:post.votersCount,commit:post.leader?.status.commit_index,reachable:post.available,required:post.required};
   pin[write?'before':'after']=after;
   if(!write && pin.before){
    const b=pin.before;
    pin.check='Voters '+b.voters+' → '+after.voters+' · term '+b.term+' → '+after.term+' · commit '+b.commit+' → '+after.commit;
   }
  }catch(err){pin.message=err.message;if(write&&!pin.ack)pin.key='';}
  finally{pin.busy=false;sessionStorage.setItem('scene-baselines',JSON.stringify([...pins]));evidence();}
 }
 $('evidence-pin').onclick=()=>measure(true);$('evidence-read').onclick=()=>measure(false);
 window.addEventListener('raftkv:presentcase',evidence);
 window.addEventListener('raftkv:clusterupdate',({detail})=>{
  rows=detail.rows;const s=snapshot();
  if(!s.id)transition='';
  if(s.id){if(oldLeader&&oldLeader!==s.id&&oldTerm<s.term)transition=oldLeader+' → '+s.id+' · term '+oldTerm+' → '+s.term;oldLeader=s.id;oldTerm=s.term;}
  if(!frozen){learner();draw();}
 });
 $('stage-pause').addEventListener('click',()=>{frozen=$('stage-pause').textContent.startsWith('Resume');if(!frozen)draw();});
 const panel=scene.parentElement;
 function dock(){
  const presenter=!$('view-presenter').hidden;
  const target=!presenter && $('scene-pin').checked && !original && clusterViews.has(location.hash.slice(1)) ? $('scene-dock') : $('scene-home');
  if(panel.parentElement!==target)target.append(panel);
  panel.classList.toggle('projector-pinned',$('scene-pin').checked);
 }
 $('scene-pin').onchange=dock;window.addEventListener('raftkv:viewchange',dock);
 dock();evidence();draw();
})();
