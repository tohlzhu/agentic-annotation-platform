"use strict";
// One task: what the agent saw and did, and everything a person can do about it.
const TOOLS={get_bag_overview:"片段概览",get_frames:"相机画面",get_lidar_bev:"激光俯视图",get_vehicle_signals:"车辆信号",get_ego_trajectory:"行驶轨迹"};
const CHECKS={evidence:"证据可追溯",rules:"信号规则",unverifiable:"可验证性",confidence:"置信度"};
const DID={hold:"暂停了任务",release:"让任务继续",hint:"给出指令",timeout:"等待超时，任务自动继续"};
let task;

const seconds=s=>s<60?`${s.toFixed(s<10&&!Number.isInteger(s)?1:0)} 秒`:`${Math.floor(s/60)} 分 ${String(Math.round(s%60)).padStart(2,"0")} 秒`;
function toolCall(t){
  const a=t.args||{},span=a.start_s!==undefined?` ${a.start_s}–${a.end_s??"末尾"} s`:"";
  if(t.tool==="get_frames")return `${a.camera||"主相机"} 画面${span}`;
  if(t.tool==="get_lidar_bev")return `激光俯视图 ${a.t_s} s`;
  return (TOOLS[t.tool]||t.tool)+span;
}

async function openTask(id){
  const root=base()+"/tasks/"+encodeURIComponent(id);
  let data;
  try{data=await api(root)}catch(error){
    if(!/still running/.test(error.message))throw error;
    return toast("片段正在读取首批画面，稍等一两秒再打开");
  }
  const row=view.rows.find(r=>r.task===id);
  task={id,root,row,data,open:new Set(),image:null,at:0,tab:data.live||!data.annotation?"process":"label",serial:0};
  const cams=data.cameras;
  $("inspect").innerHTML=`<div class="row"><div class="line"><h2>片段 ${esc(row.clip)}</h2><span id="t-state"></span></div><button class="icon" data-close aria-label="关闭">×</button></div>
    <p class="sub" id="t-sub"></p>
    <div class="viewer"><div class="look">
      <div class="screen"><img id="frame" alt="当前画面"><span id="caption"></span></div>
      <div class="line cams">${cams.map(c=>`<button data-camera="${esc(c)}">${c==="bev"?"激光俯视":esc(c)}</button>`).join("")}<small>拖动时间轴，可以查看任意时刻</small></div>
      <input type="range" id="position" min="0" max="${data.duration_s||1}" step=".01" value="0" aria-label="片段时间">
      <div class="row"><strong id="clock"></strong><small id="sensor"></small></div>
      <h4>agent 看过的画面</h4><div class="thumbs" id="thumbs"></div>
      <div class="plots"><div><h4>车速 · m/s</h4><canvas id="speed" width="750" height="180"></canvas></div><div><h4>轨迹 · 前进方向朝上</h4><canvas id="path" width="240" height="180"></canvas></div></div>
    </div><div class="side">
      <div class="control" id="control"><div class="row"><strong id="t-now"></strong><small id="t-clock"></small></div><div class="line" id="t-buttons"></div>
        <form id="t-hint"><label for="hint">给 agent 的指令</label><textarea id="hint" rows="2" maxlength="500" required placeholder="例如：请取 7–11 s 的侧视画面，再确认变道方向"></textarea>
        <div class="actions">${guideHint(row)?'<button type="button" data-example>填入示例指令</button>':""}<button class="primary" id="t-send"></button></div></form></div>
      <nav id="t-tabs"><button data-pane="process">执行过程</button><button data-pane="label">标注结论</button><button data-pane="more">详细记录</button></nav>
      <div id="process" class="pane"></div>
      <div id="label" class="pane"><div id="t-note"></div><fieldset id="t-form" class="plain"><div id="fields-host"></div></fieldset>
        <details><summary>原始 JSON</summary><textarea id="raw" rows="12" spellcheck="false" aria-label="原始 JSON"></textarea><div class="actions"><button type="button" data-raw>应用到表单</button></div></details>
        <div id="t-decide"><label>处理理由<input id="note" maxlength="500" placeholder="会写入审计记录"></label><p id="t-error" class="notice bad" hidden></p>
        <div class="actions"><button data-decision="claim" title="15 分钟内其他人不能处理">领取</button><button data-decision="undecidable">无法判断</button><button class="danger" data-decision="reject">驳回</button><button class="primary" data-decision="accept">校验并放行</button></div></div></div>
      <div id="more" class="pane"></div>
    </div></div>`;
  task.form=annotationForm(data.schema,$("fields-host"),{duration:data.duration_s,seek:(t,cam)=>cam?look(cam,t):moveTo(t),current:()=>({at:+task.at.toFixed(2),image:task.image})});
  $("position").oninput=e=>{moveTo(+e.target.value);clearTimeout(task.wait);task.wait=setTimeout(()=>look(task.camera,task.at),120)};
  $("label").addEventListener("input",()=>{$("t-error").hidden=true});
  $("t-hint").onsubmit=ev=>{ev.preventDefault();act("hint",$("hint").value)};
  $("raw").closest("details").ontoggle=()=>{$("raw").value=JSON.stringify(task.form.value,null,2)};
  $("inspect").onclick=onTaskClick;
  if(!$("review").open)$("review").showModal();
  showTask();
  const last=pictures().at(-1);
  if(last)showEvidence(last.id);else if(cams.length)look(cams[0],0);
  moveTo(last?.t_s||0);
}

// The same image fetched twice has the same id.
const pictures=()=>[...new Map(task.data.evidence.filter(e=>["frame","bev"].includes(e.kind)&&e.id).map(e=>[e.id,e])).values()];
const srcOf=id=>"/api"+task.root+"/images/"+encodeURIComponent(id);
const thumb=e=>`<button data-e="${esc(e.id)}" class="${task.image?.id===e.id?"selected":""}"><img loading="lazy" src="${srcOf(e.id)}" alt="">${e.kind==="bev"?"俯视":esc(e.camera)} ${e.t_s}s</button>`;

// Everything that changes while the task runs. What the reviewer is typing lives outside of it.
function showTask(){
  const d=task.data,l=d.live,state=l?liveState(l):d.status;
  const decidable=!view.archived&&(l?["held","review"].includes(l.phase):["accepted","needs_review","rejected","undecidable"].includes(d.status));
  put($("t-state"),badge(state));
  put($("t-sub"),`${esc(task.row.bag)} · ${esc(d.duration_s)} s　/　${(d.calls||[]).filter(c=>!c.error).length} 次模型调用 · ${usd((d.calls||[]).reduce((n,c)=>n+(c.cost_usd||0),0))}${d.revision?`　/　修订 ${d.revision}`:""}`);
  put($("thumbs"),pictures().sort((a,b)=>a.t_s-b.t_s).map(thumb).join("")||'<small>还没有</small>');
  $("control").hidden=!l||["commit","done"].includes(l.phase);
  if(l){
    put($("t-now"),doing({live:l,state}));
    put($("t-clock"),l.until?`<span data-until="${esc(l.until)}" data-text="${l.phase==="held"?" 后自动继续":" 后转为事后复核"}"></span>`:`<span data-since="${esc(l.since)}"></span>`);
    const swap=text=>task.tab==="label"?'<button data-pane="process">改为给 agent 指令</button>':`<button data-pane="label">${text}</button>`;
    put($("t-buttons"),l.phase==="held"?'<button data-act="release">不干预，继续运行</button>'+swap("接手标注"):l.phase==="review"?swap("检查并修改结论"):l.held?'<button data-act="release">撤销暂停</button>':'<button data-act="hold">❚❚ 在下一步之前暂停</button>');
    $("t-send").textContent={held:"发送并继续",review:"退回给 agent 重做"}[l.phase]||"发送，下一步生效";
    $("t-hint").hidden=l.phase==="unresponsive"||task.tab==="label";
  }
  put($("process"),timeline(d));
  if(!task.form.dirty&&JSON.stringify(d.annotation)!==task.loaded){task.loaded=JSON.stringify(d.annotation);task.form.load(d.annotation,issuesOf(d))}
  $("t-form").disabled=!decidable;
  $("t-decide").hidden=!decidable;
  put($("t-note"),l&&!decidable?'<p class="notice">agent 正在处理。先暂停，就可以接手标注。</p>':l?.phase==="held"&&!d.annotation?'<p class="notice">agent 还没有提交结论。填写下面的表单，这个片段就由你完成，不再调用模型。</p>':verdict(d));
  $("inspect").querySelector('[data-decision="accept"]').textContent=l?.phase==="held"?"提交我的标注":"校验并放行";
  if(task.tab==="more")details();
  for(const id of ["process","label","more"])$(id).hidden=id!==task.tab;
  document.querySelectorAll("#t-tabs [data-pane]").forEach(b=>b.classList.toggle("selected",b.dataset.pane===task.tab));
}
const issuesOf=d=>Object.values(d.evaluation?.checks||{}).flat();
function verdict(d){
  if(!d.evaluation)return "";
  const issues=issuesOf(d).map(i=>explain(i,d.annotation)).concat(d.evaluation.judge?.agree===false?d.evaluation.judge.issues:[]);
  return issues.length?`<div class="notice warn"><strong>自动评估没有通过</strong><ul>${issues.map(i=>`<li>${esc(i)}</li>`).join("")}</ul></div>`:'<div class="notice">自动评估已通过：证据可追溯，与车辆信号一致。</div>';
}
function timeline(d){
  const items=[],by=s=>(d.interventions||[]).filter(i=>i.step===s);
  const add=(kind,title,meta,body="")=>items.push(`<li class="${kind}"><div class="row"><strong>${title}</strong><small>${meta}</small></div>${body}</li>`);
  const found=ids=>{const shown=pictures().filter(e=>ids?.includes(e.id));return shown.length?`<div class="thumbs">${shown.map(thumb).join("")}</div>`:""};
  const people=s=>by(s).forEach(i=>add("person",`${i.actor?esc(i.actor)+" ":""}${DID[i.action]}`,new Date(i.at).toLocaleTimeString("zh-CN",{hour12:false}),i.note?`<blockquote>${esc(i.note)}</blockquote>`:""));
  const seen=(d.tool_log||[]).filter(t=>t.phase==="observe");
  add("",'读取片段概览和关键画面',seconds(seen.reduce((n,t)=>n+t.ms,0)/1000),found(seen.flatMap(t=>t.evidence||[])));
  people(0);
  for(const c of d.calls||[]){
    const time=c.finished_at?seconds(c.finished_at-c.started_at)+" · "+usd(c.cost_usd):"";
    if(c.phase==="judge"){add("",'模型抽检结论',time);continue}
    const tools=(d.tool_log||[]).filter(t=>t.step===c.step),key="s"+c.step;
    const why=c.reasoning?`<details data-key="${key}" ${task.open.has(key)?"open":""}><summary>${esc(c.reasoning.slice(0,96))}${c.reasoning.length>96?"…":""}</summary><p>${esc(c.reasoning)}</p></details>`:"";
    add(c.error?"bad":"",`第 ${c.step} 步${c.error?" · 失败："+esc(c.error):tools.length?" · 取证":" · 提交结论"}`,time+(c.attempt>1?` · 第 ${c.attempt} 次尝试成功`:""),
      why+(tools.length?`<div class="line">${tools.map(t=>`<span class="tool ${t.ok?"":"bad"}">${t.ok?"":"✕ "}${esc(toolCall(t))}</span>`).join("")}</div>`:"")+found(tools.flatMap(t=>t.evidence||[])));
    people(c.step);
  }
  if(d.evaluation)add("",'自动评估',"",`<div class="line">${Object.entries(CHECKS).map(([k,name])=>{const n=(d.evaluation.checks[k]||[]).length;return `<span class="tool ${n?"bad":"ok"}">${n?"✕":"✓"} ${name}${n?" "+n+" 项":""}</span>`}).join("")}${d.evaluation.judge?`<span class="tool ${d.evaluation.judge.agree?"ok":"bad"}">${d.evaluation.judge.agree?"✓":"✕"} 模型抽检</span>`:""}</div>`);
  if(d.review)add("person",`${esc(d.review.actor||"")} ${d.review.accept?"确认放行":d.review.undecidable?"标记为无法判断":"驳回"}`,"",d.review.note?`<blockquote>${esc(d.review.note)}</blockquote>`:"");
  if(d.live)add("now "+(["held","review"].includes(d.live.phase)?"wait":""),doing({live:d.live,state:liveState(d.live)}),`<span data-since="${esc(d.live.since)}"></span>`);
  else if(d.error)add("bad",`失败：${esc(d.error.type)}`,"",`<p>${esc(d.error.message)}</p>`);
  return `<ol class="timeline">${items.join("")}</ol>`;
}
function details(){
  const d=task.data;
  put($("more"),`<h4>评估明细</h4>${block(d.evaluation)}<h4>工具调用</h4>${block(d.tool_log)}<h4>证据清单</h4>${block(d.evidence)}<h4>来源定位</h4>${block(d.source)}<h4>修订历史</h4>${block(d.history)}<h4>引用这个任务的批次</h4>${block(d.affected)}`);
}

async function follow(){
  const serial=++task.serial,data=await api(task.root+"?progress=true");
  if(!$("review").open||serial!==task.serial)return;
  const finished=task.data.live&&!data.live;
  task.data={...task.data,...data};
  if(finished){task.data=await api(task.root);if(!task.form.dirty)task.tab="label"}
  showTask();
}
async function act(action,note=""){
  await api(base()+"/reviews/"+task.id+"/"+action,{operation_id:stamp(),note});
  if(action==="hint"){$("hint").value="";task.tab="process"}
  toast({hold:"会在下一步之前停下",release:"已继续运行",hint:"指令已送达"}[action]);
  await follow();
}
async function decide(action,button){
  const body={operation_id:stamp(),revision:task.data.revision,note:$("note").value.trim()};
  const fail=text=>{$("t-error").textContent=text;$("t-error").hidden=false};
  $("t-error").hidden=true;
  const holes=action==="accept"?task.form.check():[];
  if(action!=="claim"&&!body.note)holes.push("处理理由");
  if(holes.length)return fail("还没有填写："+holes.join("，"));
  if(action==="accept")body.annotation=task.form.value;
  button.disabled=true;
  try{
    await api(base()+"/reviews/"+task.id+"/"+action,body);
  }catch(error){
    const latest=await api(task.root).catch(()=>null);
    if(latest&&latest.revision!==task.data.revision){await openTask(task.id);toast("这个片段刚被更新，已载入最新修订");return}
    return fail(error.message.split(", ").map(i=>explain(i,task.form.value)).join("；"));
  }finally{button.disabled=false}
  if(action==="claim")return toast("已领取，15 分钟内其他人不能处理");
  $("review").close();
  toast("已保存你的决定");
  await refresh();
}
async function onTaskClick(ev){
  const button=ev.target.closest("button"),d=button?.dataset;
  const fold=ev.target.closest("summary")?.parentElement.dataset.key;
  if(fold)task.open[task.open.has(fold)?"delete":"add"](fold);
  if(!d)return;
  if(d.e)showEvidence(d.e);
  if(d.camera)await look(d.camera,task.at);
  if(d.pane){task.tab=d.pane;showTask()}
  if(d.act)await act(d.act);
  if("example" in d)$("hint").value=guideHint(task.row);
  if("raw" in d){try{task.form.replace(JSON.parse($("raw").value));toast("已应用")}catch{toast("JSON 格式不正确")}}
  if(d.decision)await decide(d.decision,button);
}

function showImage(image,src,caption){
  task.image=image;
  task.camera=image.source==="bev"?"bev":image.camera;
  $("frame").src=src;
  $("caption").textContent=caption;
  document.querySelectorAll("[data-e]").forEach(b=>b.classList.toggle("selected",b.dataset.e===image.id));
  document.querySelectorAll("[data-camera]").forEach(b=>b.classList.toggle("selected",b.dataset.camera===task.camera));
}
function showEvidence(id){
  const e=pictures().find(x=>x.id===id);
  const image=e.kind==="bev"?{source:"bev",t_s:e.t_s}:{source:"frame",camera:e.camera,t_s:e.t_s};
  Object.defineProperty(image,"id",{value:id});   // not part of the citation
  showImage(image,srcOf(id),`${refName(image)} · ${e.by==="reviewer"?"复核人引用":"agent 看过"}`);
  moveTo(e.t_s);
}
async function look(camera,t){
  const serial=task.looking=(task.looking||0)+1;
  const r=await api(`${task.root}/look?camera=${encodeURIComponent(camera)}&t_s=${t}`);
  if(serial!==task.looking||!$("review").open)return;
  const image=camera==="bev"?{source:"bev",t_s:r.t_s}:{source:"frame",camera,t_s:r.t_s};
  showImage(image,"data:image/jpeg;base64,"+r.jpeg,`${refName(image)} · 你正在查看`);
  if(Math.abs(task.at-t)>.01)moveTo(t);
}
function plot(id,pts,points,mark){
  const g=$(id).getContext("2d"),{width:w,height:h}=g.canvas;
  g.clearRect(0,0,w,h);
  const all=pts.filter(Boolean);
  if(!all.length)return;
  const {x,y,ticks}=points(all,w,h);
  g.font="20px system-ui";g.fillStyle="#607385";
  for(const [text,tx,ty] of ticks)g.fillText(text,tx,ty);
  g.beginPath();g.strokeStyle="#00785e";g.lineWidth=4;g.lineJoin="round";
  let pen=false;
  for(const p of pts){if(p)g[pen?"lineTo":"moveTo"](x(p),y(p));pen=Boolean(p)}
  g.stroke();
  if(mark){g.fillStyle="#152b3a";g.beginPath();g.arc(x(mark),y(mark),8,0,Math.PI*2);g.fill()}
}
function moveTo(t){
  task.at=t;
  $("position").value=t;
  $("clock").textContent=t.toFixed(2)+" s";
  const near=times=>times.reduce((i,z,k)=>Math.abs(z-t)<Math.abs(times[i]-t)?k:i,0);
  const sig=task.data.signals,way=task.data.trajectory?.points;
  if(sig){
    const v=sig.series.speed_mps,j=near(sig.t_s),end=sig.t_s.at(-1)||1,top=Math.max(1,...v.filter(n=>n!==null));
    $("sensor").textContent=v[j]===null?"车辆信号缺测":`${["缺测","插值","实测"][sig.quality?.speed_mps?.[j]]||"来源未标记"} · ${v[j]} m/s`;
    plot("speed",v.map((n,k)=>n===null?null:[sig.t_s[k],n]),(_,w,h)=>({x:p=>46+p[0]/end*(w-60),y:p=>h-30-p[1]/top*(h-54),ticks:[[top.toFixed(0),8,30],["0",8,h-24],["0 s",46,h-4],[end.toFixed(0)+" s",w-52,h-4]]}),v[j]===null?null:[sig.t_s[j],v[j]]);
  }
  if(way){
    // x is forward (up), y is left: a move to the right goes right on screen. Sideways is stretched to stay visible.
    const side=Math.max(4,...way.map(p=>Math.abs(p.y))),far=Math.max(1,...way.map(p=>p.x)),p=way[near(way.map(q=>q.t_s))];
    plot("path",way.map(q=>[q.x,q.y]),(_,w,h)=>({x:q=>w/2-q[1]/side*(w/2-24),y:q=>h-22-q[0]/far*(h-44),ticks:[["← 左",4,h-4],["右 →",w-50,h-4]]}),[p.x,p.y]);
  }
}
