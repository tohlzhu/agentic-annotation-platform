"use strict";
const $=id=>document.getElementById(id);
const esc=x=>String(x??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const block=v=>`<pre>${esc(JSON.stringify(v,null,2))}</pre>`;
const usd=n=>"$"+Number(n||0).toFixed(4);
const names={running:"运行中",completed:"已结束",paused:"已暂停",agent:"取证中",evaluate:"评估中",commit:"提交中",queued:"排队中",failed:"失败",needs_review:"待复核",invalid:"无效",accepted:"已放行",rejected:"已驳回",undecidable:"无法判断",canceled:"已取消",published:"已发布",archived:"已归档",unavailable:"历史已过期",stale:"有新修订",ready:"待发布"};
const verbs={pause:"暂停",resume:"恢复运行",cancel:"取消批次",retry:"重试失败项",export:"重新对账",publish:"发布结果",withdraw:"撤回发布",ack:"确认消费",cleanup:"回收预览",archive:"回收并归档"};
const badge=s=>`<span class="pill ${esc(s)}">${esc(names[s]||s)}</span>`;
const button=(op,kind="")=>`<button class="${kind}" data-op="${op}">${verbs[op]}</button>`;
const status=b=>b.archived?"archived":b.published?"published":b.delivery?.ready?"ready":b.state;
const stamp=()=>crypto.randomUUID();
let cfg,batches=[],selected="",view,tab="members",filter="",page=0,timer,busy=false;
const base=()=>"/batches/"+encodeURIComponent(selected);
async function api(url,data) {
  const response=await fetch("/api"+url,data?{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(data)}:{});
  const text=await response.text();
  const value=JSON.parse(text.replace(/"(snapshot_id|origin_ns|start_ns|end_ns)":(\d{16,})/g,'"$1":"$2"'));
  if (!response.ok) throw Error(typeof value.detail==="string"?value.detail:JSON.stringify(value.detail||value.code));
  return value;
}
function toast(message){
  const dialog=document.querySelector("dialog[open]");
  (dialog||document.body).append($("toast"));
  $("toast").textContent=message;
  $("toast").hidden=false;
  clearTimeout(timer);
  timer=setTimeout(()=>$("toast").hidden=true,4500);
}
window.addEventListener("unhandledrejection",e=>{e.preventDefault();toast(e.reason.message)});
function renderList(){
  $("total").textContent=batches.length+" 个批次";
  $("list").innerHTML=batches.filter(b=>b.id.includes($("search").value)).map(b=>`<button data-id="${esc(b.id)}" class="${b.id===selected?"selected":""}"><strong>${esc(b.id)}</strong><div class="row">${badge(status(b))}<small>${b.n} 个片段</small></div></button>`).join("")||'<p class="muted">暂无匹配批次</p>';
}
async function refresh(all=true){
  if(all){
    const items=[];
    while(true){
      const part=await api("/batches?limit=200&offset="+items.length);
      items.push(...part);
      if(part.length<200)break;
    }
    batches=items.reverse();
  }
  if(!selected) selected=batches[0]?.id||"";
  renderList();
  if(!selected) {
    $("detail").innerHTML=`<div class="empty"><svg viewBox="0 0 180 108"><rect x="10" y="7" width="160" height="94" rx="12" fill="#e6f4f1"/><path d="M10 58h160m-64 0 47 43H27l47-43" fill="#b0d6cb" stroke="#91c8ba"/><path d="M90 64v35" stroke="#fff" stroke-width="4" stroke-dasharray="6 5"/><rect x="61" y="25" width="60" height="45" rx="6" stroke="#077862" stroke-width="2" fill="none"/><path d="M72 60v-9l7-10h22l7 10v9z" fill="#077862"/></svg><h2>从一批候选片段开始</h2><p class="muted">${cfg.demo?"演示数据包含匀速、急刹、并线和信号缺测。提交后可查看补证、复核和发布过程。":"选择候选快照和配方，预检数据后提交。"}</p><button class="primary" data-new>新建批次</button></div>`;
    return;
  }
  const url=base();
  const b=await api(url+"?limit=500");
  while(selected===b.id && b.rows.length<b.matched){
    const next=await api(url+"?limit=500&offset="+b.rows.length);
    if(!next.rows.length)break;
    b.rows.push(...next.rows);
  }
  if(selected!==b.id)return;
  view=b;
  render(b);
}
function render(b){
  const c=b.counts,d=b.delivery,active=["paused","running"].includes(b.state),ready=d?.ready&&!b.stale;
  const done=["accepted","needs_review","rejected","failed","invalid","undecidable"].reduce((n,k)=>n+(c[k]||0),0);
  const metrics=[["已处理",done+" / "+b.n],["已放行",c.accepted||0],["待复核",c.needs_review||0],["失败 / 无效",(c.failed||0)+(c.invalid||0)],["新增费用",usd(b.cost)]];
  const progress=Object.keys(c).filter(k=>["accepted","needs_review","rejected","failed","invalid","undecidable"].includes(k));
  const cmds=active?button(b.state==="paused"?"resume":"pause")+button("cancel","danger"):
    b.archived?"":(c.failed?button("retry"):"")+(b.state==="completed"?button("export"):"")+button("cleanup")+(ready&&d.revision!==b.published?.revision?button("publish","primary"):"");
  $("detail").innerHTML=`<div class="row"><div class="line"><h2>${esc(b.id)}</h2>${badge(status(b))}${b.stale?badge("stale"):""}</div><div class="line">${cmds}</div></div>
    <p class="sub">${esc(b.recipe)} · ${esc(b.model)}　/　${b.inputs} 行输入　/　${b.inputs-b.n} 行重复</p>
    <div class="metrics">${metrics.map(([k,v])=>`<div><span>${k}</span><strong>${v}</strong></div>`).join("")}</div>
    <div class="progress">${progress.map(k=>`<i class="${k}" style="width:${100*c[k]/b.n}%"></i>`).join("")}</div>
    <div class="row"><small>${progress.map(k=>names[k]+" "+c[k]).join("　")||"正在派单"}</small><small>预算 ${usd(b.progress?.budget||b.budget)} · 重试 ${b.retries} 次${cfg.live?"":" · 模拟用量 "+usd(b.simulated)}</small></div>
    ${b.state==="paused"?`<div class="notice warn">${b.progress.pause_reason==="budget"?"额度不足，请核对用量并提高预算后恢复。":"已停止派单，正在等待在途任务结束。"}</div>`:""}
    ${b.stale?'<div class="notice warn">当前结果与最近快照有差异。重新对账后可发布新修订。</div>':""}
    <nav>${[["members","片段与复核"],["results","交付与回收"],["history","运行记录"]].map(([k,v])=>`<button class="${tab===k?"selected":""}" data-tab="${k}">${v}</button>`).join("")}</nav>
    <div id="panel"></div>`;
  if(tab==="members") renderRows(b);
  if(tab==="results") delivery(b);
  if(tab==="history") $("panel").innerHTML=`<h4>操作记录</h4>${b.actions.map(a=>`<p>${new Date(a.time*1000).toLocaleString()}　${esc(verbs[a.action])}　${esc(a.actor)}</p>`).join("")||"暂无操作"}<details><summary>分次执行费用</summary>${block(b.rows.map(r=>({clip:r.clip,attempts:r.attempts})))}</details><details id="charges"><summary>网关账本与待核对请求</summary><div></div></details><details><summary>分片与任务队列</summary>${block(b.progress||b.state)}</details>`;
  const section=$("charges");
  if(section)section.ontoggle=()=>loadCharges(section);
}
async function loadCharges(section){
  if(!section.open)return;
  const entries=await api(base()+"/billing");
  section.querySelector("div").innerHTML=block(entries);
}
function renderRows(b){
  const rows=b.rows.filter(r=>!filter||r.state===filter);
  $("panel").innerHTML=`<div class="filters">${["",...Object.keys(b.counts)].map(s=>`<button data-filter="${esc(s)}" class="${filter===s?"selected":""}">${names[s]||"全部"} ${b.counts[s]||b.n}</button>`).join("")}</div>
    <div class="scroll"><table><thead><tr><th>片段</th><th>状态</th><th>标注摘要 / 异常</th><th>调用</th><th>耗时</th><th></th></tr></thead><tbody>
    ${rows.slice(page*15,(page+1)*15).map(r=>`<tr><td>${esc(r.clip)}<br><small>${esc(r.bag)}</small></td><td>${badge(r.state)}</td><td>${esc(r.annotation?.summary||r.error||"—")}${r.owner&&r.owner!==b.id?" · 复用":""}</td><td>${r.calls}</td><td>${r.elapsed?r.elapsed.toFixed(1)+" s":"—"}</td><td><button class="link" data-task="${esc(r.task)}" ${!r.revision&&r.state!=="needs_review"?"disabled":""}>${r.state==="needs_review"?"复核":"查看"} →</button></td></tr>`).join("")}</tbody></table></div>
    ${rows.length>15?`<div class="actions"><button data-page="-1" ${page?"":"disabled"}>上一页</button>${page+1}<button data-page="1" ${rows.length>(page+1)*15?"":"disabled"}>下一页</button></div>`:""}`;
}
async function delivery(b){
  const data=await api(base()+"/receipts");
  const path=base();
  if(tab!=="results"||b.id!==selected)return;
  $("panel").innerHTML=`<div class="notice">${b.published?`训练视图已发布 v${b.published.revision}，含 ${b.published.counts.accepted} 条放行标注。`:"仅完成对账且所有片段已处理的批次可以发布。训练视图仅包含放行项。"}</div>
    <div class="line">${b.published?`<a target="_blank" href="/api${base()}/results?training=true">读取训练结果 ↗</a>${button("ack")}${button("withdraw")}`:""}${!b.archived?button("cleanup"):"已归档"}</div>
    ${data.reverse().map(d=>`<div class="card"><div class="row"><strong>交付修订 v${d.revision} · ${d.rows} 条</strong><a target="_blank" href="/api${base()}/results?revision=${d.revision}">读取审计结果 ↗</a></div>
      <p>${Object.entries(d.counts).map(([k,n])=>names[k]+" "+n).join("　")}</p>
      <code>${esc(d.table)}　/　${esc(d.snapshot_id)}</code><details><summary>完整回执</summary>${block(d)}</details>${d.revision>1?`<details><summary>与上一版比较</summary><div id="diff-${d.revision}"></div></details>`:""}</div>`).join("")}`;
  for(const item of data){
    const node=$("diff-"+item.revision);
    if(!node)continue;
    node.parentElement.ontoggle=async()=>{
      if(node.parentElement.open&&!node.textContent){
        node.innerHTML=block(await api(path+"/changes?before="+(item.revision-1)+"&after="+item.revision));
      }
    };
  }
}
async function newBatch(){
  cfg=await api("/config");
  $("submit").reset();
  $("name").value="drive-"+Date.now().toString().slice(-8);
  $("mode").textContent=cfg.project+" · "+(cfg.live?"实时推理 · "+cfg.region+" · 将产生费用":"离线演示 · 合成素材与模拟推理");
  $("faultLabel").hidden=cfg.live;
  $("dataset").innerHTML=cfg.datasets.map(k=>`<option value="${esc(k)}">${k==="missing-index.jsonl"?"模拟缺少 E 索引":esc(k)}</option>`).join("");
  if(cfg.datasets.includes("driving.jsonl"))$("dataset").value="driving.jsonl";
  $("recipe").innerHTML=Object.entries(cfg.recipes).map(([k,v])=>`<option value="${esc(k)}">${esc(v)} · ${esc(k)}</option>`).join("");
  $("create").showModal();
  await loadClips();
}
async function loadClips(){
  $("go").disabled=true;
  $("preview").textContent="选择片段后运行预检。";
  if(!$("dataset").value){$("preview").textContent="请先登记 JSONL 候选集。";return}
  const rows=await api("/datasets/"+encodeURIComponent($("dataset").value));
  $("clips").innerHTML=[...new Map(rows.map(r=>[r.clip,r])).values()].map(r=>`<label><input type="checkbox" value="${esc(r.clip)}" checked> ${esc(r.clip)} · ${r.start_ns?esc(r.start_ns)+"–"+esc(r.end_ns):"整段"}</label>`).join("");
}
function formInput(){
  const clips=[...document.querySelectorAll("#clips input:checked")].map(n=>n.value);
  if(!clips.length)throw Error("请选择片段");
  return {batch_id:$("name").value,dataset:$("dataset").value,recipe:$("recipe").value,clips,
    budget:+$("budget").value,concurrency:+$("concurrency").value,wait_s:+$("wait").value,
    fault:$("fault").checked,policy:$("policy").value};
}
$("new").onclick=newBatch;
$("dataset").onchange=loadClips;
$("submit").oninput=()=>{$("go").disabled=true;$("preview").textContent="设置已变更，请重新预检。"};
$("check").onclick=async()=>{
  if(!$("submit").reportValidity())return;
  const b=await api("/preflight",formInput());
  $("preview").innerHTML=`<strong>${b.lines} 行输入 · ${b.count} 个片段 · ${b.duplicates} 行重复</strong><br>${esc(b.model)} · 最多 ${b.input_limit.toLocaleString()} 输入 tokens<br>${cfg.live?"":"模拟"}推理估算 ${b.agent_estimate_usd.map(usd).join(" – ")}，另计复评与重试。${b.issues.length?block(b.issues):""}<details><summary>样例来源与计价依据</summary>${b.preview_jpeg?`<img alt="候选片段首帧" style="max-width:100%" src="data:image/jpeg;base64,${b.preview_jpeg}">`:""}${block([b.sample,b.price])}</details>`;
  $("go").disabled=b.issues.length>0;
};
$("submit").onsubmit=async ev=>{
  ev.preventDefault();
  $("go").disabled=true;
  const b=await api("/batches",formInput());
  $("create").close(); selected=b.id;tab="members";filter="";page=0;
  await refresh();
};
$("search").oninput=renderList;

async function operate(op){
  const b=view;
  let text={cancel:"停止派单并取消在途任务。已产生的费用会保留。",resume:"如因预算暂停，可在核对费用后提高额度。",publish:"发布后下游可以按快照读取全部放行项。",withdraw:"已保存的历史快照仍可审计。",retry:"只重做已失败项。完成的片段直接复用。",export:"从最新结果重新生成交付回执，保留旧修订。",pause:"停止新派单，已在运行的任务继续执行。"}[op]||"";
  if(op==="cleanup"){
    const preview=await api(base()+"/actions/cleanup",{operation_id:stamp()});
    if(preview.data.workflows){toast("仍有 "+preview.data.workflows+" 个工作流正在排空，请稍后重试");return}
    text=`可回收 ${preview.data.exclusive_bytes} 字节临时预览及本批次的复核租约。原始数据、证据、快照和审计记录继续保留。归档后不能再编辑此批次。`;
    op="archive";
  }
  $("verb").textContent=verbs[op];
  $("message").textContent=text;
  $("fields").innerHTML=op==="ack"?'<label>消费方标识<input id="consumer" required></label>':["resume","retry"].includes(op)?`<label>预算（美元）<input id="cap" value="${b.progress?.budget||b.budget||1}" min="0.0001" max="300" step="0.0001" type="number"></label>`:"";
  $("confirm").showModal();
  const data={operation_id:stamp(),revision:(["withdraw","ack"].includes(op)?b.published:b.delivery)?.revision};
  $("approve").onsubmit=async e=>{
    e.preventDefault();
    if($("consumer")) data.note=$("consumer").value;
    if($("cap")) data.budget=+$("cap").value;
    await api(base()+"/actions/"+op,data);
    $("confirm").close();
    toast("操作已记录");
    await refresh();
  };
}
async function inspect(task){
  const root=base()+"/tasks/"+encodeURIComponent(task);
  const r=await api(root);
  const row=view.rows.find(v=>v.task===task);
  const imgs=r.evidence.filter(e=>["bev","frame"].includes(e.kind)&&e.id).sort((a,b)=>a.t_s-b.t_s);
  const src=e=>"/api"+root+"/images/"+encodeURIComponent(e.id);
  const can=!view.archived && ["accepted","needs_review","rejected","undecidable"].includes(r.status);
  const citations=Object.entries(r.citations||{}).map(([claim,id])=>{
    const item=r.evidence.find(e=>e.id===id);
    if(!item)return "";
    const i=imgs.findIndex(e=>e.id===id);
    return `<button ${i>=0?'data-i="'+i+'"':'data-t="'+(item.window_s?.[0]||0)+'"'}>${esc(claim)} · ${esc(item.camera||item.kind)}</button>`;
  }).join("");
  $("inspect").innerHTML=`<div class="row"><h2>片段 ${esc(row.clip)}　${badge(r.status)}</h2><button class="icon" data-close aria-label="关闭">×</button></div>
    <p class="sub">${esc(row.bag)} · ${esc(r.duration_s)} s　/　修订 ${r.revision} · ${esc(row.trace)}</p>
    <div class="viewer"><div>
    <div class="screen">${imgs.length?'<img id="frame" alt="当前证据">':"无已展示图像"}</div>
    <div class="thumbs">${imgs.map((e,i)=>`<button data-i="${i}"><img src="${src(e)}" alt="">${esc(e.camera||"BEV")} ${e.t_s}s</button>`).join("")}</div>
    <input type="range" id="position" min="0" max="${r.duration_s||1}" step=".01" value="0" aria-label="传感器时间">
    <div class="row"><strong id="clock"></strong><small id="sensor"></small></div>
    <div class="plots"><div><h4>车速 · m/s</h4><canvas id="speed" width="750" height="220"></canvas></div>
    <div><h4>轨迹 · m</h4><canvas id="path" width="240" height="220"></canvas></div></div>
    <details><summary>工具与取证记录</summary>${block(r.tool_log)}${block(r.evidence)}</details>
    <details><summary>原始定位、尝试与复核历史</summary>${block(r.source)}${block(r.history)}</details>
    </div><div><h3>标注结论</h3><p>${esc(r.annotation?.summary)}</p>
    <div class="line">${(r.annotation?.events||[]).map(v=>`<button data-t="${v.start_s}">${esc(v.type)} · ${v.start_s}–${v.end_s} s</button>`).join("")}</div>
    <div class="notice">${esc(Object.values(r.evaluation?.checks||{}).flat().join(" · ")||row.error||"规则与证据检查通过")}</div>
    <details><summary>逐项定位证据</summary><div class="line">${citations}</div></details>
    <details><summary>引用这个任务的批次</summary>${block(r.affected)}</details>
    <details><summary>评估规则与模型复评</summary>${block(r.evaluation)}</details>
    <label>结构化标注<textarea rows="13" id="annotation" spellcheck="false" ${can?"":"readonly"}>${esc(JSON.stringify(r.annotation,null,2))}</textarea></label>
    ${can?`<label>复核理由<input id="note" required maxlength="500"></label><div class="actions"><button data-decision="claim">领取</button><button data-decision="undecidable">无法判断</button><button class="danger" data-decision="reject">驳回</button><button class="primary" data-decision="accept">校验并放行</button></div>`:""}</div></div>`;
  if(!$("review").open)$("review").showModal();
  const plot=(id,arr,t,times)=>{
    const canvas=$(id),g=canvas.getContext("2d"),w=canvas.width,h=canvas.height;
    g.clearRect(0,0,w,h);
    const pts=arr.filter(Boolean);
    if(!pts.length)return;
    const xs=pts.map(p=>p[0]),ys=pts.map(p=>p[1]),lo=Math.min(0,...ys),hi=Math.max(1,...ys);
    const x=v=>12+(v-Math.min(...xs))*(w-24)/Math.max(1,Math.max(...xs)-Math.min(...xs));
    const y=v=>h-18-(v-lo)*(h-36)/(hi-lo);
    g.beginPath();g.strokeStyle="#008a73";g.lineWidth=4;
    let start=true;
    arr.forEach(p=>{if(!p){start=true;return}g[start?"moveTo":"lineTo"](x(p[0]),y(p[1]));start=false});
    g.stroke();
    const j=times.reduce((i,z,k)=>Math.abs(z-t)<Math.abs(times[i]-t)?k:i,0);
    if(arr[j]){g.fillStyle="#17354c";g.beginPath();g.arc(x(arr[j][0]),y(arr[j][1]),8,0,Math.PI*2);g.fill()}
    return j;
  };
  function position(t,i){
    $("position").value=t;
    $("clock").textContent=t.toFixed(2)+" s";
    if(imgs.length){
      if(i===undefined)i=imgs.reduce((k,img,j)=>Math.abs(img.t_s-t)<Math.abs(imgs[k].t_s-t)?j:k,0);
      $("frame").src=src(imgs[i]);
      document.querySelectorAll("[data-i]").forEach((el,k)=>el.classList.toggle("selected",i===k));
    }
    const sig=r.signals,pts=r.trajectory?.points;
    if(sig){
      const vals=sig.series.speed_mps;
      const j=plot("speed",vals.map((v,k)=>v===null?null:[sig.t_s[k],v]),t,sig.t_s);
      const kind=["缺测","插值","实测"][sig.quality?.speed_mps?.[j]]||"来源未标记";
      $("sensor").textContent=kind+" · "+(vals[j]??"—")+" m/s";
    }
    if(pts)plot("path",pts.map(p=>[p.x,p.y]),t,pts.map(p=>p.t_s));
  }
  position(0);
  $("position").oninput=e=>position(+e.target.value);
  $("inspect").onclick=async ev=>{
    const d=ev.target.closest("button")?.dataset;
    if(!d)return;
    if(d.i!==undefined)position(imgs[d.i].t_s,+d.i);
    if(d.t!==undefined)position(+d.t);
    if(d.decision){
      const body={operation_id:stamp(),revision:r.revision,note:$("note").value};
      if(d.decision!=="claim"&&!$("note").reportValidity())return;
      if(d.decision==="accept")body.annotation=JSON.parse($("annotation").value);
      try {
        await api(base()+"/reviews/"+task+"/"+d.decision,body);
      } catch(error) {
        const latest=await api(root);
        if(latest.revision!==r.revision){
          await inspect(task);
          toast("复核结果已更新，已载入最新修订。");
          return;
        }
        throw error;
      }
      if(d.decision!=="claim"){$("review").close();await refresh()}
      toast(d.decision==="claim"?"已领取，租约 15 分钟":"已保存复核决定");
    }
  };
}
document.addEventListener("click",async e=>{
  const el=e.target.closest("button");
  if(!el)return;
  const d=el.dataset;
  if("close" in d)el.closest("dialog").close();
  if("new" in d)newBatch();
  if(d.id){selected=d.id;tab="members";filter="";page=0;await refresh(false)}
  if(d.op)await operate(d.op);
  if(d.tab){tab=d.tab;render(view)}
  if(d.filter!==undefined){filter=d.filter;page=0;renderRows(view)}
  if(d.page){page+=+d.page;renderRows(view)}
  if(d.task)await inspect(d.task);
});
async function init(){
  cfg=await api("/config");
  $("connection").textContent=cfg.live?"● 实时推理":"● 离线演示";
  $("project").textContent=cfg.project;
  await refresh();
  setInterval(async()=>{
    if(busy||document.hidden||document.querySelector("dialog[open],details[open]"))return;
    busy=true;
    try{await refresh()}finally{busy=false}
  },5000);
}
init();
