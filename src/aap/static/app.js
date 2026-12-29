"use strict";
const $=id=>document.getElementById(id);
const esc=x=>String(x??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const block=v=>`<pre>${esc(JSON.stringify(v,null,2))}</pre>`;
const usd=n=>"$"+Number(n||0).toFixed(4);
// state: [label, group, icon]. Groups are the segments of the progress bar; colour never stands alone.
const STATES={accepted:["已放行","good","✓"],rejected:["已驳回","closed","✕"],undecidable:["无法判断","closed","?"],needs_review:["待复核","need","!"],held:["等你处理","need","❚❚"],pausing:["即将暂停","run","❚❚"],agent:["标注中","run","●"],evaluate:["评估中","run","●"],commit:["保存中","run","●"],done:["保存中","run","●"],queued:["排队中","wait","○"],failed:["失败","bad","✕"],invalid:["结论无效","bad","✕"],unresponsive:["等待 worker","bad","…"],
  running:["运行中","run","●"],completed:["已结束","good","✓"],paused:["已暂停","need","❚❚"],canceled:["已取消","bad","✕"],terminated:["已终止","bad","✕"],timed_out:["超时","bad","✕"],published:["已发布","good","✓"],archived:["已归档","closed","▣"],unavailable:["历史已过期","closed","…"],stale:["有新修订","need","!"],ready:["待发布","need","!"]};
const GROUPS={good:"已放行",closed:"已驳回 / 无法判断",need:"等你处理",run:"处理中",bad:"失败 / 无效",wait:"排队中"};
const stateOf=s=>STATES[s]||[s,"closed",""];
const names=new Proxy(STATES,{get:(t,k)=>t[k]?.[0]||k});
const verbs={pause:"暂停",resume:"恢复运行",cancel:"取消批次",retry:"重试失败项",export:"重新对账",publish:"发布结果",withdraw:"撤回发布",ack:"确认消费",cleanup:"回收预览",archive:"回收并归档"};
const badge=s=>`<span class="pill ${stateOf(s)[1]}"><i aria-hidden="true">${stateOf(s)[2]}</i> ${esc(stateOf(s)[0])}</span>`;
const button=(op,kind="")=>`<button class="${kind}" data-op="${op}">${verbs[op]}</button>`;
const status=b=>b.archived?"archived":b.published?"published":b.delivery?.ready?"ready":b.state;
const stamp=()=>crypto.randomUUID();
let cfg,batches=[],selected="",view,tab="members",filter="",page=0,timer;
// Polling must not disturb what is on screen: a node is written only when its content changed.
const shown=new WeakMap();
function put(node,html){if(shown.get(node)===html)return;shown.set(node,html);node.innerHTML=html;ticking(node)}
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
  put($("list"),batches.filter(b=>b.id.includes($("search").value)).map(b=>`<button data-id="${esc(b.id)}" class="${b.id===selected?"selected":""}"><strong>${esc(b.id)}</strong><div class="row">${badge(status(b))}<small>${b.n} 个片段</small></div></button>`).join("")||'<p class="muted">暂无匹配批次</p>');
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
  $("welcome").hidden=Boolean(selected);
  $("detail").hidden=!selected;
  if(!selected)return;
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
const liveState=l=>l.phase==="review"?"needs_review":l.phase==="agent"&&l.held?"pausing":l.phase;
// One line on what is happening to a task right now.
function doing(r){
  const l=r.live;
  if(!l)return r.state==="queued"?"等待派单":esc(r.annotation?.summary||(r.error?"失败："+r.error:"没有结论"));
  if(l.phase==="unresponsive")return "没有 worker 响应，恢复后会自动接着做";
  if(l.retry)return `第 ${l.retry.attempt} 次重试中：${esc(l.retry.reason)}`;
  if(l.phase==="held")return l.step?`已在第 ${l.step+1} 步之前停下，等你给指令或接手`:"停在开始之前的检查点，等你给指令或接手";
  if(l.phase==="review")return "agent 已提交结论，等你复核";
  if(l.phase==="evaluate")return "正在核对证据和信号规则";
  if(l.phase!=="agent")return "正在保存结果";
  if(!l.max_steps)return "正在读取片段概览和关键画面";
  if(l.held)return `第 ${l.step+1} 步结束后暂停`;
  return `第 ${l.step+1} 步（最多 ${l.max_steps} 步）· 模型分析中`+(l.hints?" · 指令已送达":l.tools.length?" · 刚取回"+[...new Set(l.tools)].map(t=>TOOLS[t]||t).join("、"):"");
}
const STAGES=["取证标注","自动评估","人工复核","保存"];
function stages(l){
  const at={agent:0,held:0,evaluate:1,review:2,commit:3,done:3}[l.phase]??0;
  return `<span class="stages" role="img" aria-label="当前阶段：${STAGES[at]}" title="${STAGES.join(" → ")}">${STAGES.map((_,i)=>`<i class="${i<at?"past":i===at?"now":""}"></i>`).join("")}</span>`;
}
const picture=(b,r)=>`<img loading="lazy" alt="" src="/api${base()}/tasks/${encodeURIComponent(r.task)}/images/${encodeURIComponent(r.live.image)}">`;

function render(b){
  const d=b.delivery,active=["paused","running"].includes(b.state),ready=d?.ready&&!b.stale;
  const cmds=active?button(b.state==="paused"?"resume":"pause")+button("cancel","danger"):
    b.archived?"":(b.counts.failed?button("retry"):"")+(b.state==="completed"?button("export"):"")+button("cleanup")+(ready&&d.revision!==b.published?.revision?button("publish","primary"):"");
  put($("top"),`<div class="row"><div class="line"><h2>${esc(b.id)}</h2>${badge(status(b))}${b.stale?badge("stale"):""}</div><div class="line">${cmds}</div></div>
    <p class="sub">${esc(b.recipe)} · ${esc(b.model)}${cfg.simulated?"（离线模拟，不产生费用）":""}　/　${b.inputs} 行输入${b.inputs>b.n?`，其中 ${b.inputs-b.n} 行重复`:""}</p>
    ${b.state==="paused"?`<div class="notice warn">${b.progress.pause_reason==="budget"?"剩余预算不够再开始一个片段，已停止派单。核对费用后提高预算并恢复。":"已停止派单，进行中的片段会继续做完。"}</div>`:""}
    ${b.stale?'<div class="notice warn">当前结果与最近快照有差异。重新对账后可发布新修订。</div>':""}`);
  guide(b);
  board(b,active);
  todo(b,active);
  put($("tabs"),[["members","片段"],["results","交付与回收"],["history","运行记录"]].map(([k,v])=>`<button class="${tab===k?"selected":""}" data-tab="${k}">${v}</button>`).join(""));
  if(tab==="members")renderRows(b);
  if(tab==="results"&&!$("panel").querySelector("details[open]"))delivery(b);
  if(tab==="history"&&!$("panel").querySelector("details[open]"))put($("panel"),`<h4>操作记录</h4>${b.actions.map(a=>`<p>${new Date(a.time*1000).toLocaleString("zh-CN",{hour12:false})}　${esc(verbs[a.action])}　${esc(a.actor)}</p>`).join("")||"暂无操作"}<details><summary>每个片段的历次执行与费用</summary>${block(b.rows.map(r=>({clip:r.clip,attempts:r.attempts})))}</details><details><summary>分片与任务队列</summary>${block(b.progress||b.state)}</details>`);
}
// Overall progress: how far, who has to act, how long, how much.
function board(b,active){
  const groups=Object.fromEntries(Object.keys(GROUPS).map(g=>[g,0]));
  for(const [state,n] of Object.entries(b.counts))groups[stateOf(state)[1]]+=n;
  const finished=b.rows.filter(r=>r.revision).length,shownGroups=Object.entries(groups).filter(([,n])=>n);
  const budget=b.progress?.budget||b.budget,part=v=>Math.min(100,100*v/budget);
  const elapsed=b.started_at?((b.closed_at?new Date(b.closed_at):new Date())-new Date(b.started_at))/1000:0;
  const left=active&&!groups.need&&finished>=2&&finished<b.n?elapsed/finished*(b.n-finished):0;
  put($("board"),`<div class="metrics">
      <div><span>已完成</span><strong>${finished} / ${b.n}</strong><small>${Math.round(100*finished/b.n)}%</small></div>
      <div class="${groups.need?"alert":""}"><span>等你处理</span><strong>${groups.need}</strong><small>${groups.need?"见下方列表":"暂时没有"}</small></div>
      <div><span>${active?"已用时":"总用时"}</span><strong>${b.started_at?(active?`<span data-since="${esc(b.started_at)}"></span>`:seconds(elapsed)):"—"}</strong><small>${left?"按当前速度约还需 "+seconds(Math.ceil(left/10)*10):active&&groups.need?"等待人工的时间也计入":"&nbsp;"}</small></div>
      <div><span>费用${budget?" / 预算":""}</span><strong>${usd(b.cost)}${budget?`<em> / $${budget}</em>`:""}</strong>
        ${budget?`<div class="meter" role="meter" aria-valuemin="0" aria-valuemax="${budget}" aria-valuenow="${b.cost.toFixed(4)}" aria-label="已用预算"><i style="width:${part(b.cost)}%"></i><b style="width:${Math.max(0,part(b.cost+b.reserved)-part(b.cost))}%"></b></div>`:""}
        <small>${b.reserved?`另为进行中的片段预留 ${usd(b.reserved)}`:b.unknown?`含 ${b.unknown} 次没有收到回复的调用，按上限计`:"&nbsp;"}</small></div></div>
    <div class="progress" role="img" aria-label="${shownGroups.map(([g,n])=>GROUPS[g]+" "+n).join("，")}">${shownGroups.map(([g,n])=>`<i class="${g}" style="flex:${n}" title="${GROUPS[g]} ${n}"></i>`).join("")}</div>
    <div class="legend">${shownGroups.map(([g,n])=>`<span><i class="${g}"></i>${GROUPS[g]} <b>${n}</b></span>`).join("")}</div>`);
  document.title=(groups.need?`(${groups.need}) 等你处理 · `:"")+"AAP 标注工作台";
}
function todo(b,active){
  const rows=b.archived?[]:b.rows.filter(r=>stateOf(r.state)[1]==="need");
  $("todo").hidden=!rows.length&&!active;
  put($("todo"),rows.length?`<h3>需要你处理</h3><div class="cards">${rows.slice(0,12).map(r=>`<article>
      ${r.live?.image?picture(b,r):""}<div><div class="line"><strong>片段 ${esc(r.clip)}</strong>${badge(r.state)}</div>
      <p>${doing(r)}</p>${r.live?.issues?.length?`<p class="issue">${esc(explain(r.live.issues[0]))}</p>`:""}
      ${r.live?.until?`<small data-until="${esc(r.live.until)}" data-text="${r.state==="held"?" 后自动继续":" 后转为事后复核"}"></small>`:""}</div>
      <button class="primary" data-task="${esc(r.task)}">${r.state==="held"?"去处理":"去复核"}</button></article>`).join("")}</div>${rows.length>12?`<small>还有 ${rows.length-12} 个，见下方列表</small>`:""}`
    :'<p class="calm"><b>✓</b> 暂时没有等你处理的片段。标注中的片段也可以随时点开，暂停或给出指令。</p>');
}
function renderRows(b){
  const rows=b.rows.filter(r=>!filter||r.state===filter);
  put($("panel"),`<div class="filters">${["",...Object.keys(b.counts)].map(s=>`<button data-filter="${esc(s)}" class="${filter===s?"selected":""}">${s?names[s]:"全部"} ${s?b.counts[s]:b.n}</button>`).join("")}</div>
    <div class="scroll"><table><thead><tr><th>片段</th><th>状态</th><th>正在做什么 / 结论</th><th>用时</th><th>费用</th><th></th></tr></thead><tbody>
    ${rows.slice(page*15,(page+1)*15).map(r=>`<tr class="${stateOf(r.state)[1]}"><td><div class="line">${r.live?.image?picture(b,r):""}<span>${esc(r.clip)}<br><small>${esc(r.bag)}</small></span></div></td>
      <td>${badge(r.live?liveState(r.live):r.state)}${r.live?stages(r.live):""}</td>
      <td class="now"><span class="clamp">${doing(r)}</span>${r.human?' <span class="tag">人工参与</span>':""}${r.owner&&r.owner!==b.id?' <span class="tag">复用</span>':""}</td>
      <td>${r.live?.started_at?`<span data-since="${esc(r.live.started_at)}"></span>`:r.elapsed?seconds(r.elapsed):"—"}</td><td>${r.calls?usd(r.cost)+`<br><small>${r.calls} 次调用</small>`:"—"}</td>
      <td><button class="${stateOf(r.state)[1]==="need"?"primary":"link"}" data-task="${esc(r.task)}" ${r.live||r.revision?"":"disabled"}>${{held:"处理",needs_review:"复核"}[r.state]||(r.live?"查看过程":"查看")}</button></td></tr>`).join("")}</tbody></table></div>
    ${rows.length>15?`<div class="actions"><button data-page="-1" ${page?"":"disabled"}>上一页</button>${page+1}<button data-page="1" ${rows.length>(page+1)*15?"":"disabled"}>下一页</button></div>`:""}`);
}
// Demo walkthrough: one batch that needs a person twice, ticked off from the real state of its clips.
const WALK="collab-";
const guideHint=r=>selected.startsWith(WALK)&&r.clip==="C"?"轨迹工具的 y 轴向左为正：y 从 0 变到 -4 m 表示自车向右移动。请取 7–11 s 的侧视画面核对，再确定变道方向。":"";
function guide(b){
  $("guide").hidden=!cfg.demo||!b.id.startsWith(WALK)||Boolean(b.archived);
  if($("guide").hidden)return;
  const row=c=>b.rows.find(r=>r.clip===c)||{},C=row("C"),D=row("D");
  const go=r=>["held","needs_review"].includes(r.state)?`<button class="primary small" data-task="${esc(r.task)}">打开片段 ${esc(r.clip)}</button>`:"";
  const steps=[[["A","B","E"].every(c=>row(c).revision||row(c).state==="needs_review"),"看 agent 自动标注","片段 A、B、E 没有设检查点。点开任意一个，可以看到每一步的理由、取回的画面和费用。",""],
    [Boolean(C.human),"给片段 C 一条指令","画面里前车向左漂，其实是自车向右变道。agent 单独做时常标错方向或漏标，所以让它先停下，由你提醒一句。",go(C)],
    [Boolean(D.revision&&D.human),"接手片段 D","7–11 秒的车辆信号缺失，需要人来判断。查看画面和曲线，在表单里填写结论并提交。",go(D)],
    [Boolean(b.published),"发布结果","全部片段处理完后，点右上角的“发布结果”。下游只会读到放行的标注。",b.delivery?.ready&&!b.stale&&!b.published?button("publish","primary small"):""]];
  const now=steps.findIndex(s=>!s[0]);
  put($("guide"),`<h3>人机协同演示</h3><ol>${steps.map(([done,title,text,action],i)=>`<li class="${done?"done":i===now||action?"now":""}"><b>${done?"✓":i+1}</b><div><strong>${title}</strong><p>${text}</p>${done?"":action}</div></li>`).join("")}</ol>`);
}
async function startWalk(){
  const recipe=Object.keys(cfg.recipes)[0],id=WALK+Date.now().toString().slice(-8);
  const b=await api("/batches",{batch_id:id,dataset:"driving.jsonl",recipe,hold:["C","D"],budget:1,concurrency:5,wait_s:900});
  await pick(b.id);
}
async function pick(id){selected=id;tab="members";filter="";page=0;await refresh()}
async function delivery(b){
  const data=await api(base()+"/receipts");
  const path=base();
  if(tab!=="results"||b.id!==selected)return;
  put($("panel"),`<div class="notice">${b.published?`训练视图已发布 v${b.published.revision}，含 ${b.published.counts.accepted} 条放行标注。`:"仅完成对账且所有片段已处理的批次可以发布。训练视图仅包含放行项。"}</div>
    <div class="line">${b.published?`<a target="_blank" href="/api${base()}/results?training=true">读取训练结果 ↗</a>${button("ack")}${button("withdraw")}`:""}${!b.archived?button("cleanup"):"已归档"}</div>
    ${data.reverse().map(d=>`<div class="card"><div class="row"><strong>交付修订 v${d.revision} · ${d.rows} 条</strong><a target="_blank" href="/api${base()}/results?revision=${d.revision}">读取审计结果 ↗</a></div>
      <p>${Object.entries(d.counts).map(([k,n])=>names[k]+" "+n).join("　")}</p>
      <code>${esc(d.table)}　/　${esc(d.snapshot_id)}</code><details><summary>完整回执</summary>${block(d)}</details>${d.revision>1?`<details><summary>与上一版比较</summary><div id="diff-${d.revision}"></div></details>`:""}</div>`).join("")}`);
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
  $("mode").textContent=cfg.project+" · "+(cfg.simulated?"离线模拟模型，不产生费用":"通过 LiteLLM 调用真实模型，会产生费用")+(cfg.demo?" · 合成素材":"");
  $("faultLabel").hidden=!cfg.demo;
  if(cfg.demo)$("wait").value=900;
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
  $("clips").innerHTML=[...new Map(rows.map(r=>[r.clip,r])).values()].map(r=>`<div><label><input type="checkbox" data-clip value="${esc(r.clip)}" checked> ${esc(r.clip)} · ${r.start_ns?esc(r.start_ns)+"–"+esc(r.end_ns):"整段"}</label><label class="hold"><input type="checkbox" data-hold value="${esc(r.clip)}"> 先停下等我</label></div>`).join("");
}
function formInput(){
  const checked=kind=>[...document.querySelectorAll(`#clips [data-${kind}]:checked`)].map(n=>n.value),clips=checked("clip");
  if(!clips.length)throw Error("请选择片段");
  return {batch_id:$("name").value,dataset:$("dataset").value,recipe:$("recipe").value,clips,hold:checked("hold").filter(c=>clips.includes(c)),
    budget:+$("budget").value,concurrency:+$("concurrency").value,wait_s:+$("wait").value,
    fault:$("fault").checked,policy:$("policy").value};
}
$("new").onclick=newBatch;
$("dataset").onchange=loadClips;
$("submit").oninput=()=>{$("go").disabled=true;$("preview").textContent="设置已变更，请重新预检。"};
$("check").onclick=async()=>{
  if(!$("submit").reportValidity())return;
  const b=await api("/preflight",formInput());
  $("preview").innerHTML=`<strong>${b.lines} 行输入 · ${b.count} 个片段 · ${b.duplicates} 行重复</strong><br>${esc(b.model)} · 最多 ${b.input_limit.toLocaleString()} 输入 tokens<br>费用上限 ${usd(b.ceiling_usd)}（每个片段都用满步数和输出时；含一次模型抽检）。${b.issues.length?block(b.issues):""}<details><summary>样例来源与计价依据</summary>${b.preview_jpeg?`<img alt="候选片段首帧" style="max-width:100%" src="data:image/jpeg;base64,${b.preview_jpeg}">`:""}${block([b.sample,b.price])}</details>`;
  $("go").disabled=b.issues.length>0;
};
$("submit").onsubmit=async ev=>{
  ev.preventDefault();
  $("go").disabled=true;
  const b=await api("/batches",formInput());
  $("create").close();
  await pick(b.id);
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
document.addEventListener("click",async e=>{
  const el=e.target.closest("button");
  if(!el)return;
  const d=el.dataset;
  if("close" in d)el.closest("dialog").close();
  if("new" in d)newBatch();
  if("walk" in d){el.disabled=true;try{await startWalk()}finally{el.disabled=false}}
  if(d.id)await pick(d.id);
  if(d.op)await operate(d.op);
  if(d.tab){tab=d.tab;render(view)}
  if(d.filter!==undefined){filter=d.filter;page=0;renderRows(view)}
  if(d.page){page+=+d.page;renderRows(view)}
  if(d.task)await openTask(d.task);
});
// Elapsed times and countdowns tick between two polls.
function ticking(root=document){
  for(const n of root.querySelectorAll("[data-since]"))n.textContent=seconds(Math.max(0,Math.floor((Date.now()-new Date(n.dataset.since))/1000)));
  for(const n of root.querySelectorAll("[data-until]"))n.textContent=seconds(Math.max(0,Math.floor((new Date(n.dataset.until)-Date.now())/1000)))+n.dataset.text;
}
let rounds=0;
async function poll(){
  const dialog=document.querySelector("dialog[open]"),active=["running","paused"].includes(view?.state);
  try{
    if(!document.hidden){
      if(dialog===$("review")){if(task.data.live)await follow()}
      else if(!dialog)await refresh(rounds++%5===0);
      put($("connection"),`● ${cfg.simulated?"离线模拟":"已连接 LiteLLM 模型"}`);
    }
  }catch(error){
    put($("connection"),'<span class="lost">● 与服务的连接中断，正在重试</span>');
  }
  setTimeout(poll,active&&view.n<=500?2000:5000);
}
async function init(){
  cfg=await api("/config");
  $("project").textContent=cfg.project;
  document.querySelectorAll("[data-walk]").forEach(n=>n.hidden=!cfg.demo);
  await refresh();
  setInterval(()=>ticking(),1000);
  poll();
}
init();
