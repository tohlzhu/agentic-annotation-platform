"use strict";
// Annotation form generated from the recipe's JSON schema. The draft is a plain annotation object; an unfilled
// required field stays undefined until the reviewer chooses something.
const LABELS={scene:"场景",weather:"天气",lighting:"光照",road_type:"道路类型",confidence:"置信度",evidence:"证据",events:"驾驶事件",type:"类型",start_s:"开始（秒）",end_s:"结束（秒）",actors:"相关对象",description:"说明",corner_case:"特殊场景",is_corner_case:"是否特殊场景",reason:"理由",summary:"摘要",tags:"场景标签",label:"标签",state:"状态",risk:"风险",intents:"参与者意图",actor_id:"参与者",intent:"意图",alternatives:"其他可能",contradictions:"矛盾点",diagnosis:"问题诊断",phenomenon:"现象",hypothesis:"假设",counterevidence:"反证",open_questions:"待确认问题"};
const VALUES={clear:"晴",cloudy:"多云",rain:"雨",snow:"雪",fog:"雾",unknown:"无法判断",day:"白天",dusk_dawn:"晨昏",night:"夜间",tunnel:"隧道",highway:"高速",urban:"城市",rural:"乡村",parking:"停车场",hard_brake:"急刹车",stop:"停车",start:"起步",turn_left:"左转",turn_right:"右转",lane_change_left:"向左变道",lane_change_right:"向右变道",cut_in:"他车切入",vru_interaction:"行人或骑行者交互",other:"其他",car:"轿车",truck:"卡车",bus:"公交车",pedestrian:"行人",cyclist:"骑行者",motorcycle:"摩托车",traffic_light:"信号灯",glare:"眩光",work_zone:"施工区",occlusion:"遮挡",dense_traffic:"密集车流",poor_visibility:"能见度低",normal:"正常",present:"存在",absent:"不存在",proposed:"新标签建议",low:"低",medium:"中",high:"高",keep_lane:"保持车道",yield:"让行",turn:"转弯",abstain:"不判断"};
const say=v=>VALUES[v]||v;
const refName=e=>e.source==="frame"?`${e.camera} 画面 ${e.t_s} s`:e.source==="bev"?`激光俯视图 ${e.t_s} s`:`${e.source==="signal"?"车辆信号":"行驶轨迹"} ${e.t_s}–${e.end_s??"?"} s`;

const BLAME=/^(.+)\/evidence\/(\d+): (\w+) at t_s=\S+ was not fetched in this session(?: \((\w+)\))?$/;
const place=path=>path.split("/").map(k=>/^\d+$/.test(k)?+k+1:LABELS[k]||k).join(" ");
const cited=(annotation,path,i)=>path.split("/").reduce((n,k)=>n?.[k],annotation)?.evidence?.[i];
// The evaluator's messages name JSON paths; reviewers get the words of the form.
function explain(issue,annotation){
  const m=BLAME.exec(issue);
  if(m){
    const ref=cited(annotation,m[1],m[2]);
    return `${place(m[1])}：引用的${ref?`“${refName(ref)}”`:`第 ${+m[2]+1} 条证据`}${{missing_end:"没有写结束时刻",signal_column:"不含核对这个结论需要的信号"}[m[4]]||" agent 没有取过"}，无法核对。移除它，或换成其他证据`;
  }
  const [,path,rest]=/^([\w/]+)(?=[: ]) ?:? ?(.*)$/.exec(issue)||[];
  if(!path||!LABELS[path.split("/")[0]])return issue;
  const low=/^confidence (\S+) < (\S+)$/.exec(rest);
  return `${place(path)}：${low?`置信度 ${low[1]}，低于要求的 ${low[2]}`:rest==="empty_evidence"?"没有引用证据":rest}`;
}

function annotationForm(schema,host,{current,duration,seek}){
  let draft,dirty=false,bad=new Set();
  const deref=s=>s.$ref?s.$ref.slice(2).split("/").reduce((n,k)=>n[k],schema):s;
  const types=s=>[].concat(s.type||[]);
  const cites=s=>Boolean(s.items&&deref(s.items).properties?.source&&deref(s.items).properties?.t_s);
  function blank(raw,name){
    const s=deref(raw);
    if("const" in s)return s.const;
    if(s.properties)return types(s).includes("null")?null:Object.fromEntries((s.required||[]).map(k=>[k,blank(s.properties[k],k)]));
    if(types(s).includes("array"))return cites(s)?[]:Array.from({length:s.minItems||0},()=>blank(s.items));
    if(name==="confidence")return 1;
    return types(s).includes("string")&&!s.enum?"":undefined;
  }
  const at=path=>path.reduce((n,k)=>n?.[k],draft);
  function write(path,value,required){
    dirty=true;
    const parent=at(path.slice(0,-1)),key=path.at(-1);
    if(value===undefined&&!required)delete parent[key];else parent[key]=value;
  }
  const schemaAt=path=>path.reduce((s,k)=>{s=deref(s);return s.properties?.[k]||s.items},schema);
  const needed=path=>typeof path.at(-1)==="number"||(deref(schemaAt(path.slice(0,-1))).required||[]).includes(path.at(-1));
  function field(raw,path,required){
    const s=deref(raw),name=path.at(-1),value=at(path),id="f-"+path.join("-"),p=esc(JSON.stringify(path));
    const title=esc(LABELS[name]||name)+(required?"":'<small>（可选）</small>');
    const attrs=`id="${id}" data-path="${p}" data-required="${required?1:""}"`;
    if("const" in s)return "";
    if(s.properties){
      const body=()=>Object.entries(s.properties).map(([k,v])=>field(v,[...path,k],(s.required||[]).includes(k))).join("");
      if(types(s).includes("null"))return `<fieldset><legend>${title}</legend><label class="check"><input type="checkbox" data-toggle="${p}" ${value?"checked":""}> 需要填写</label>${value?body():""}</fieldset>`;
      return path.length?`<fieldset><legend>${title}</legend>${body()}</fieldset>`:body();
    }
    if(cites(s))return `<div class="field" data-block="${p}"><span class="name">${title}</span><div class="line">${(value||[]).map((e,i)=>`<span class="chip ${bad.has(refName(e))?"bad":""}"><button type="button" data-seek="${e.t_s}" data-cam="${esc(e.source==="bev"?"bev":e.camera||"")}">${esc(refName(e))}</button><button type="button" data-drop="${esc(JSON.stringify([...path,i]))}" aria-label="移除">×</button></span>`).join("")}
      <button type="button" class="small" data-cite="image" data-to="${p}">＋ 当前画面</button><button type="button" class="small" data-cite="signal" data-to="${p}">＋ 车辆信号</button><button type="button" class="small" data-cite="trajectory" data-to="${p}">＋ 行驶轨迹</button></div></div>`;
    if(types(s).includes("array")){
      const item=deref(s.items);
      if(item.enum)return `<div class="field"><span class="name">${title}</span><div class="line">${item.enum.map(v=>`<label class="check"><input type="checkbox" data-member="${esc(v)}" ${attrs} ${(value||[]).includes(v)?"checked":""}> ${esc(say(v))}</label>`).join("")}</div></div>`;
      if(!item.properties)return `<label class="field">${title}<small> 每行一条</small><textarea rows="2" data-lines="1" ${attrs}>${esc((value||[]).join("\n"))}</textarea></label>`;
      return `<div class="list"><div class="row"><h4>${title}</h4><button type="button" class="small" data-add="${p}">＋ 添加</button></div>${(value||[]).map((v,i)=>`<fieldset><legend>${esc(LABELS[name]||name)} ${i+1}</legend><button type="button" class="drop" data-drop="${esc(JSON.stringify([...path,i]))}">移除</button>${Object.entries(item.properties).map(([k,x])=>field(x,[...path,i,k],(item.required||[]).includes(k))).join("")}</fieldset>`).join("")||'<p class="muted">没有</p>'}</div>`;
    }
    if(s.enum||types(s).includes("boolean")){
      const options=s.enum?s.enum.map(v=>[v,say(v)]):[[true,"是"],[false,"否"],...(types(s).includes("null")?[[null,"无法判断"]]:[])];
      return `<label class="field">${title}<select data-json="1" ${attrs}><option value="" ${value===undefined?"selected":""}>请选择</option>${options.map(([v,t])=>`<option value="${esc(JSON.stringify(v))}" ${v===value?"selected":""}>${esc(t)}</option>`).join("")}</select></label>`;
    }
    if(types(s).includes("number")||types(s).includes("integer")){
      const time=name==="start_s"||name==="end_s";
      return `<label class="field ${time?"time":""}">${title}<input type="number" data-number="1" step="${name==="confidence"?.05:"any"}" min="${s.minimum??""}" max="${s.maximum??(time?duration:"")}" value="${value??""}" ${attrs}>${time?`<button type="button" class="small" data-now="${p}">取当前时刻</button>`:""}</label>`;
    }
    return s.maxLength>=200||s.maxLength===undefined?`<label class="field wide">${title}<textarea rows="2" maxlength="${s.maxLength||1000}" ${attrs}>${esc(value)}</textarea></label>`:`<label class="field">${title}<input maxlength="${s.maxLength}" value="${esc(value)}" ${attrs}></label>`;
  }
  const render=()=>{host.innerHTML=field(schema,[],true)};
  host.oninput=host.onchange=ev=>{
    const el=ev.target,d=el.dataset;
    if(d.toggle){
      const path=JSON.parse(d.toggle),s=schemaAt(path);
      write(path,el.checked?Object.fromEntries(s.required.map(k=>[k,blank(s.properties[k],k)])):null,true);
      return render();
    }
    if(!d.path)return;
    const path=JSON.parse(d.path);
    let value=el.value;
    if(d.member)value=[...host.querySelectorAll(`[data-member][data-path="${CSS.escape(d.path)}"]`)].filter(n=>n.checked).map(n=>n.dataset.member);
    else if(d.lines)value=value.split("\n").map(x=>x.trim()).filter(Boolean);
    else if(d.json)value=value===""?undefined:JSON.parse(value);
    else if(d.number)value=value===""?undefined:+value;
    if(!d.required&&(value===""||value?.length===0))value=undefined;
    write(path,value,Boolean(d.required));
    el.closest(".missing")?.classList.remove("missing");
  };
  host.onclick=ev=>{
    const d=ev.target.closest("button")?.dataset;
    if(!d)return;
    if(d.seek!==undefined)return seek(+d.seek,d.cam);
    if(d.add){
      const path=JSON.parse(d.add);
      if(!at(path))write(path,[],true);
      at(path).push(blank(schemaAt(path).items));
    }else if(d.drop){
      const path=JSON.parse(d.drop),list=path.slice(0,-1);
      at(list).splice(path.at(-1),1);
      if(!at(list).length&&!needed(list))write(list,undefined,false);
    }else if(d.now)write(JSON.parse(d.now),current().at,true);
    else if(d.cite){
      const path=JSON.parse(d.to),now=current();
      const ref=d.cite==="image"?now.image:{source:d.cite,t_s:0,end_s:duration};
      if(!ref)return toast("先在左侧选一张画面");
      if(!at(path))write(path,[],true);
      if(!at(path).some(e=>refName(e)===refName(ref)))at(path).push(ref);
    }else return;
    dirty=true;
    render();
  };
  function missing(raw,path,required,out){
    const s=deref(raw),value=at(path);
    if(s.properties&&value)for(const [k,v] of Object.entries(s.properties))missing(v,[...path,k],(s.required||[]).includes(k),out);
    else if(types(s).includes("array")){
      if(value&&deref(s.items).properties&&!cites(s))value.forEach((_,i)=>missing(s.items,[...path,i],true,out));
      if((required||value)&&(value||[]).length<(s.minItems||0))out.push(path);
    }else if(required&&value===undefined)out.push(path);
    return out;
  }
  return {
    // issues: the evaluator's messages about this value; citations they reject are marked.
    load(value,issues=[]){
      bad=new Set(issues.map(i=>BLAME.exec(i)).filter(Boolean).map(m=>cited(value,m[1],m[2])).filter(Boolean).map(refName));
      draft=structuredClone(value)??blank(schema);dirty=false;render();
    },
    get dirty(){return dirty},
    get value(){return draft},
    replace(value){draft=value;dirty=true;render()},
    // Marks what is still empty and returns its names.
    check(){
      const holes=missing(schema,[],true,[]);
      for(const path of holes)(host.querySelector(`[data-block="${CSS.escape(JSON.stringify(path))}"]`)||host.querySelector("#"+CSS.escape("f-"+path.join("-")))?.closest(".field"))?.classList.add("missing");
      return holes.map(path=>path.map(k=>typeof k==="number"?k+1:LABELS[k]||k).join(" · "));
    },
  };
}
