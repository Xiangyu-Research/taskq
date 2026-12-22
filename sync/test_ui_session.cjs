// Runs the real console source with a deterministic DOM/fetch fixture; no
// browser executable nor network is needed for request/session invariants.
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const source = fs.readFileSync(path.join(__dirname, "ui/app.js"), "utf8");
const suffix = /\n  go\(\);\n\}\)\(\);\s*$/;
assert.match(source, suffix);

class Element {
  constructor(tag = "div") {
    this.nodeType = 1;
    this.tagName = tag;
    this.dataset = {};
    this.attrs = {};
    this.children = [];
    this.style = {};
    this.handlers = {};
    this.isConnected = true;
  }
  append(...children) { this.children.push(...children); }
  appendChild(child) { this.append(child); return child; }
  prepend(...children) { this.children.unshift(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute(k, v) { this.attrs[k] = v; }
  addEventListener(name,fn) { this.handlers[name] = fn; }
  click() { return this.handlers.click?.(); }
  contains(x) { return x === this || this.children.some(c => c?.contains?.(x)); }
  get lastChild() { return this.children[this.children.length - 1]; }
  getAttribute(k) { return this.attrs[k] ?? null; }
  querySelector() { return null; }
  querySelectorAll() { return []; }
  get textContent() { return this.children.map(c => typeof c === "string" ? c : c.textContent).join(""); }
  set textContent(s) { this.children = [s]; }
}

function init(handler, clipboard = {writeText:async () => {}}) {
  const els = new Map(), pending = new Map();
  let clock = 0, nextTimer = 0;
  const history = {last:null, replaceState(_state,_title,to) { this.last = to; }};
  const document = {
    title:"fixture private task",
    documentElement:new Element(),
    getElementById(id) { if (!els.has(id)) els.set(id,new Element(id)); return els.get(id); },
    createElement(tag) { return new Element(tag); },
    createElementNS(_ns,tag) { return new Element(tag); },
    querySelector(sel) { return this.getElementById(sel); },
    addEventListener() {},
  };
  const window = {addEventListener() {}};
  const ctx = vm.createContext({
    AbortController, URL, URLSearchParams, document, window, history,navigator:{clipboard},
    location:{pathname:"/ui/",search:"",hash:"#task?key=private-fixture"},
    fetch:handler,performance:{now:() => clock},
    setTimeout(fn,ms) { const id = ++nextTimer; pending.set(id,[clock+ms,fn]); return id; },
    clearTimeout(id) { pending.delete(id); },
  });
  vm.runInContext(source.replace(suffix, "\n  globalThis.fixture = {S, get, reload, when, progressValue, taskProgress, taskRemaining, compareOrder, cleanTaskWords, machineTable, Tasks, learn, transfer, ongoing, historyResult, copyButton, clearCopyFeedback};\n})();"), ctx);
  return { ...ctx.fixture, document, history, el:id => document.getElementById(id), advance(ms) {
    clock += ms;
    for (const [id,[when,fn]] of [...pending]) if (when <= clock) { pending.delete(id); fn(); }
  }};
}
const response = (status, body = null, headers = {}) => ({
  status, ok:status >= 200 && status < 300, type:"basic",
  headers:{get(k) { return headers[k] || (k === "Age" && status === 200 ? "0" : null) || (k === "Content-Type" && body ? "application/json" : null); }},
  json:async () => body,
});
function seed(f) {
  const old = {task:{key:"private-fixture"},age:2,etag:"fixture",now:1,version:10};
  const root = new Element();
  root.append("private-fixture payload");
  f.S.view = {root,name:"task",stale:false,need:() => ["task",{key:"private-fixture"}]};
  f.S.docs["task?key=private-fixture"] = old;
  f.el("view").append(root);
  return old;
}
(async () => {
  let waitingSignal;
  const f = init((url,o) => {
    if (url.endsWith("transfers")) {
      waitingSignal = o.signal;
      return new Promise(resolve => { o.signal.addEventListener("abort", () => resolve(response(200,{version:10,now:1}))); });
    }
    return Promise.resolve(response(401));
  });
  seed(f);
  const inFlight = f.get("transfers").catch(e => e.kind);
  await assert.rejects(f.get("task", {key:"private-fixture"}), e => e.kind === "signed_out");
  assert.equal(await inFlight, "signed_out");
  assert.ok(waitingSignal.aborted);
  assert.equal(f.S.view, null);
  assert.deepEqual(Object.keys(f.S.docs), []);
  assert.doesNotMatch(f.el("view").textContent, /private/);
  assert.equal(f.document.title, "登录已失效");
  assert.equal(f.history.last, "/ui/");
  assert.equal(f.S.noRetry, true);
  await assert.rejects(f.get("summary"), e => e.kind === "signed_out");

  const lost = init(async () => response(404));
  seed(lost);
  await assert.rejects(lost.get("task"), e => e.kind === "signed_out");
  assert.doesNotMatch(lost.el("view").textContent, /private/);
  const normal = init(async () => response(404,{error:{kind:"not_found",text:"No such task"}}));
  const retained = seed(normal);
  await assert.rejects(normal.get("task"), e => e.kind === "not_found");
  assert.equal(normal.S.signedOut,false);
  assert.equal(normal.S.docs["task?key=private-fixture"],retained);

  const notModified = init(async () => response(304,null,{ETag:"fixture",Age:"75"}));
  const previous = seed(notModified);
  const fresh = await notModified.get("task",{key:"private-fixture"});
  assert.notEqual(fresh,previous);
  assert.equal(previous.age,2);
  assert.equal(fresh.age,75);
  await notModified.reload();
  assert.equal(notModified.S.docs["task?key=private-fixture"].age,75);
  assert.equal(previous.age,2);

  for (const headers of [{ETag:"other",Age:"2"},{Age:"2"},{ETag:"fixture"}]) {
    const bad = init(async () => response(304,null,headers));
    const kept = seed(bad);
    await assert.rejects(bad.get("task",{key:"private-fixture"}),e => e.kind === "document");
    assert.equal(bad.S.docs["task?key=private-fixture"],kept);
  }
  const late = init(async () => response(304,null,{ETag:"fixture",Age:"9","X-Taskq-Stale":"1"}));
  seed(late);
  assert.equal((await late.get("task",{key:"private-fixture"})).stale,true);

  let timedSignal;
  const timed = init((_url,o) => {
    timedSignal = o.signal;
    // Simulate a stalled body/fetch that even ignores the abort.
    return new Promise(() => {});
  });
  const shown = seed(timed);
  const reading = timed.reload();
  assert.equal(timed.el("view").attrs["aria-busy"],"true");
  timed.advance(20001);
  await reading;
  assert.ok(timedSignal.aborted);
  assert.equal(timed.S.pending,null);
  assert.equal(timed.el("view").attrs["aria-busy"],"false");
  assert.equal(timed.S.error.kind,"timeout");
  assert.equal(timed.S.docs["task?key=private-fixture"],shown);
  assert.match(timed.el("banner-text").textContent,/当前显示的是/);

  const body = init(async () => {
    const headers = response(200, {version:10, now:1});
    headers.json = () => new Promise(() => {});
    return headers;
  });
  const bodyRequest = body.get("transfers");
  const rejected = assert.rejects(bodyRequest, e => e.kind === "timeout");
  await Promise.resolve();
  body.advance(20001);
  await rejected;

  const mixed = [{word:"running",frac:0.45},{word:"done",frac:null},{word:"pending"},{word:"running",frac:0}];
  const sorted = dir => [...mixed].sort((a,b) => f.compareOrder(f.progressValue(a),f.progressValue(b),dir)).map(f.progressValue);
  assert.deepEqual(sorted("desc"), [1, .45, 0, null]);
  assert.deepEqual(sorted(""), [0, .45, 1, null]);
  const words = new Set(["retired-state","ready","pending"]);
  assert.equal(f.cleanTaskWords(words, ["ready","pending","done"]), true);
  assert.deepEqual([...words], ["ready","pending"]);
  assert.equal(f.cleanTaskWords(words, ["ready","pending","done"]), false);

  const liveTask = {word:"running",since:100,eta:null,frac:null};
  const left = (values,at=200) => {
    const cell = f.taskRemaining({...liveTask,...values},at);
    return cell.textContent ?? cell;
  };
  const why = cell => [cell.textContent ?? cell, cell.title ?? cell.getAttribute?.("title")];
  assert.deepEqual(why(f.taskProgress(liveTask)),["—","未上报"]);
  assert.deepEqual(why(f.taskRemaining(liveTask,200)),["—","暂无估算"]);
  assert.deepEqual(why(f.taskRemaining({...liveTask,epochs:6},200)),["—","总量未知"]);
  assert.deepEqual(why(f.taskRemaining({...liveTask,frac:0},200)),["—","等待测速"]);
  assert.deepEqual(why(f.taskRemaining({...liveTask,frac:1},200)),["—","阶段完成"]);
  for (const [source,text] of [["progress","当前阶段进度"],["history","同类任务历史耗时"],["declared","任务申报时长"]]) {
    const cell = f.taskRemaining({...liveTask,eta:320,eta_source:source},200);
    assert.equal(cell.textContent,"2 分钟");
    assert.match(cell.getAttribute("title"),new RegExp("按" + text + "估算"));
  }
  assert.equal(left({eta:320},321),"—");
  assert.equal(f.taskRemaining({...liveTask,word:"done",finished:80},200,{ended:true}).textContent,"2 分钟前");
  assert.equal(left({word:"done",finished:80}),"—");
  assert.equal(left({word:"pending"}),"—");
  const remaining = seconds => f.taskRemaining({...liveTask,eta:200+seconds},200).textContent;
  assert.equal(remaining(49*3600+15*60),"2 天 1 小时");
  assert.equal(remaining(3599),"1 小时");
  assert.equal(remaining(59*60),"59 分钟");
  assert.equal(remaining(30),"不到 1 分钟");
  const partial = {name:"one",label:"one",running:[liveTask],count:{running:1},held:[],
    slots:2,open_slots:1,free_slots:0,drains:[{target:"one/gpu0"}],gpu:{util:99,used:6144,total:32768,devices:["1"]}};
  const table = changes => f.machineTable({queue_ok:true,machines:[{...partial,...changes}]}).textContent;
  assert.match(table({}),/部分停用.*开放 1 \/ 2 · 空闲 0GPU 利用率99%显存6 \/ 32 GiB/);
  assert.match(table({gpu:{devices:[]}}),/GPU 利用率—/);
  assert.match(table({open_slots:0,free_slots:null,gpu:null}),/停止接单.*开放 0 \/ 2/);
  for (const state of [{paused:"maintenance"},{stale:true}]) assert.doesNotMatch(table(state),/99%|GiB|空闲/);

  const panels = f.machineTable({now:1,queue_ok:false,machines:[
    {name:"one",label:"fixture",running:[],slots:3,count:{},held:[]},
    {name:"two",label:"slurm",running:[],scheduler:"slurm",jobs:{running:3,queued:8},count:{},held:[]},
  ]});
  assert.match(panels.textContent,/fixture状态状态未知运行中—已就绪—容量—/);
  assert.match(panels.textContent,/运行 3 · 排队 8/);
  f.learn({words:["ready","pending","dependencies","stopped","done"].map(w=>[w,w])});
  const queue = {now:1,queue_ok:true,tasks:[
    ...Array.from({length:820},(_,i)=>({word:"stopped",key:"held-"+i,rank:i+27})),
    {word:"pending",key:"wait-later",rank:12},{word:"pending",key:"wait-first",rank:3},
    {word:"dependencies",key:"downstream",rank:1},
  ]};
  const all = f.Tasks(new URLSearchParams());
  all.paint(queue);
  assert.match(all.root.textContent,/wait-first.*wait-later.*held-0/);
  assert.doesNotMatch(all.root.textContent,/排队第/);
  const pendingOnly = f.Tasks(new URLSearchParams("word=pending&sort=rank"));
  pendingOnly.paint(queue);
  assert.match(pendingOnly.root.textContent,/wait-first.*wait-later/);
  assert.doesNotMatch(pendingOnly.root.textContent,/held-0|downstream/);
  const dependenciesOnly = f.Tasks(new URLSearchParams("word=dependencies&sort=rank"));
  dependenciesOnly.paint(queue);
  assert.match(dependenciesOnly.root.textContent,/等待依赖.*downstream/);
  assert.doesNotMatch(dependenciesOnly.root.textContent,/wait-first|held-0/);
  for (const [params,tasks,expected] of [
    ["", [], /无法确认任务/],
    ["", [{word:"ready",key:"only-observed"}], /only-observed/],
  ]) {
    const view = f.Tasks(new URLSearchParams(params));
    view.paint({now:1, queue_ok:false, tasks});
    assert.match(view.root.textContent, expected);
    assert.doesNotMatch(view.root.textContent,/队列为空|没有匹配的任务|匹配 0/);
  }
  const noRows = f.Tasks(new URLSearchParams("word=retired-state&sort=frac&dir=bogus"));
  noRows.paint({now:1,queue_ok:true,tasks:[]});
  assert.match(noRows.root.textContent,/队列为空/);
  assert.doesNotMatch(f.history.last,/bogus|retired-state/);
  const validZero = f.Tasks(new URLSearchParams("word=retired-state,pending&dir=bogus&sort=frac"));
  validZero.paint({now:1,queue_ok:true,tasks:[{word:"ready",key:"known"}]});
  assert.match(f.history.last,/word=pending/);
  assert.doesNotMatch(f.history.last,/bogus|retired-state/);
  let oldReply, hits = 0;
  const moving = init(async () => ++hits === 1 ? new Promise(resolve => { oldReply = resolve; }) :
    response(304,null,{ETag:"fixture",Age:"75"}));
  const obsolete = seed(moving);
  const oldRead = moving.reload();
  moving.S.view = {...moving.S.view,root:new Element()};
  await moving.reload();
  assert.equal(moving.S.docs["task?key=private-fixture"].age,75);
  oldReply(response(304,null,{ETag:"fixture",Age:"5"}));
  await oldRead;
  assert.equal(obsolete.age,2);
  assert.equal(moving.S.docs["task?key=private-fixture"].age,75);

  const midnight = new Date(2026,10,8,23,59).getTime()/1000;
  assert.match(f.when(midnight,midnight+120),/11-08 23:59/);

  const siteLabels = {hub:"H", labels:{one:"First"},now:10,transfers:[]};
  const stageJob = {id:8, record:"generation-a", step:"relay_stage",name:"deliver-fixture",state:"done",started:5,to:"one"};
  assert.equal(f.historyResult(stageJob),"已完成");
  assert.match(f.historyResult({...stageJob,step:"relay_fetch"}),/已完成/);
  const blocked = {...stageJob,channel:"one",waiting:"staging",total:null,sent:0};
  const holder = {...stageJob,id:7,channel:"one",waiting:null,total:100};
  assert.doesNotMatch(f.transfer(blocked,{...siteLabels,transfers:[blocked,holder]},"row").textContent,/#7/);
  const active = {...holder,phase:"copying",last:10,clocked:true,moved:20,speed:2,sent:20,active_seconds:4,average:5};
  const seen = e => typeof e === "string" ? e : e.children.map(seen).join("") + (e.attrs?.title ? "{" + e.attrs.title + "}" : "");
  const mini = (x,d=siteLabels) => seen(f.transfer(x,d,"row"));
  const card = (x,d=siteLabels) => seen(f.transfer(x,d,false));
  assert.match(mini(active),/传输中.*20%\{20 B \/ 100 B\}速度2 B\/s.*预计剩余不到 1 分钟/);
  for (const d of [{...siteLabels,stale:true},{...siteLabels,now:19}]) {
    assert.match(mini(active,d),/速度0 B\/s.*预计剩余—/);
  }
  assert.match(mini({...active,phase:"finished"}),/已校验.*100%\{100 B \/ 100 B\}/);
  const recheck = {...active,phase:"checking",moved:100,confirmed:100,sent:100,average:25,
    checked:800,check_total:1000,check_speed:20};
  assert.match(mini(recheck),/复核中.*80%\{800 \/ 1,000 项\}.*速度20 项\/s用时不到 1 分钟预计剩余不到 1 分钟/);
  assert.match(f.transfer(recheck,siteLabels,false,true).body[2].textContent,/平均 25 B\/s/);
  assert.match(mini({...recheck,check_speed:0}),/速度—用时不到 1 分钟预计剩余—/);
  assert.match(mini({...recheck,ended:100}),/速度平均 25 B\/s用时不到 1 分钟预计剩余—/);
  const discovery = {...active,total:null,phase:"scanning",scanned:12345};
  assert.match(mini(discovery),/扫描中.*—\{等待源端扫描\}/);
  const lateSample = {...siteLabels,now:1000};
  assert.match(mini(active,lateSample),/进度已停止更新/);
  assert.match(mini({...active,waiting:"allocation"},lateSample),/排队中/);
  const final = {...active,phase:"finalizing",verified:42,verify_total:58,moved:100};
  assert.match(mini(final,lateSample),/最终校验中.*72%\{42 \/ 58 项\}/);
  assert.doesNotMatch(mini(final,lateSample),/停止更新/);
  const result = {...final,step:"relay_fetch",scanned:60,checked:0,check_total:58};
  for (const phase of ["checking","finalizing"]) {
    assert.match(mini({...result,phase}),/写入中.*100%\{已扫描 60 项\}/);
    assert.doesNotMatch(mini({...result,phase}),/0 \/ 58|复核中|最终校验中/);
  }
  assert.doesNotMatch(mini(discovery),/%|预计完成时间/);
  assert.match(mini({...discovery,phase:"copying"}),/传输中.*20 B/);
  const checking = {...discovery,step:"backup",source:"box",destination:"one",phase:"checking",checked:222,check_total:345,reused:12000,confirmed:17};
  assert.match(mini(checking),/核对中路线box → First任务备份核对64%\{222 \/ 345 项\}/);
  const report = card(checking);
  assert.match(report,/核对64%0 项\/s\{222 \/ 345 项\}传输—0 B\/s\{已传 20 B\}/);
  assert.doesNotMatch(report,/源端|目标端|已扫描/);
  assert.match(report,/^box → First备份{备份}传输用时 不到 1 分钟 \/ 剩余 —/);
  assert.doesNotMatch(report,/核对中|预计完成时间|总量待定/);
  assert.deepEqual(f.ongoing({transfers:[checking,{...checking,id:3,phase:"failed"}]}),[checking]);
  const paused = card({...checking,phase:"copying",waiting:"foreground"});
  assert.match(paused,/222 \/ 345 项/);
  assert.doesNotMatch(paused,/暂停|传输中|测速中|预计完成时间/);
  assert.match(paused,/剩余 —.*0 项\/s.*0 B\/s/);
  assert.match(card({...checking,state:"done",ended:665}),/传输用时 不到 1 分钟 \/ 剩余 —.*平均 5 B\/s/);
  assert.match(card({...checking,state:"failed",rc:3,ended:65}),/失败（退出码 3）传输用时 不到 1 分钟 \/ 剩余 —/);
  assert.match(mini({...blocked,waiting:"allocation"},lateSample),/排队中.*用时—/);
  assert.match(mini({...holder,state:"done",ended:665}),/速度—用时—/);
  assert.match(card({...holder,sent:null}),/核对—.*0%.*\{0 B \/ 100 B\}/);
  const delayedCopies = [];
  const c = init(async () => response(200), {writeText:v => new Promise((yes,no) => delayedCopies.push({yes,no,v}))});
  const one = c.copyButton("first","复制日志","active-record");
  const firstCopy = one.click();
  one.click();
  assert.equal(delayedCopies.length,1,"the same pending target is coalesced");
  const repainted = c.copyButton("new tail","复制日志","active-record");
  assert.equal(repainted.textContent,"正在复制…");
  delayedCopies[0].yes();
  await firstCopy;
  assert.equal(repainted.textContent,"已复制");
  c.advance(1000);
  const later = repainted.click();
  delayedCopies[1].no();
  await later;
  c.advance(600);
  assert.equal(repainted.textContent,"复制失败","the previous reset cannot shorten the next feedback");
  c.advance(900);
  assert.equal(repainted.textContent,"复制日志");
  c.clearCopyFeedback();
  assert.equal(c.copyButton("none","复制日志","new-record").textContent,"复制日志");

  let malformedCalls = 0;
  const failure = init(async () => { malformedCalls++; return response(400,{error:{kind:"bad_request",text:"fixture bad link"}}); });
  seed(failure);
  await failure.reload();
  failure.advance(24000);
  assert.equal(malformedCalls,1);
  assert.match(failure.el("banner-act").textContent,/打开任务列表/);
  const invalidJson = init(async () => response(200,null,{"Content-Type":"text/plain"}));
  await seed(invalidJson);
  await invalidJson.reload();
  assert.match(invalidJson.el("banner-text").textContent,/无法读取调度中心的响应/);
  assert.doesNotMatch(invalidJson.el("banner-text").textContent,/200 OK/);

  let completeRead, coalesced = 0;
  const common = init(async () => {
    coalesced++;
    return new Promise(resolve => { completeRead = resolve; });
  });
  seed(common);
  const pendingRead = common.reload();
  await common.reload();
  await common.reload();
  assert.equal(coalesced,1);
  completeRead(response(304,null,{ETag:"fixture",Age:"10"}));
  await pendingRead;
  assert.equal(common.S.pending,null);

  const draw = init(async () => response(200,{task:{key:"but-unrenderable"},version:10,now:9},{ETag:"must-not-be-used"}));
  const good = seed(draw);
  draw.S.view.paint = doc => {
    draw.S.view.root.replaceChildren(doc.task.key);
    if (doc.task.key !== good.task.key) throw Error("fixture paint fails");
  };
  await draw.reload();
  assert.equal(draw.S.docs["task?key=private-fixture"],good);
  assert.equal(draw.S.view.root.textContent,good.task.key);
  assert.match(draw.el("banner-text").textContent,/无法显示调度中心的响应.*当前显示的是/);
  console.log("PASS: deterministic console session, rendering, retry, copy, sorting and transfer browser state");
})().catch(e => { console.error(e); process.exitCode = 1; });
