// Runs the real console source with a deterministic DOM/fetch fixture; no
// browser executable nor network is needed for request/session invariants.
"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { execFileSync } = require("node:child_process");
const states = JSON.parse(execFileSync("python3",["-B","-c","import json, sys; sys.path[:0] = [sys.argv[1] + '/queue', sys.argv[1] + '/monitor']; import hubapi; print(json.dumps(hubapi.states()))",
  path.join(__dirname,"..")],{encoding:"utf8"}));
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
  showModal() { this.open = true; }
  close() { if (!this.open) return; this.open = false; this.handlers.close?.(); }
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
    body:new Element("body"),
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
  vm.runInContext(source.replace(suffix, "\n  globalThis.fixture = {S, get, reload, when, progressValue, taskProgress, taskRemaining, compareOrder, cleanTaskWords, machineTable, Tasks, learn, transferRow, transferDetail, Transfers, openTransfer, popup, taskText1, historyResult, copyButton, clearCopyFeedback, placementReason, guidance, pendingReason, workerClaims};\n})();"), ctx);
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

  f.learn({states});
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
  for (const [source,text] of [["progress","当前阶段进度"],["history","同类任务历史耗时"]]) {
    const cell = f.taskRemaining({...liveTask,eta:320,eta_source:source},200);
    assert.equal(cell.textContent,"2 分钟");
    assert.match(cell.getAttribute("title"),new RegExp("按" + text + "估算"));
  }
  assert.equal(left({eta:320},321),"—");
  assert.equal(left({word:"done",finished:80}),"—");
  assert.equal(left({word:"pending"}),"—");
  const remaining = seconds => f.taskRemaining({...liveTask,eta:200+seconds},200).textContent;
  assert.equal(remaining(49*3600+15*60),"2 天 1 小时");
  assert.equal(remaining(3599),"1 小时");
  assert.equal(remaining(59*60),"59 分钟");
  assert.equal(remaining(30),"不到 1 分钟");
  const partial = {name:"one",label:"one",running:[liveTask],count:{running:1},held:[],state:"partial",
    running_count:1,ready_count:0,capacity:{open:1,slots:2,free:0},
    slots:2,open_slots:1,free_slots:0,drains:[{target:"one/gpu0"}],gpu:{util:99,used:6144,total:32768,devices:["1"]}};
  const table = changes => f.machineTable({queue_ok:true,machines:[{...partial,...changes}]}).textContent;
  assert.match(table({}),/部分停用.*开放 1 \/ 2 · 空闲 0GPU 利用率99%显存6 \/ 32 GiB/);
  assert.match(table({gpu:{devices:[]}}),/GPU 利用率—/);
  assert.match(table({open_slots:0,free_slots:null,gpu:null,state:"drained",capacity:{open:0,slots:2,free:null}}),/停止接单.*开放 0 \/ 2/);
  const badgeOf = changes => f.machineTable({queue_ok:true,machines:[{...partial,...changes}]}).children[1].children[1]
    .children[1].textContent;
  for (const [state,text] of [["ok","正常"],["partial","部分停用"],["drained","停止接单"],["refusing","停止接单"],["unobserved","待确认"],
    ["stale","数据已过期"],["unknown","状态未知"],[undefined,"状态未知"]]) assert.equal(badgeOf({state,refusing:{code:"claims_refused"}}),text,state);
  assert.equal(badgeOf({state:"paused",paused:"fixture",pause:"paused"}),"已暂停");
  assert.equal(badgeOf({state:"ok",open_slots:0,drains:[{target:"one"}],count:{unobserved:1}}),"正常");
  const claims = f.workerClaims([{job:"7",state:"RUNNING",tasks:[],gate:"fixture gate",held_since:5,claiming:true,claiming_why:null,refused:null},
    {job:"8",state:"RUNNING",tasks:["x"],gate:null,claiming:false,claiming_why:"fixture why",refused:null}],10).textContent;
  assert.match(claims,/7.*未知.*8.*暂不领取/);
  assert.doesNotMatch(claims,/7[^8]*暂不领取/);
  const idle = f.workerClaims([{job:"1",state:"RUNNING",idle_state:"cleaning",cleaning:["a"],idle_since:5,tasks:["x"]},
    {job:"2",state:"RUNNING",idle_state:"idle",cleaning:[],idle_since:5,tasks:["x"]},
    {job:"3",state:"RUNNING",idle_state:"busy",cleaning:[],idle_since:null,tasks:[]},
    {job:"4",state:"RUNNING",idle_state:"unknown",cleaning:[],idle_since:null,tasks:["x"]}],10);
  assert.match(idle.textContent,/1清理中 · a未知2不到 1 分钟前未知3—未知4—未知/);
  const titled = e => typeof e === "string" ? [] : [...((e.title ?? e.attrs?.title) ? [e.title ?? e.attrs.title] : []), ...e.children.flatMap(titled)];
  assert.deepEqual(titled(idle).filter(t => !/^1970/.test(t)),["未知"],"only the worker the hub calls unknown is shown as unknown");
  for (const state of [{paused:"maintenance",state:"paused"},{stale:true,state:"stale"}])
    assert.doesNotMatch(table({...state,gpu:null,capacity:null,running_count:null,ready_count:null}),/99%|GiB|空闲|运行中1/);
  assert.match(table({stale:true,paused:"x",queue_ok:false,open_slots:null,refusing:{code:"claims_refused"}}),
    /运行中1已就绪0容量开放 1 \/ 2 · 空闲 0GPU 利用率99%/);
  assert.match(table({running_count:null,ready_count:null,capacity:{open:2,slots:2,free:1}}),/运行中—已就绪—容量空闲 1 \/ 2/);
  assert.match(table({capacity:{open:2,slots:2,free:null}}),/容量—/);
  assert.match(table({running_count:2,running_partial:true}),/运行中≥2已就绪/);
  assert.match(table({running_count:2,running_partial:false}),/运行中2已就绪/);
  assert.equal(badgeOf({state:"unknown",paused:"cannot confirm Hub switches",pause:"unknown"}),"状态未知");

  const panels = f.machineTable({now:1,queue_ok:false,machines:[
    {name:"one",label:"fixture",running:[],slots:3,count:{},held:[]},
    {name:"two",label:"slurm",running:[],scheduler:"slurm",jobs:{running:3,queued:8},capacity:{running:3,queued:8},count:{},held:[]},
  ]});
  assert.match(panels.textContent,/fixture状态状态未知运行中—已就绪—容量—/);
  assert.match(panels.textContent,/运行 3 · 排队 8/);
  f.learn({words:["ready","pending","dependencies","stopped","done"].map(w=>[w,w])});
  const queue = {now:1,queue_ok:true,tasks:[
    ...Array.from({length:820},(_,i)=>({word:"stopped",key:"held-"+i,rank:i+27})),
    {word:"pending",key:"wait-later",rank:12,last_site:"old-machine"},
    {word:"pending",key:"wait-first",rank:3,target:"destination",last_site:"old-machine"},
    {word:"dependencies",key:"downstream",rank:1,target:"destination"},
  ]};
  const all = f.Tasks(new URLSearchParams());
  all.paint(queue);
  assert.match(all.root.textContent,/wait-first.*wait-later.*held-0/);
  assert.doesNotMatch(all.root.textContent,/排队第/);
  const pendingOnly = f.Tasks(new URLSearchParams("word=pending&sort=rank"));
  pendingOnly.paint(queue);
  assert.match(pendingOnly.root.textContent,/等待中 · 待分配.*wait-first.*机器destination.*wait-later.*机器—/);
  assert.doesNotMatch(pendingOnly.root.textContent,/移动中|old-machine/);
  assert.doesNotMatch(pendingOnly.root.textContent,/held-0|downstream/);
  const dependenciesOnly = f.Tasks(new URLSearchParams("word=dependencies&sort=rank"));
  dependenciesOnly.paint(queue);
  assert.match(dependenciesOnly.root.textContent,/等待中 · 等待依赖.*downstream.*机器destination/);
  assert.doesNotMatch(dependenciesOnly.root.textContent,/wait-first|held-0/);
  const custom = f.Tasks(new URLSearchParams("word=stopped"));
  custom.paint(queue);
  assert.match(custom.root.textContent,/held-0/,"a valid filter outside the presets is kept");
  assert.doesNotMatch(custom.root.textContent,/wait-first/);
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

  const cases = JSON.parse(execFileSync("python3",[path.join(__dirname,"..","queue","testdata","transfer_cases.py")],{encoding:"utf8"}));
  const NOW = cases.now, doc = {labels:{one:"First",store:"Store"},now:NOW,stale:false,transfers:[]};
  const job = {id:7,record:"r7",step:"relay_stage",name:"stage:one",state:"running",started:NOW-600,source:"store",destination:"one",channel:"one",to:"one"};
  const inner = c => c.children.slice(1).map(x => typeof x === "string" ? x : x.textContent).join("");
  const cells = (progress, extra = {}, d = doc, opts) => f.transferRow({...job,progress,...extra},d,opts).children.slice(1).map(inner);
  const meters = e => typeof e === "string" ? 0 : (e.className === "meter" ? 1 : 0) + e.children.reduce((n,c) => n + meters(c),0);
  const row = (progress, extra, d, opts) => f.transferRow({...job,progress,...extra},d || doc,opts);
  const live = name => cells(cases[name]);
  assert.deepEqual(live("copying").slice(1),["核对 40 / 40 项","50 B / 200 B · 25%","1 B/s","2 分钟"]);
  assert.equal(inner(row(cases.copying).children[0]),f.when(NOW-600,NOW),"the first column is the start");
  assert.equal(meters(row(cases.copying)),1);
  assert.match(live("copying")[0],/Store → First/);
  assert.deepEqual(live("growing").slice(1,4),["已核对 30 项","已传 4 KiB","2 KiB/s"]);
  assert.equal(meters(row(cases.growing)),0,"no bar while the inventory still grows");
  assert.deepEqual(live("listed").slice(1,4),["核对 30 / 50 项 · 60%","等待上报","—"]);
  assert.deepEqual(live("final").slice(1,4),["最终校验 42 / 58 项 · 72%","100 B / 100 B","—"]);
  assert.equal(meters(row(cases.final)),1,"the ended copy gives up its bar");
  assert.deepEqual(live("idle").slice(2,4),["500 B / 2 KiB · 25%","0 B/s"]);
  assert.equal(live("late")[3],"— 上次更新 90 秒前");
  assert.match(live("retry")[0],/第 1 次重试/);
  for (const name of ["retry","waiting","queued","late","growing","idle"]) assert.equal(live(name).at(-1),"—",name);
  assert.equal(live("handoff").at(-1),"不到 1 分钟");
  assert.equal(live("retry")[2],"8 B / 10 B · 80%");
  assert.equal(live("handoff")[2],"500 B / 3.9 KiB · 12%","the newer stream is the reading");
  assert.match(live("waiting")[0],/排队中，等待 Slurm 分配传输节点/);
  assert.deepEqual(live("waiting").slice(1,4),["待开始","待开始","—"]);
  assert.match(live("queued")[0],/正在等待传输通道 · First/);
  assert.equal(live("skipped")[2],"无需传输");
  assert.equal(live("linked")[2],"仅更新链接");
  assert.deepEqual(live("prefetched").slice(2,4),["512 KiB / 1 MiB · 50%","10 B/s"],"a pull after a full precheck reads its own stream");
  assert.equal(live("all_hits")[2],"无需传输");
  assert.equal(live("clocks")[1],"复核 10 / 10 项","machine clocks do not order the operations");
  assert.deepEqual([live("mirrored")[2],meters(row(cases.mirrored))],["300 B / 300 B",0],"a closed mirror has no bar");
  assert.deepEqual([live("verifying")[2],meters(row(cases.verifying))],["300 B / 300 B",0],"a full stream awaiting its receipt has no bar");
  assert.deepEqual(live("parallel").slice(1,3),["核对 5 / 10 项 · 50%","已传 4.1 KiB"],"an unsized copy leaves the bar to the fixed check");
  assert.equal(meters(row(cases.parallel)),1);
  assert.equal(live("backup_dirs")[2],"已传 0 B","the current directory's own reading, not a skip");
  assert.equal(cells({...cases.skipped,exempt:null})[2] === "无需传输",false,"the hub's exempt alone says no body was needed");
  assert.match(cells({...cases.copying,exempt:"links"})[2],/^仅更新链接/);
  assert.deepEqual(cells({...cases.waiting,state:"reported"}).slice(1,3).includes("待开始"),false,"the hub's state alone says it waits");
  assert.match(cells({...cases.copying,state:"waiting"})[0],/等待中/);
  assert.deepEqual(live("reported").slice(1,4),["等待上报","等待上报","—"]);
  assert.deepEqual(live("legacy").slice(1,4),["等待上报","等待上报","—"],"an old sample has no progress reading");
  assert.deepEqual(cells(null).slice(1,3),["等待上报","等待上报"],"an active job without a sample is not yet reported");
  assert.deepEqual(cells(cases.copying,{},{...doc,now:NOW+9}).slice(3),["—","—"],"a sample older than 8 s gives no speed or estimate");
  assert.deepEqual(cells(cases.copying,{},{...doc,now:NOW-5}).slice(3,4),["—"],"a sample from the future gives no speed");
  assert.equal(meters(row(cases.copying,{},{...doc,stale:true})),0);
  assert.equal(cells(cases.copying,{},{...doc,stale:true})[3],"—");
  const ended = (progress, extra) => cells(progress,{ended:NOW-10,...extra},doc,"ended");
  assert.deepEqual(ended(cases.published,{state:"done",step:"relay_fetch"}).filter((_,i) => i !== 1),["已发布","核对 60 / 60 项","已确认 2.9 KiB","10 分钟"]);
  const amount = name => ended(cases[name],{state:"done"})[3];
  assert.equal(amount("old_done"),"未记录","an old sample cannot prove an amount");
  assert.equal(amount("retry"),"累计流量 18 B","traffic with retries is not shown as delivered bytes");
  assert.equal(amount("relayed"),"累计流量 1.8 KiB（2 个方向）","a relay's two legs are a total, not a delivered amount");
  assert.equal(amount("skipped"),"无需传输");
  assert.equal(amount("all_hits"),"无需传输");
  assert.equal(amount("linked"),"仅更新链接");
  assert.equal(amount("pulled"),"已确认 1 MiB","bytes pulled after a full precheck are not a skip");
  assert.equal(amount("backup_dirs"),"已确认 600 B","an empty last directory does not hide the job's bytes");
  assert.equal(amount("empty_pull"),"仅写入空文件");
  for (const [name,text] of [["pulled",/已确认 1 MiB/],["backup_dirs",/已确认 600 B/],["empty_pull",/仅写入空文件/],["all_hits",/无需传输/]]) {
    const shown = f.transferDetail({...job,progress:cases[name],state:"done",ended:NOW-10},doc,"ended").body.map(x => x.textContent).join("");
    assert.match(shown,text,name);
    if (name !== "all_hits") assert.doesNotMatch(shown,/无需传输/,name);
  }
  assert.equal(ended(null,{state:"done"})[3],"未记录");
  assert.equal(ended({...cases.reported,sent:null},{state:"done"})[3],"无字节记录");
  assert.equal(cells(cases.old_done)[2],"等待上报","an old sample has no live reading");
  assert.equal(ended(cases.partial,{state:"done"})[0],"部分回收");
  assert.equal(ended(cases.copying,{state:"done"})[0],"正常结束");
  assert.equal(ended(cases.copying,{state:"failed",rc:3})[0],"已失败（退出码 3）");
  assert.equal(ended(cases.copying,{state:"lost",ended:null})[4],"未知");
  assert.equal(meters(f.transferRow({...job,progress:cases.copying,state:"done",ended:NOW},doc,"ended")),0);
  const detail = f.transferDetail({...job,progress:cases.retry},doc).body.map(x => x.textContent).join("");
  assert.match(detail,/已传出（含重试）18 B/);
  assert.doesNotMatch(detail,/预计剩余/,"a retry's confirmed bytes and its traffic speed give no finish time");
  assert.match(f.transferDetail({...job,progress:cases.handoff},doc).body.map(x => x.textContent).join(""),/预计剩余不到 1 分钟/);
  assert.match(f.transferDetail({...job,progress:cases.final,state:"done",ended:NOW},doc,"ended").body.map(x => x.textContent).join(""),/均速5 B\/s.*核对速度6 项\/s/);
  {
  let hist = {now:NOW - 20, ended:[]}, broken = false;
  const t = init(async url => url.endsWith("ended") ? broken ? response(500) :
    response(200,{version:10,...hist},{ETag:'"' + hist.now + ':' + hist.ended.length + '"'}) : response(404));
  const page = t.Transfers();
  t.S.view = page;
  const view = (transfers, at = NOW) => page.paint({...doc,now:at,age:0,transfers});
  const listed = () => page.root.textContent, dialog = () => t.popup.dialog.textContent;
  const moving = {...job,progress:cases.copying};
  await page.secondary();
  view([moving]);
  t.openTransfer(moving,{...doc,now:NOW,age:0},"live");
  assert.match(dialog(),/实时速度1 B\/s/);
  view([],NOW + 2);
  await page.secondary();
  assert.match(listed(),/确认结果中/);
  assert.doesNotMatch(listed(),/1 B\/s|25%/);
  assert.match(dialog(),/确认结果中/,"the open details follow the same merge as the rows");
  assert.doesNotMatch(dialog(),/实时速度|预计剩余|（\d+ 秒前）/,"no live speed, finish time or running clock while the end is confirmed");
  t.advance(1);
  await page.secondary();
  assert.match(listed(),/确认结果中/,"the same cached history, built before the job left, is no confirmation");
  hist = {now:NOW + 1, ended:[]};
  t.advance(1);
  await page.secondary();
  assert.match(listed(),/确认结果中/,"history built before the job left the live list does not count");
  hist = {now:NOW + 3, ended:[]};
  t.advance(1);
  await page.secondary();
  broken = true;
  t.advance(10000);
  await page.secondary();
  assert.match(listed(),/确认结果中/,"a failed history read is not a round");
  assert.match(listed(),/刷新失败 · 上次更新/);
  broken = false;
  hist = {now:NOW + 4, ended:[]};
  t.advance(10000);
  await page.secondary();
  assert.match(listed(),/暂无正在进行的传输[\s\S]*已结束[\s\S]*结果暂不可用/,"two fresh histories without the job mark it unavailable");
  assert.doesNotMatch(listed(),/刷新失败/);
  assert.match(dialog(),/结果暂不可用/);
  const done = {...moving,state:"done",ended:NOW + 1,progress:cases.published};
  hist = {now:NOW + 6, ended:[done]};
  t.advance(10000);
  await page.secondary();
  assert.match(listed(),/已发布/);
  assert.doesNotMatch(listed(),/结果暂不可用/);
  assert.match(dialog(),/已发布/,"the open details move to the recorded end");
  t.popup.dialog.close();
  t.openTransfer(done,{...doc,now:NOW + 6,age:0},"ended");
  assert.match(dialog(),/已发布/,"reopened, the details still show the record");
  t.popup.dialog.close();
  view([moving],NOW + 7);
  assert.equal((listed().match(/已发布/g) || []).length,1,"a recorded end wins over a stale live row of the same record");
  assert.doesNotMatch(listed(),/1 B\/s/);
  const reused = {...moving,record:"r8"};
  view([reused],NOW + 8);
  assert.match(listed(),/25%[\s\S]*已发布/,"a reused job id with a new record is its own row");
  view([],NOW + 9);
  await page.secondary();
  assert.match(listed(),/确认结果中/);
  t.advance(31000);
  await page.secondary();
  assert.match(listed(),/结果暂不可用/,"without fresh history the wait ends after its time");
  }
  {
  const recorded = n => ({...job,id:100 + n,record:"h" + n,state:"done",ended:NOW - n,progress:cases.published,destination:"store",source:"one"});
  let hist = {now:NOW - 20, ended:Array.from({length:50},(_,i) => recorded(i))}, stale = false;
  const t = init(async url => url.endsWith("ended") ? response(200,{version:10,...hist},
    {ETag:'"' + hist.now + '"', ...(stale ? {"X-Taskq-Stale":"1",Age:"75"} : {})}) : response(404));
  const page = t.Transfers();
  t.S.view = page;
  const listed = () => page.root.textContent;
  await page.secondary();
  const away = n => ({...job,id:900 + n,record:"x" + n,progress:cases.copying});
  page.paint({...doc,now:NOW,age:0,transfers:[0,1,2,3].map(away)});
  page.paint({...doc,now:NOW + 1,age:0,transfers:[]});
  await new Promise(go => setImmediate(go));
  stale = true;
  hist = {now:NOW - 20, ended:[away(0),...hist.ended]};
  for (let i = 0; i < 3; i++) {
    t.advance(1);
    await page.secondary();
  }
  assert.match(listed(),/确认结果中/,"a delayed history is no confirmation, even when it lists the job");
  assert.match(listed(),/刷新延迟 · 上次更新/);
  stale = false;
  for (let i = 0; i < 2; i++) {
    hist = {...hist, now:NOW + 2 + i, ended:hist.ended.filter(x => x.record !== "x0")};
    t.advance(1);
    await page.secondary();
  }
  assert.doesNotMatch(listed(),/刷新延迟/);
  assert.equal((listed().match(/结果暂不可用/g) || []).length,3,"at most a few unmatched rows are kept");
  assert.equal((listed().match(/已发布/g) || []).length,5,"the five newest recorded ends stay in view");
  hist = {...hist, now:NOW + 9, ended:[{...away(3),state:"done",ended:NOW + 1,progress:cases.published},...hist.ended]};
  t.advance(10000);
  await page.secondary();
  assert.match(listed(),/已结束\(51\)/,"a late recorded end is taken in after its row was marked unavailable");
  assert.equal((listed().match(/结果暂不可用/g) || []).length,3);
  t.advance(121000);
  await page.secondary();
  assert.doesNotMatch(listed(),/结果暂不可用/,"unmatched rows leave after a short notice");
  assert.equal((listed().match(/已发布/g) || []).length,5);
  }
  assert.equal(f.taskText1({word:"sending"}),"等待中 · 已分配待接收");
  assert.equal(f.taskText1({word:"back"}),"等待中 · 等待回收","without a cause or a running fetch it only waits to come back");
  assert.equal(f.taskText1({word:"sending",main:"transferring",transfer:"send"}),"传输中 · 输入传输中");
  assert.equal(f.taskText1({word:"back",main:"transferring",transfer:"fetch",cause:"results"}),"传输中 · 结果回传中");
  assert.equal(f.taskText1({word:"back",cause:"partial"}),"等待中 · 保存部分进度");
  assert.equal(f.taskText1({word:"back",cause:"results"}),"等待中 · 结果回传");
  assert.equal(f.taskText1({word:"overdue"}),"运行中 · 超出预计");
  assert.equal(f.taskText1({word:"running"}),"运行中");
  assert.equal(f.taskText1({word:"missing",main:"failed"}),"受阻 · 缺少输入","a blocked task is not shown as an execution failure");
  assert.equal(f.taskText1({word:"failed",main:"failed"}),"已失败");
  assert.equal(f.taskText1({word:"cancelled",main:"cancelled"}),"已取消");
  assert.equal(f.taskText1({word:"stopping",main:"running",control:"stopping"}),"运行中 · 停止中","a control overlays the last evidenced main");
  assert.equal(f.taskText1({word:"stopping",main:null,control:"cancelling"}),"取消中","without evidence only the control shows");
  assert.equal(f.taskText1({word:"unobserved",main:null,cause:"stale"}),"待确认");
  const sites = [["site-a",2,2],["site-b",2,2],["site-c",2,2]];
  assert.equal(f.placementReason({code:"full_all",device:"gpu",sites,ahead:0,yields:null}),"等待 GPU 预备位，三个站点均为 2/2。已有任务被领取后再分配。");
  assert.match(f.placementReason({code:"full_all",device:"gpu",sites:[["site-a",1,2],["site-b",2,2]]}),/site-a 1\/2，.*site-b 2\/2/);
  assert.equal(f.placementReason({code:"full",device:"gpu",occupied:2,limit:2}),"已满 2/2");
  assert.match(f.placementReason({code:"wait_site",site:"site-a",reason:{code:"drained",device:"gpu",detail:"维护"}}),/已有副本等待 .*site-a.* 恢复接单（.*维护.*），系统会自动继续。/);
  assert.doesNotMatch(f.placementReason({code:"not_taken",site:"site-a"}),/计划|已分配|完成/,"an old intent never reads as success");
  assert.match(f.placementReason({code:"stale_plan",at:1.8e9}),/^没有当前的分配决定（上一次在 /);
  const oldDeps = {brief:{code:"stale_plan",at:null},placement:{why:{code:"dependencies",items:[]}}};
  assert.equal(f.pendingReason(oldDeps,true),"没有当前的分配决定","an old decision never reads as waiting for upstream");
  assert.equal(f.pendingReason({placement:{why:{code:"dependencies",items:[]}}},true),"等待上游任务完成。");
  assert.match(f.guidance("nice",{code:"full_all",ahead:0,yields:60}),/60 以下/);
  assert.match(f.guidance("nice",{code:"full_all",ahead:2,yields:null}),/前面 2 个/);
  assert.equal(f.taskText1({word:"sending",main:"waiting"}),"等待中 · 已分配待接收","speed or job fields are never read to guess a transfer");
  assert.equal(f.progressValue({word:"back",frac:0.4}),0.4,"results on the way back are not counted as complete");
  assert.equal(f.progressValue({word:"back"}),null);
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
