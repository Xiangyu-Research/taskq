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
    fetch:handler, matchMedia:() => ({matches:false,addEventListener() {}}),
    setTimeout(fn,ms) { const id = ++nextTimer; pending.set(id,[clock+ms,fn]); return id; },
    clearTimeout(id) { pending.delete(id); },
    localStorage:{getItem:() => null,setItem() {}},
  });
  vm.runInContext(source.replace(suffix, "\n  globalThis.fixture = {S, get, reload, stamp, progressValue, compareOrder, cleanTaskWords, machines, Tasks, learn, route, transfer, generation, jobDisplay, historyResult, retainedHistory, scrollAnchor, locateAnchor, copyButton, clearCopyFeedback};\n})();"), ctx);
  return { ...ctx.fixture, document, history, el:id => document.getElementById(id), advance(ms) {
    clock += ms;
    for (const [id,[when,fn]] of [...pending]) if (when <= clock) { pending.delete(id); fn(); }
  }};
}
const response = (status, body = null, headers = {}) => ({
  status, ok:status >= 200 && status < 300, type:"basic",
  headers:{get(k) { return headers[k] || (k === "Content-Type" && body ? "application/json" : null); }},
  json:async () => body,
});
function seed(f) {
  const old = {task:{key:"private-fixture"},age:2,etag:"fixture",now:1,version:6};
  const root = new Element();
  root.append("private-fixture payload");
  f.S.view = {root,name:"task",need:() => ["task",{key:"private-fixture"}]};
  f.S.docs["task?key=private-fixture"] = old;
  f.el("view").append(root);
  f.el("updated").append("private pass history");
  return old;
}
(async () => {
  let waitingSignal;
  const f = init((url,o) => {
    if (url.endsWith("transfers")) {
      waitingSignal = o.signal;
      return new Promise(resolve => { o.signal.addEventListener("abort", () => resolve(response(200,{version:6,now:1}))); });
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
  assert.equal(f.el("updated").textContent, "");
  assert.equal(f.document.title, "taskq · Signed out");
  assert.equal(f.history.last, "/ui/");
  assert.equal(f.el("refresh").disabled, true);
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

  const notModified = init(async () => response(304,null,{Age:"75"}));
  const previous = seed(notModified);
  const fresh = await notModified.get("task",{key:"private-fixture"});
  assert.notEqual(fresh,previous);
  assert.equal(previous.age,2);
  assert.equal(fresh.age,75);
  await notModified.reload();
  assert.equal(notModified.S.docs["task?key=private-fixture"].age,75);
  assert.equal(previous.age,2);

  let timedSignal;
  const timed = init((_url,o) => {
    timedSignal = o.signal;
    // Simulate a stalled body/fetch that even ignores the abort.
    return new Promise(() => {});
  });
  const shown = seed(timed);
  const reading = timed.reload();
  assert.equal(timed.el("refresh").disabled,true);
  timed.advance(20001);
  await reading;
  assert.ok(timedSignal.aborted);
  assert.equal(timed.el("refresh").disabled,false);
  assert.equal(timed.el("view").attrs["aria-busy"],"false");
  assert.equal(timed.S.error.kind,"timeout");
  assert.equal(timed.S.docs["task?key=private-fixture"],shown);
  assert.match(timed.el("banner-text").textContent,/Showing/);

  const body = init(async () => {
    const headers = response(200, {version:6, now:1});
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

  const panels = f.machines({now:1,queue_ok:false,machines:[
    {name:"one",label:"fixture",running:[],slots:3,count:{},held:[]},
    {name:"two",label:"slurm",running:[],scheduler:"slurm",jobs:{running:3,queued:8},count:{},held:[]},
  ]});
  assert.match(panels.textContent,/Activity unknown/);
  assert.match(panels.textContent,/Slot availability unknown/);
  assert.match(panels.textContent,/3 jobs · 8 queued/);
  assert.doesNotMatch(panels.textContent,/Idle|slots free/);
  f.learn({words:[["ready","ready"],["pending","pending"],["done","done"]]});
  for (const [params,tasks,expected] of [
    ["", [], /Cannot confirm tasks/],
    ["", [{word:"ready",key:"only-observed"}], /1 known task/],
    ["q=missing", [{word:"ready",key:"only-observed"}], /Cannot confirm tasks/],
  ]) {
    const view = f.Tasks(new URLSearchParams(params));
    view.paint({now:1, queue_ok:false, tasks});
    assert.match(view.root.textContent, expected);
    assert.doesNotMatch(view.root.textContent,/The queue is empty|No matching tasks|0 of 0/);
  }
  const noRows = f.Tasks(new URLSearchParams("word=retired-state&sort=frac&dir=bogus"));
  noRows.paint({now:1,queue_ok:true,tasks:[]});
  assert.match(noRows.root.textContent,/The queue is empty/);
  assert.doesNotMatch(f.history.last,/bogus|retired-state/);
  const validZero = f.Tasks(new URLSearchParams("word=retired-state,pending&dir=bogus&sort=frac"));
  validZero.paint({now:1,queue_ok:true,tasks:[{word:"ready",key:"known"}]});
  assert.match(f.history.last,/word=pending/);
  assert.doesNotMatch(f.history.last,/bogus|retired-state/);
  let oldReply, hits = 0;
  const moving = init(async () => ++hits === 1 ? new Promise(resolve => { oldReply = resolve; }) :
    response(304,null,{Age:"75"}));
  const obsolete = seed(moving);
  const oldRead = moving.reload();
  moving.S.view = {...moving.S.view,root:new Element()};
  await moving.reload();
  assert.equal(moving.S.docs["task?key=private-fixture"].age,75);
  oldReply(response(304,null,{Age:"5"}));
  await oldRead;
  assert.equal(obsolete.age,2);
  assert.equal(moving.S.docs["task?key=private-fixture"].age,75);

  const midnight = new Date(2026,10,8,23,59).getTime()/1000;
  f.stamp({now:midnight, checked:midnight, age:120});
  assert.match(f.el("updated").textContent,/11-08 23:59/);

  const siteLabels = {hub:"H", labels:{one:"First"},now:10,transfers:[]};
  const stageJob = {id:8, record:"generation-a", step:"relay_stage",name:"deliver-fixture",state:"done",started:5,to:"one"};
  const nextJob = {...stageJob,record:"generation-b"};
  assert.match(f.historyResult(stageJob),/delivery unconfirmed/);
  assert.match(f.historyResult({...stageJob,step:"relay_fetch"}),/Completed/);
  assert.notEqual(f.generation(stageJob,siteLabels),f.generation(nextJob,siteLabels));
  assert.notEqual(f.jobDisplay(stageJob,siteLabels),f.jobDisplay({...stageJob,state:"lost"},siteLabels));
  const jobs = [{...nextJob,id:9},stageJob];
  assert.equal(f.retainedHistory(jobs,1,new Set([stageJob.record]),siteLabels).length,2);
  assert.equal(f.retainedHistory(jobs,1,new Set(["trimmed"]),siteLabels).length,1);
  const fetchJob = {...stageJob,step:"relay_fetch"}, archiveJob = {...stageJob,step:"relay_archive"};
  assert.match(f.route(fetchJob,siteLabels,"job").textContent,/from First/);
  assert.match(f.route(archiveJob,siteLabels,"job").textContent,/associated with First/);
  const blocked = {...stageJob,channel:"one",waiting:"staging",total:null,sent:0};
  const holder = {...stageJob,id:7,channel:"one",waiting:null,total:100};
  assert.doesNotMatch(f.transfer(blocked,{...siteLabels,transfers:[blocked,holder]},true).textContent,/#7/);
  const anchor = f.scrollAnchor(["old a","old b","retain c","retain d","retain e"],2);
  assert.equal(f.locateAnchor(["old b","retain c","retain d","retain e","new f"],anchor),1);
  assert.equal(f.locateAnchor(["new f","new g"],anchor),-1);
  const delayedCopies = [];
  const c = init(async () => response(200), {writeText:v => new Promise((yes,no) => delayedCopies.push({yes,no,v}))});
  const one = c.copyButton("first","Copy log","active-record");
  const firstCopy = one.click();
  one.click();
  assert.equal(delayedCopies.length,1,"the same pending target is coalesced");
  const repainted = c.copyButton("new tail","Copy log","active-record");
  assert.equal(repainted.textContent,"Copying…");
  delayedCopies[0].yes();
  await firstCopy;
  assert.equal(repainted.textContent,"Copied");
  c.advance(1000);
  const later = repainted.click();
  delayedCopies[1].no();
  await later;
  c.advance(600);
  assert.equal(repainted.textContent,"Copy failed","the previous reset cannot shorten the next feedback");
  c.advance(900);
  assert.equal(repainted.textContent,"Copy log");
  c.clearCopyFeedback();
  assert.equal(c.copyButton("none","Copy log","new-record").textContent,"Copy log");

  let malformedCalls = 0;
  const failure = init(async () => { malformedCalls++; return response(400,{error:{kind:"bad_request",text:"fixture bad link"}}); });
  seed(failure);
  await failure.reload();
  failure.advance(24000);
  assert.equal(malformedCalls,1);
  assert.match(failure.el("banner-act").textContent,/Open task list/);
  const invalidJson = init(async () => response(200,null,{"Content-Type":"text/plain"}));
  await seed(invalidJson);
  await invalidJson.reload();
  assert.match(invalidJson.el("banner-text").textContent,/response could not be read/);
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
  completeRead(response(304,null,{Age:"10"}));
  await pendingRead;
  assert.equal(common.el("refresh").disabled,false);

  const draw = init(async () => response(200,{task:{key:"but-unrenderable"},version:6,now:9},{ETag:"must-not-be-used"}));
  const good = seed(draw);
  draw.S.view.paint = doc => {
    draw.S.view.root.replaceChildren(doc.task.key);
    if (doc.task.key !== good.task.key) throw Error("fixture paint fails");
  };
  await draw.reload();
  assert.equal(draw.S.docs["task?key=private-fixture"],good);
  assert.equal(draw.S.view.root.textContent,good.task.key);
  assert.match(draw.el("banner-text").textContent,/could not be displayed.*Showing/);
  console.log("PASS: deterministic console session, rendering, retry, copy, sorting and transfer browser state");
})().catch(e => { console.error(e); process.exitCode = 1; });
