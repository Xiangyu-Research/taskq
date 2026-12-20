// Run with 'node sync/test_ui.cjs' and Playwright installed. All browser requests stay in the fixture.
const assert = require("node:assert/strict");
const { chromium, webkit } = require("playwright");
const path = require("node:path");
const now = 1800000000;
const base = { version:10, now, checked: now - 30, queue_ok: true, labels: { one: "First", two: "Second" },
  words: ["overdue", "running", "ready", "failed", "pending", "done"].map(w => [w, w]) };
const running = [
  { key: "train/small", step: "train", exp: "sun", where: "one", word: "running", frac: 0.45, eta: now + 90000 },
  { key: "train/<b>& ?#%例", step: "train", phase: "Verification", group: "moon", where: "two", word: "running", frac: 0.998, eta: now + 180, since: now - 120, last: now - 60, added:now-2000.9 },
];
const tasks = [...running, ...Array.from({length:205}, (_,i) => ({key:"run/" + i, step:"score", word:"done"}))];
Object.assign(tasks[2],{title:"raw, step 1/1",stage_title:"验证样本 · <demo>",finished:now-90000,added:now-92000,last_site:"one"});
Object.assign(tasks[3],{finished:now-130,added:now-300,last_site:"two"});
Object.assign(tasks[4],{finished:now-260,added:now-1000,last_site:"one"});
const flow = {name:"sun",kind:"Experiment",key:running[0].key,total:2,authors:["tester"],counts:{running:1,planned:1},current:["train"],machines:["one"]};
const pipeline = {...flow,nodes:[
  {...running[0],step:"training",own:true,known:true,scope:"source",deps:[],requires:[],origin:"submitted",actor:"tester"},
  {key:"eval/small",word:"planned",step:"evaluation",own:true,known:true,scope:"each",root:flow.key,deps:[flow.key],requires:[flow.key]},
]};
const buildJob = {id:41,step:"env_build",name:"build",state:"done",started:now-100,ended:now-10,
  to:"one",envs:["analysis"],record:"123456789012345678901234"};
const summary = { ...base, attention: [], running, machines: running.map(t => ({
  name:t.where, label:base.labels[t.where], count:{running:1}, slots:1, running:[t], held:[]
})), steps:[{step:"train",total:2,count:{running:2}}, {step:"score",total:205,count:{done:205}}],
  recent:[tasks[3],tasks[4]],completions:[0,0,0,0,0,0,0,0,0,1,0,2],
  finish:{tasks:1,unknown:1,over:604800,eta:now+180}, soon:[running[1]], window:86400, done:3,failed:0 };
summary.machines[0].environments=[{name:"analysis",state:"ok"}];
summary.machines[0].drains=[{target:"one/gpu0",why:"fixture maintenance",value:"soft",until:null}];
summary.machines[0].resources = {cpus:32,cpu:23,load:[2,1,1],memory:32*2**30,available:8*2**30,
  gpus:[0,1].map(index => ({index,name:"Example GPU",used:8192,total:16384,util:72,temperature:63}))};
Object.assign(summary.machines[1],{scheduler:"slurm",jobs:{running:1,queued:1},squeue:[["101","test","PENDING","0:00","long","(Priority)"]],
  resources:{user:"myuser",nodes:[{name:"node1",state:"MIXED",cpus:64,cpu_alloc:16,gpus:4,gpu_alloc:1}]}});
const backups = [{machine:"two",state:"done",success:now-600,next:now+600}];
const transfer = { id:7, record:"777777777777777777777777", source:"store", destination:"one", started:now-600, step:"backup", name:"backup:one", label:"backup of store:/secret to First:/archive", channel:"one", to:"one", total:200, moved:50, sent:650, speed:1, phase:"copying", last:now-2, clocked:true,
  log:"reading files\n".repeat(35) + "transferred <b>50</b> bytes" };

async function test(browser) {
  const p = await browser.newPage();
  p.setDefaultTimeout(4000);
  const errors = [], requests = [];
  p.on("pageerror", e => errors.push(e.message));
  p.on("console", msg => { if (msg.type() === "error" && !msg.text().includes("Failed to load resource")) errors.push(msg.text()); });
  let overview = summary, offline = false, unavailable = false, transfers = [transfer], ended = [], cachedPage = null, cachedAge = 75;
  let deny = null, bare = false, hang = false, held = null;
  const history = [{id:6, record:"666666666666666666666666", step:"relay_fetch", name:"fetch:two", label:"fetch of train/small", to:"two", state:"done", started:now-120, ended:now-30}];
  await p.route("**/*", async r => {
    const url = new URL(r.request().url());
    assert.equal(url.origin, "https://test.invalid");
    assert.equal(r.request().method(), "GET");
    const filename = url.pathname.split("/").pop() || "index.html";
    if (["index.html","app.js","style.css"].includes(filename)) {
      return r.fulfill({path:path.join(__dirname,"ui",filename),headers:{
        "Content-Security-Policy":"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:"
      }});
    }
    assert.equal(url.pathname,"/ui/api/v10/"+filename);
    requests.push(filename);
    if (filename === deny) return bare ? r.fulfill({status:404, body:""}) : r.fulfill({status:401, body:""});
    if (hang && filename === "task") { held = r; return; }

    if (filename === cachedPage) {
      assert.ok(r.request().headers()["if-none-match"]);
      return r.fulfill({status:304,headers:{Age:String(cachedAge),ETag:r.request().headers()["if-none-match"],...(filename==="transfers" && cachedAge===75?{"X-Taskq-Stale":"1"}:{})}});
    }
    if (filename === "summary") {
      if (offline) return r.abort();
      // WebKit routing cannot synthesize a 304. It still sends the validator.
      if (browser.browserType() !== webkit && overview === summary && r.request().headers()["if-none-match"] === 'W/"initial"') return r.fulfill({status:304,headers:{Age:"5",ETag:'W/"initial"'}});
      return r.fulfill({json:overview, headers:overview === summary ? {Age:"0",ETag:'W/"initial"'} : {Age:"0"}});
    }
    if (filename === "transfers") return r.fulfill({json:{...base,transfers:transfers.map(({log,...j})=>j),backups}, headers:{Age:"0",ETag:'W/"transfers"'}});
    if (filename === "ended") return r.fulfill({json:{...base,ended}, headers:{Age:"0"}});
    if (filename === "jobs") return r.fulfill({headers:{Age:"0"},json:{...base,jobs:[buildJob,...history,...transfers.map(({log,...j})=>({...j,state:"running",current:true}))]}});
    if (filename === "job") {
      const id=Number(url.searchParams.get("job"));
      const job=[buildJob,...history,...transfers].find(j=>j.id===id);
      assert.equal(url.searchParams.get("record"),job.record);
      if (unavailable) return r.fulfill({status:500,json:{error:{kind:"failed",text:"Could not read log"}}});
      return r.fulfill({headers:{Age:"0"},json:{...base,job,log:job===buildJob?"build succeeded":job.log || "job "+id+"\n<em>finished</em>"}});
    }
    if (filename === "activity") return r.fulfill({headers:{Age:"0"},json:{...base,problems:[],switches:[],intents:[],automatic:true,
      sources:["relay","taskq"],events:[
        {at:now,site:"one",source:"relay",key:flow.key,message:"<test>"},
        {at:now,source:"taskq",key:flow.key,kind:"submitted",message:"train/small queued by tester"}]}});
    if (filename === "tasks") return r.fulfill({json:{...base,tasks}, headers:{Age:"0",ETag:'W/"tasks"'}});
    assert.equal(filename, "task");
    if (unavailable) return r.fulfill({status:500,json:{error:{kind:"failed",text:"Hub queue unavailable"}}});
    const task = tasks.find(t => t.key === url.searchParams.get("key"));
    if (url.searchParams.get("key")==="store")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"store",word:"pending"},why:{queued:true,state:"free",places:["two"],
        placement:{op:"wait",kind:"store",why:{code:"store_unknown"},by_site:[]}}}});
    if (url.searchParams.get("key")==="limits")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"limits",word:"pending"},why:{queued:true,state:"free",places:[],
        placement:{op:"wait",kind:"worker",by_site:[["one",{code:"limits",workers:{"a: full; b":[["cpus",16,8],["mem",128,64]]}}]]}}}});
    if (url.searchParams.get("key")==="waiting")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"waiting",word:"pending"},why:{queued:true,state:"free",places:["one","two"],
        placement:{op:"wait",kind:"mixed",why:null,
          by_site:[["one",{code:"full"}],["two",{code:"unavailable"}]]}}}});
    if (url.searchParams.get("key")==="eval/small")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:null,pipeline,why:{word:"planned",queued:false}}});
    if (!task) return r.fulfill({status:404,json:{error:{kind:"not_found", text:"No such task"}}});
    const detail=url.searchParams.get("detail")==="1";
    return r.fulfill({json:{...base,task,pipeline:task.key===flow.key ? pipeline : null,
      execution:detail?{logs:{train:["latest line"]},added:now-1000}:null,jobs:detail?[]:null,
      why:{action:"log",queued:true,state:"claimed",claim:{assigned:"one",since:now-1000},places:["one","two"],
      timeline:detail?[{at:now-30,source:"relay",message:"<em>Event</em>"},{at:now,source:"health",message:"Last reading"}]:[]}},headers:{Age:"0",ETag:'W/"task"'}});
  });

  const text = selector => p.locator(selector).innerText();
  const ready = () => p.waitForSelector('#view[aria-busy="false"]');
  // Returning to the tab requests fresh data without a manual refresh button.
  const refresh = () => p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
  async function agePage(name, selector, expected, age = 75) {
    if (browser.browserType() === webkit) return;
    const original = await p.locator(selector).first().elementHandle();
    cachedPage = name;
    cachedAge = age;
    const hit = p.waitForResponse(r => new URL(r.url()).pathname.endsWith("/" + name) && r.status() === 304);
    await refresh();
    await hit;
    await ready();
    cachedPage = null;
    if (name === "transfers" && age > 8) {
      if (age === 75) {
        assert.match(await text("#banner"), /刷新延迟/);
        assert.equal(await p.locator("#banner-act").isVisible(),false);
      }
      assert.equal(await p.locator(".live .transfer.panel .route:visible").count(),3);
      assert.equal(await p.locator(".transfer.panel pre").count(),0);
      const current = await p.locator(selector).first().innerText();
      assert.match(current,expected);
      assert.doesNotMatch(current,/预计完成时间|1 B\/s/);
      return;
    }
    assert.equal(await original.evaluate(n => n.isConnected),true,"the cached row stays mounted");
    assert.match(await original.innerText(),expected);
  }
  const fits = async width => {
    await p.setViewportSize({width,height:830});
    assert.equal(await p.evaluate(() => document.documentElement.scrollWidth),width,p.url());
  };
  await p.addInitScript(() => localStorage.setItem("taskq.theme","dark"));
  await p.emulateMedia({colorScheme:"light"});
  await p.goto("https://test.invalid/ui/");
  await ready();
  await p.waitForSelector(".mini");
  assert.doesNotMatch(await text("body"),/数据时间/);
  assert.deepEqual(requests.sort(), ["summary","transfers"]);
  assert.match(await text(".mini"), /First/);
  assert.doesNotMatch(await text(".overview"), /Progress by step/);
  assert.match(await text(".running"), /Verification/);
  assert.equal(await p.locator(".trend i").count(),0);
  assert.doesNotMatch(await text(".running"),/train\/small/);
  await p.click('[aria-label="完成趋势"]');
  await p.waitForSelector(".trend");
  assert.equal(await p.locator(".trend i").count(),12);
  assert.equal(await p.locator(".overview h1").count(),0);
  assert.match(await text(".overview"),/run\/1/);
  assert.match(await text(".mini"), /25%/);
  assert.equal(await p.locator(".history,.job-log").count(),0);
  assert.match(await text(".metrics"), /未完成\s+2/);
  assert.match(await text(".metrics"), /预计剩余时间\s+3 分钟[\s\S]*已估算 1 \/ 2 个阶段/);
  assert.doesNotMatch(await text(".overview"), /Due in|Finish estimate|Queue overview|Completed|\[object /);
  assert.match(await text(".mini"), /预计完成时间 .*剩余 2 分钟/);
  assert.equal(await p.locator(".backup-status").count(),0);
  assert.equal(await p.locator("html").getAttribute("lang"),"zh-CN");
  assert.deepEqual(await p.locator("header a").allTextContents(),["概览","任务","机器","传输"]);
  assert.equal(await p.locator("header button,.brand,#reading,#updated,#refresh,#find,#theme").count(),0);
  const scheme = () => p.evaluate(() => getComputedStyle(document.documentElement).colorScheme);
  assert.equal(await scheme(),"light");
  await p.emulateMedia({colorScheme:"dark"});
  assert.equal(await scheme(),"dark");
  await p.emulateMedia({colorScheme:"light"});
  assert.equal(await scheme(),"light");
  assert.equal(await p.locator(".running .identity").first().getAttribute("aria-label"), running[1].key);
  const cached = p.waitForResponse(r => r.url().endsWith("/summary") && r.request().headers()["if-none-match"] === 'W/"initial"');
  await refresh();
  assert.equal((await cached).status(),browser.browserType() === webkit ? 200 : 304);
  await ready();
  assert.equal(await p.locator("#banner").isVisible(),false);
  overview = {...summary,failed:2,steps:[...summary.steps,{step:"new",total:3,count:{pending:3}}]};
  await p.locator(".metric").filter({hasText:"未完成"}).locator("strong").filter({hasText:"5"}).waitFor({timeout:9000});
  assert.equal(await p.locator(".overview .notice").count(),0,"historical failures alone need no action");
  assert.equal(await text(".overview .failure-history"),"最近 24 小时有 2 个任务失败 · 当前无失败任务");
  overview = {...summary,failed:2,steps:[...summary.steps,{step:"new",total:1,count:{failed:1}}]};
  await refresh();
  await p.waitForSelector(".overview .notice .jump");
  assert.equal(await text(".overview .notice > div"),"失败 1 个");
  assert.equal(await p.locator(".overview .notice .jump").getAttribute("href"),"#tasks?word=failed");
  assert.equal(await text(".overview .failure-history"),"最近 24 小时有 2 个任务失败");
  overview = summary;
  await refresh();
  await p.waitForSelector(".overview .failure-history",{state:"detached"});
  assert.equal(await p.locator(".overview .notice").count(),0);
  for (const w of [320,390,768,1024,1440]) await fits(w);
  await p.click(".running .identity >> nth=0");
  await p.waitForSelector(".task h1");
  assert.equal(await text(".task h1"), running[1].key);
  assert.doesNotMatch(await text(".task"),/配置匹配的机器|taskq show|latest line/);
  await agePage("task",".task .detail", /开始运行时间[\s\S]*3 分钟[\s\S]*最近进展[\s\S]*2 分钟前/);
  const detailRead=p.waitForResponse(r=>r.url().includes("detail=1"));
  await p.click('[aria-label="调度详情"]');
  await detailRead;
  await p.waitForSelector(".answer .facts");
  assert.match(await text(".task"),/调度详情[\s\S]*配置匹配的机器[\s\S]*First, Second/);
  const beforePanels=requests.filter(n=>n==="task").length;
  await p.click('[aria-label="任务记录"]');
  await p.waitForSelector(".timeline");
  assert.equal(await text(".timeline li:last-child p"),"<em>Event</em>");
  assert.equal(await p.locator(".timeline em").count(),0);
  await p.click('[aria-label="查看日志"]');
  await p.waitForSelector(".task pre");
  assert.equal(await text(".task pre"),"latest line");
  assert.equal(requests.filter(n=>n==="task").length,beforePanels,"reusing a loaded detail document");
  assert.equal(await p.locator(".timeline").count(),0);
  unavailable = true;
  await refresh();
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"), /调度中心队列不可用.*当前显示的是/);
  assert.equal(await text(".task h1"), running[1].key);
  unavailable = false;
  await p.waitForSelector("#banner", {state:"hidden",timeout:9000}); // automatic retry, no manual reload
  assert.equal(await text(".task h1"), running[1].key);
  assert.equal(await text(".task pre"),"latest line");
  running[1].added+=0.2; // A different submission can arrive in the same second.
  await refresh();
  await p.waitForSelector(".task pre",{state:"detached"});
  assert.equal(await p.locator(".task [aria-expanded=true]").count(),0);
  await fits(320);
  await p.click(".task > .jump");
  await p.click(".machine:first-of-type > a");
  await p.waitForSelector(".machine-detail .running");
  assert.equal(await p.locator(".machine-detail table").count(),0);
  assert.match(await text(".machine-detail"),/one\/gpu0.*完成当前任务后停止.*fixture maintenance/);
  const resourceRead=p.waitForResponse(r=>r.url().includes("summary?machine=one"));
  await p.click('[aria-label="设备资源"]');
  await resourceRead;
  await p.waitForSelector(".machine-detail table");
  assert.match(await text(".machine-detail"),/CPU 使用率[\s\S]*23%[\s\S]*24 \/ 32 GiB[\s\S]*GPU 0[\s\S]*GPU 1/);
  await fits(320);
  await p.click(".machine-detail > .jump");
  await p.click(".machine:nth-of-type(2) > a");
  await p.click('[aria-label="资源与排队"]');
  await p.waitForSelector(".machine-detail table");
  assert.match(await text(".machine-detail"),/myuser[\s\S]*优先级[\s\S]*node1[\s\S]*部分分配/);
  await agePage("summary",".machine-detail .run-row:not(.headings)", /2 分钟后/);
  overview = {...summary, machines:[summary.machines[0],{...summary.machines[1],resources:{
    user:"myuser",nodes:null,nodes_restricted:true,allocations:[["gpu06","11","32","128G","gres/gpu:a100:1"]]}}]};
  await refresh();
  await ready();
  assert.match(await text(".machine-detail"),/Slurm 限制[\s\S]*gpu06[\s\S]*128G[\s\S]*gres\/gpu:a100:1/);
  overview = summary;
  await fits(390);
  await p.click(".machine-detail .running .jump");
  await p.waitForSelector(".task-row .identity");
  assert.doesNotMatch(await text("body"),/数据时间/);
  assert.deepEqual(await p.locator(".task-row .identity").evaluateAll(els=>els.map(e=>e.getAttribute("aria-label"))),[running[1].key,"run/1"]);
  await agePage("tasks",".task-row:not(.headings)", /2 分钟后/);
  await p.click(".matches > button");
  await p.keyboard.press("/");
  assert.equal(await p.evaluate(() => document.activeElement.id),"search");
  assert.equal(await p.locator(".state-filter,.chips,.chip").count(),0);
  await p.click('.presets [aria-label="运行中"]');
  assert.equal(await p.locator(".task-row .state").first().innerText(),"运行中");
  assert.equal(await p.locator(".task-row .identity").count(),2);
  await p.click(".filter-options summary");
  await p.selectOption('[aria-label="排序方式"]',"frac");
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[0].key);
  await fits(1280);
  await p.click('[aria-label="按此列排序：进度"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[1].key);
  await p.click(".matches > button");
  await p.fill("#search","train");
  assert.equal(await p.locator(".task-row .identity").count(),2);
  await p.fill("#search","moon train");
  assert.equal(await p.locator(".task-row .identity").count(),1);
  await p.click(".task-row .identity");
  await p.waitForSelector(".task h1");
  await p.goBack();
  await p.waitForSelector("#search");
  assert.equal(await p.inputValue("#search"),"moon train");
  await p.fill("#search","验证样本");
  assert.equal(await text(".task-row .identity"),tasks[2].stage_title);
  assert.equal(await p.locator(".task-row .identity").getAttribute("title"),tasks[2].key);
  await p.click(".task-row .identity");
  await p.waitForSelector(".task h1");
  assert.equal(await text(".task h1"),tasks[2].stage_title);
  await p.click('[aria-label="执行配置"]');
  await p.waitForSelector(".answer");
  assert.match(await text(".answer"),/任务标识[\s\S]*run\/0/);
  await p.goBack();
  await p.waitForSelector("#search");
  await p.fill("#search","missing");
  assert.match(await text(".results"),/没有匹配/);
  await p.click(".matches > button");
  assert.equal(await p.locator('[aria-label="全部步骤"]').count(),0);
  await p.fill("#search","score");
  await p.click(".more");
  assert.equal(await p.locator(".task-row .identity").count(),205);
  await p.click(".task-row:last-child .identity");
  await p.waitForSelector(".task h1");
  await p.click(".task > .jump");
  await p.waitForSelector("#search");
  assert.equal(await p.locator(".task-row .identity").count(),205);
  assert.ok(await p.evaluate(() => window.scrollY > 1000));
  await fits(390);
  await p.fill("#search","");
  await p.click('[aria-label="最近完成"]');
  await p.waitForSelector(".dated .task-time");
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),"run/1");
  await fits(1280);
  await p.click('[aria-label="按此列排序：完成时间"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),tasks[2].stage_title);
  await p.click('[aria-label="按此列排序：完成时间"]');
  await p.selectOption('[aria-label="时间范围"]',"24");
  assert.equal(await p.locator(".task-row .identity").count(),2);
  await p.selectOption('[aria-label="全部机器"]',"one");
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),"run/2");
  await fits(320);
  await p.click(".matches > button");
  await p.click('[aria-label="最近添加"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),"run/1");
  assert.equal(await p.locator('[data-view="workflows"]').count(),0);
  await p.evaluate(key => { location.hash = "task?key="+encodeURIComponent(key); }, flow.key);
  await p.waitForSelector(".task h1");
  await p.click('[aria-label="流水线"]');
  await p.waitForSelector(".lane .selected[data-state=running]");
  assert.match(await text(".lane"),/训练[\s\S]*评估/);
  assert.match(await text("#view"),/第 1 步，共 2 步 · tester/);
  await p.click('.lane a[data-state="planned"]');
  await p.waitForSelector(".task h1");
  await p.click('[aria-label="流水线"]');
  await p.waitForSelector(".lane .selected[data-state=planned]");
  assert.match(await text("#view"),/第 2 步，共 2 步/);
  await p.click('.lane a[data-state="running"]');
  await p.waitForSelector(".task h1");
  await p.click('[aria-label="流水线"]');
  await p.waitForSelector(".lane .selected[data-state=running]");
  await p.evaluate(() => { location.hash = "task?key=waiting"; });
  await p.waitForSelector(".task .explanation");
  await p.click('[aria-label="调度原因"]');
  await p.waitForSelector(".answer .explanation");
  assert.deepEqual(await p.locator(".answer .explanation").allTextContents(), ["First · 槽位已满","Second · 本轮无法连接或已关闭"]);
  await p.evaluate(() => { location.hash = "task?key=limits"; });
  await p.waitForSelector('.task .explanation:text("a: full; b 需要 16 个 CPU，仅有 8")');
  assert.match(await text(".task .explanation"), /a: full; b 需要 128 MB 内存，仅有 64/);
  await p.evaluate(() => { location.hash = "task?key=store"; });
  await p.waitForSelector('.task .explanation:text("无法核实存储端的任务结果")');
  await fits(390);
  await p.click('[data-view="machines"]');
  await ready();
  assert.doesNotMatch(await text("body"),/数据时间/);
  await p.waitForSelector(".machines .machine");
  assert.equal(await p.locator(".machine").count(),2);
  assert.match(await text(".machines"),/one\/gpu0.*fixture maintenance/);
  assert.equal(await p.locator("#view .section-title,#view .env-list,#view .jump").count(),0);
  assert.doesNotMatch(await text("#view"),/环境|analysis/);
  await p.click(".machine:first-of-type > a");
  await p.click('[aria-label="运行环境"]');
  await p.waitForSelector(".env");
  assert.match(await text(".env"),/analysis[\s\S]*已就绪/);
  await p.click(".env");
  await p.waitForSelector(".job-row");
  assert.match(await text(".job-row"),/环境构建[\s\S]*已完成/);
  await p.click(".job-row");
  await p.waitForSelector('[aria-label="查看日志"]');
  assert.equal(await p.locator(".job-log").count(),0);
  await p.click('[aria-label="查看日志"]');
  await p.waitForSelector(".job-log pre");
  assert.match(await text(".job-log"),/build succeeded/);
  await fits(320);
  await p.click(".back");
  await p.waitForSelector(".job-row");
  assert.match(p.url(),/jobs\?type=env_build&machine=one/);
  await p.click('[data-view="overview"]');
  await p.click('[href="#activity"]');
  await p.waitForSelector(".timeline");
  assert.match(await text(".timeline"),/任务中转[\s\S]*<test>[\s\S]*tester 已将 train\/small 加入队列/);
  assert.equal(await p.locator('[aria-label="全部来源"]').isVisible(),false);
  await p.click(".filter-options summary");
  await p.waitForSelector('[aria-label="全部来源"]');
  assert.equal(await p.locator('option[value="relay"]').innerText(),"任务中转");
  await fits(390);
  transfers = [transfer,
    {id:8,record:"888888888888888888888888", name:"stage:one", key:"runs/worker/train", stage_title:"训练 · 精调 · 折 3",label:"staging for runs/worker/train to First", step:"relay_stage", source:"store", destination:"one", to:"one", channel:"one", waiting:"transfer",sent:0},
    {id:9,record:"999999999999999999999999", name:"fetch:two", key:"a/very/long/parent/experiment/score", step:"relay_fetch", source:"two", destination:"store",
      to:"two", scanned:500, checked:400, check_total:400, total:12e9, moved:3e9, sent:3e9, confirmed:2e9, speed:30e6, phase:"copying", last:now, clocked:true},
    {id:10,record:"101010101010101010101010", name:"fetch:one", key:"runs/broken", step:"relay_fetch", source:"one", destination:"store", to:"one", phase:"failed", last:now, clocked:true}];
  await p.click('[data-view="transfers"]');
  await p.waitForSelector(".live .transfer.panel");
  await ready();
  const active = p.locator(".live .transfer.panel");
  assert.doesNotMatch(await text("body"),/数据时间/);
  assert.equal(await active.count(),3);
  assert.equal(await p.locator(".transfers details,.transfers pre").count(),0);
  assert.equal(await p.locator(".transfers a.transfer.panel[href^='#job?']").count(),4);
  assert.doesNotMatch(await text(".transfers"),/备份计划|作业 #|secret|archive|总量待定/);
  for (const width of [320,390,768,960,1024,1140,1440]) {
    await fits(width);
    assert.equal(await p.locator(".live .transfer .route:visible").count(),3);
  }
  assert.match(await active.first().innerText(),/store → First[\s\S]*备份[\s\S]*剩余 2 分钟[\s\S]*核对[\s\S]*项\/s[\s\S]*传输[\s\S]*50 B \/ 200 B[\s\S]*1 B\/s/);
  assert.match(await active.nth(1).innerText(),/store → First[\s\S]*训练 · 精调 · 折 3[\s\S]*剩余 —[\s\S]*0 B\/s/);
  assert.match(await active.nth(2).innerText(),/experiment\/score[\s\S]*3 GB \/ 12 GB[\s\S]*30 MB\/s/);
  const bars = active.nth(2).locator(".twin");
  assert.match(await bars.nth(0).innerText(),/核对[\s\S]*400 \/ 400 项/);
  assert.match(await bars.nth(1).innerText(),/传输[\s\S]*3 GB \/ 12 GB/);
  assert.doesNotMatch(await active.nth(1).innerText(),/runs\/worker/);
  assert.equal(await active.nth(1).getAttribute("href"),"#job?job=8&record=888888888888888888888888");
  assert.equal(await active.nth(1).locator('a').count(),0);
  assert.doesNotMatch(await text(".transfers"),/等待传输通道|核对中|传输中/);
  assert.match(await text(".transfers"),/剩余 2 分钟/);
  assert.doesNotMatch(await text(".transfers"),/传输进度|预计完成时间|\d%|当前速度|作业开始时间|上次更新/);
  assert.equal(await p.locator(".transfers pre").count(),0);
  await agePage("transfers",".live .transfer.panel", /剩余 2 分钟/, 4);
  await agePage("transfers",".live .transfer.panel", /剩余 —/, 9);
  await agePage("transfers",".live .transfer.panel", /剩余 —/);
  assert.doesNotMatch(await text(".transfers"),/\[object |undefined|NaN/);
  await fits(320);
  // Direct links to job logs remain usable outside the transfer view.
  await p.evaluate(record => { location.hash = "#job?job=7&record="+record+"&log=1"; }, transfer.record);
  const log=p.locator(".job-log pre");
  await log.waitFor();
  assert.match(await log.innerText(),/transferred <b>50<\/b> bytes/);
  assert.equal(await log.locator("b").count(),0);
  assert.ok(await log.evaluate(el=>el.scrollTop>0));
  await log.evaluate(el=>{el.scrollTop=17});
  transfers[0]={...transfer,log:transfer.log+"\nmore output"};
  await refresh();
  await p.waitForSelector('.job-log pre:text("more output")');
  assert.equal(await log.evaluate(el=>el.scrollTop),17);
  await p.click(".back");
  await p.waitForSelector(".live .transfer.panel .twin");
  assert.equal(await active.count(),3);
  transfers=[];
  history.unshift({id:7,record:"717171717171717171717171",step:transfer.step,to:transfer.to,name:transfer.name,state:"done",started:now-20,ended:now});
  ended = [{...transfer,...history[0],phase:"finished"}];
  await p.waitForSelector(".transfers .live .empty",{timeout:9000});
  await p.waitForSelector(".ended .transfer.panel >> text=200 B / 200 B",{timeout:9000});
  assert.match(await text(".transfers"),/正在传输[\s\S]*暂无正在进行的传输[\s\S]*已结束[\s\S]*用时 20 秒 \/ 剩余 0 秒[\s\S]*200 B \/ 200 B/);
  assert.doesNotMatch(await text(".transfers"),/备份计划|下次最早运行时间|传输历史/);
  assert.equal(await p.locator('.transfers [href^="#jobs"]').count(),0);
  unavailable=true;
  await p.locator(".ended .transfer.panel").first().click();
  await p.locator("#banner").filter({hasText:"无法读取作业记录"}).waitFor();
  unavailable=false;
  await p.click("#banner-act");
  await p.click('[aria-label="查看日志"]');
  await log.waitFor();
  assert.match(await log.innerText(),/job 7/);
  await fits(320);
  await p.click(".back");
  await p.waitForSelector(".ended .transfer.panel");
  ended.push(...Array.from({length:9}, (_, i) => ({...ended[0],id:100+i,ended:now-i-1})));
  const reopen = async () => {
    await p.click('[data-view="overview"]');
    await p.waitForSelector(".overview");
    await p.click('[data-view="transfers"]');
  };
  await reopen();
  await p.waitForSelector(".ended .more");
  assert.equal(await p.locator(".ended .transfer.panel").count(),5);
  await p.click(".ended .more");
  assert.equal(await p.locator(".ended .transfer.panel").count(),10);
  ended=[];
  await reopen();
  await p.waitForSelector(".ended .empty");
  overview = {...summary,queue_ok:false,attention:[{id:"overdue:"+running[0].key,text:"Delayed",more:[]}]};
  await p.click('[data-view="overview"]');
  await p.waitForSelector(".notice");
  assert.match(await text(".overview"),/不可用/);
  assert.match(await text(".mini-transfers"),/暂无正在进行的传输/);
  offline = true;
  await refresh();
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"),/当前显示的是/);
  assert.ok(await p.locator(".notice").count());
  offline = false;
  overview = {...summary, running:[], steps:[], machines:[], soon:[], finish:{tasks:0}, checked:null};
  await p.click("#banner-act");
  await p.waitForSelector("#banner",{state:"hidden"});
  assert.match(await text(".overview"),/暂无运行中的任务/);
  assert.doesNotMatch(await text(".overview"),/NaN|undefined/);
  overview = {...summary,checked:now-3600};
  await refresh();
  await p.waitForSelector(".notice");
  assert.match(await text(".notice"), /已过期/);
  await p.goto("https://test.invalid/ui/#task?key=unknown");
  await p.waitForSelector(".task .empty");
  assert.match(await text(".task"),/未找到该任务/);
  await p.goto("https://test.invalid/ui/#task?key=" + encodeURIComponent(running[0].key));
  await ready();
  assert.match(await text(".task"), /train\/small/);
  await p.clock.install();
  hang = true;
  await refresh();
  await p.waitForFunction(() => document.querySelector("#view").getAttribute("aria-busy") === "true");
  await p.clock.fastForward(24000);
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"), /超时.*当前显示的是/);
  assert.equal(await p.locator("#view").getAttribute("aria-busy"), "false");
  assert.match(await text(".task"), /train\/small/);
  await held?.abort().catch(() => {});
  hang = false;
  deny = "task";
  await refresh();
  await p.locator("#banner").filter({hasText:"重新登录"}).waitFor();
  assert.match(await text("#banner"), /重新登录/);
  assert.equal(await p.title(), "登录已失效");
  assert.doesNotMatch(await text("#view"), /train\/small|diagnostics|最近进展/);
  assert.equal(await p.locator("#updated").count(), 0);
  await p.evaluate(() => { location.hash = "#transfers"; });
  assert.doesNotMatch(await text("#view"), /传输历史|train\/small/);

  // A secondary page reading is subject to the same boundary. The naked
  // gateway 404 is distinct from the structured no-such-task response above.
  bare = true;
  deny = "transfers";
  await p.goto("https://test.invalid/ui/#");
  await p.reload();
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"), /重新登录/);
  assert.equal(await p.title(), "登录已失效");
  assert.doesNotMatch(await text("#view"), /train\/small|传输历史/);
  assert.deepEqual(errors,[]);
  console.log("PASS: overview, filters, navigation, details, transfers, refresh failures, empty queue and responsive layout");
}

(async () => {
  const browser = await (process.argv.includes("--webkit") ? webkit : chromium).launch({executablePath:process.env.TQTEST_BROWSER});
  try { await test(browser); } finally { await browser.close(); }
})().catch(e => { console.error(e); process.exitCode=1; });
