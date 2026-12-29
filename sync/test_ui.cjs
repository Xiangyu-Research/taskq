// Run with 'node sync/test_ui.cjs' and Playwright installed. All browser requests stay in the fixture.
const assert = require("node:assert/strict");
const { chromium, webkit } = require("playwright");
const path = require("node:path");
const { execFileSync } = require("node:child_process");
const cases = JSON.parse(execFileSync("python3",[path.join(__dirname,"..","queue","testdata","transfer_cases.py")],{encoding:"utf8"}));
const states = JSON.parse(execFileSync("python3",["-B","-c","import json, sys; sys.path[:0] = [sys.argv[1] + '/queue', sys.argv[1] + '/monitor']; import hubapi; print(json.dumps(hubapi.states()))",
  path.join(__dirname,"..")],{encoding:"utf8"}));
const now = 1800000000;
const base = { version:10, now, checked: now - 30, queue_ok: true, labels: { one: "First", two: "Second" },
  words: ["overdue", "running", "ready", "pending", "dependencies", "failed", "done"].map(w => [w, w]), states };
const running = [
  { key: "train/small", stage_title:"小样本训练", step: "train", exp: "sun", where: "one", word: "running", frac: 0.45, eta: now + 90000 },
  { key: "train/<b>& ?#%例", stage_title:"验证 <b>& ?#%例", step: "train", phase: "Verification", group: "moon", where: "two", word: "running", frac: 0.998, eta: now + 180, since: now - 120, last: now - 60, added:now-2000.9 },
];
const tasks = [...running, ...Array.from({length:205}, (_,i) => ({key:"run/" + i, stage_title:"评分 " + i, step:"score", word:"done"}))];
Object.assign(tasks.at(-1),{word:"ready",where:"one"});
Object.assign(tasks.at(-2),{word:"dependencies",stage_title:"下游评估",target:"two",last_site:"one"});
Object.assign(tasks[2],{title:"raw, step 1/1",stage_title:"验证样本 · <demo>",group:"workspace/jobs/batch-a/",finished:now-90000,added:now-92000,last_site:"one"});
Object.assign(tasks[3],{finished:now-130,ran:120,added:now-300,last_site:"two"});
Object.assign(tasks[4],{finished:now-260,added:now-1000,last_site:"one"});
const staged = [
  {word:"done",stage_title:"拟合 · 折 1",ran:7200,ran_since:null,left:null,last_site:"one",finished:now-5000},
  {word:"running",stage_title:"预测 · 折 1",ran:600,ran_since:now-3000,left:null,eta:now+3600,frac:0.5,where:"two"},
  {word:"dependencies",stage_title:"打分 · 折 1",ran:null,ran_since:null,left:1800},
].map((t,i) => ({...t,key:"chain/s" + (i+1),chain:"chain",stage:i+1,stages:3}));
const flow = {name:"sun",kind:"Experiment",key:running[0].key,total:2,authors:["tester"],counts:{running:1,planned:1},current:["train"],machines:["one"]};
const pipeline = {...flow,nodes:[
  {...running[0],step:"training",own:true,known:true,scope:"source",deps:[],requires:[],origin:"submitted",actor:"tester",
    changes:[{at:now-140000,word:"pending",site:null},{at:now-130000,word:"sending",site:"two"},
      {at:now-129100,word:"ready",site:"two"},{at:now-17500,word:"pending",site:null},
      {at:now-17000,word:"sending",site:"one"},{at:now-16400,word:"running",site:"one"},
      {at:now-10000,word:"overdue",site:"one"},{at:now-9200,word:"back",site:"one"},
      {at:now-8900,word:"pending",site:null},{at:now-5000,word:"sending",site:"one"},
      {at:now-3600,word:"running",site:"one"}],ran:7200,ran_since:now-3600},
  {key:"eval/small",title:"评估",word:"planned",step:"evaluation",own:true,known:true,scope:"each",root:flow.key,deps:[flow.key],requires:[flow.key]},
  {key:"workspace/jobs/suite/report@1",title:"汇总结果",word:"pending",own:false,known:true,deps:["eval/small"]},
]};
const buildJob = {id:41,step:"env_build",name:"build",state:"done",started:now-100,ended:now-10,
  to:"one",envs:["analysis"],record:"123456789012345678901234"};
const summary = { ...base, attention: [], running, machines: running.map(t => ({
  name:t.where, label:base.labels[t.where], count:{running:1,ready:t.where==="one"?1:0,sending:4}, slots:1, running:[t], held:[],
  running_count:1, ready_count:t.where==="one"?1:0, needs_check:false
})), steps:[{step:"train",total:2,count:{running:2}}, {step:"score",total:205,count:{done:203,ready:1,dependencies:1}}],
  recent:[tasks[3],tasks[4]],completions:[0,0,0,0,0,0,0,0,0,1,0,2],
  finish:{tasks:1,unknown:1,over:604800,eta:now+180,state:"unknown",partial:true}, soon:[running[1]], window:86400, done:3,failed:0,
  mains:{running:2,waiting:2,done:203} };
Object.assign(summary.machines[0],{state:"partial",capacity:{open:1,slots:2,free:0},slots:2,open_slots:1,free_slots:0,gpu:{util:72,used:8192,total:16384}});
summary.machines[0].environments=[{name:"analysis",state:"ok"}];
summary.machines[0].drains=[{target:"one/gpu0",why:"fixture maintenance",value:"soft",until:null}];
summary.machines[0].resources = {cpus:32,cpu:23,load:[2,1,1],memory:32*2**30,available:8*2**30,
  gpus:[0,1].map(index => ({index,enabled:index===1,state:index===1?"ok":"drained",name:"Example GPU",used:8192,total:16384,util:72,temperature:63}))};
Object.assign(summary.machines[1],{scheduler:"slurm",jobs:{running:1,queued:1},capacity:{running:1,queued:1},squeue:[["101","test","PENDING","0:00","long","(Priority)"]],
  resources:{user:"myuser",nodes:[{name:"node1",state:"MIXED",cpus:64,cpu_alloc:16,gpus:4,gpu_alloc:1}]},
  worker_stats:[{job:"100",state:"RUNNING",node:"node1",elapsed:7200,left:3600,reason:null,start_eta:null,gpu:null,tasks:[running[1].key],
    gpu_util:81,gpu_used:12288,gpu_total:24576,cpu:50,cpus:8,mem_used:4096,mem_limit:16384,sampled:now-30,
    gate:"fixture held",tasks:[running[1].key],claiming:false,claiming_why:"fixture held"},
    {job:"101",state:"PENDING",node:null,elapsed:null,left:null,reason:"(Priority)",start_eta:now+7200,gpu:null,tasks:[],
    gpu_util:null,gpu_used:null,gpu_total:null,cpu:null,cpus:null,mem_used:null,mem_limit:null,sampled:null}]});
const backups = [{machine:"two",state:"done",success:now-600,next:now+600}];
const transfer = { id:7, record:"777777777777777777777777", source:"store", destination:"one", started:now-600, step:"backup", name:"backup:one", label:"backup of store:/secret to First:/archive", channel:"one", to:"one", state:"running", progress:cases.copying, last:now-2, clocked:true,
  log:"reading files\n".repeat(35) + "transferred <b>50</b> bytes" };

async function test(browser) {
  const p = await browser.newPage();
  p.setDefaultTimeout(4000);
  const errors = [], requests = [];
  let extra = [];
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
    if (hang && filename === "tasks") { held = r; return; }

    if (filename === cachedPage) {
      assert.ok(r.request().headers()["if-none-match"]);
      return r.fulfill({status:304,headers:{Age:String(cachedAge),ETag:r.request().headers()["if-none-match"],...(filename==="transfers" && cachedAge===75?{"X-Taskq-Stale":"1"}:{})}});
    }
    if (filename === "history") {
      const series = Object.fromEntries(Object.entries({hour:60,day:24,week:7,month:31,year:12}).map(([key,n])=>
        [key,Array.from({length:n+1},(_,i)=>[now-(n-i)*3600,204-n+i,3600*(60-n+i)])]));
      const samples = Object.fromEntries(Object.entries(series).map(([key,rows])=>{
        const n=rows.length-1;
        const cpu = {mean:20,values:Array(n).fill(20)}, gpu={mean:50,values:Array.from({length:n},(_,i)=>i%3===0?null:50)};
        const utilization = key === "hour" ? {cpu:{mean:35,values:Array(n).fill(35)},gpu} : undefined;
        return [key,{utilization,machines:[{name:"one",cpu,gpu},{name:"two",cpu:{mean:40,values:Array(n).fill(40)},gpu:{mean:null,values:Array(n).fill(null)}}],
          routes:[{source:"one",destination:"two",bytes:Array(n).fill(3600000)},
            {source:"two",destination:"one",bytes:Array(n).fill(1800000)}]}];
      }));
      const cancelled=[{key:"train/cancelled",added:now-7200,at:now-600,latest:true},
        {key:"train/again",added:now-7000,at:now-700,latest:false},{key:"train/older",added:now-9e6,at:now-8e6,latest:true}];
      const cancelled_counts={hour:0,day:60,week:61,month:61,year:62};
      return r.fulfill({json:{...base,series,samples,incomplete:2,since:now-86400,cancelled,cancelled_counts},headers:{Age:"0"}});
    }
    if (filename === "summary") {
      if (offline) return r.abort();
      // WebKit routing cannot synthesize a 304. It still sends the validator.
      if (browser.browserType() !== webkit && overview === summary && r.request().headers()["if-none-match"] === 'W/"initial"') return r.fulfill({status:304,headers:{Age:"5",ETag:'W/"initial"'}});
      const machine = url.searchParams.get("machine");
      if (machine) return r.fulfill({json:{...overview,machines:overview.machines.map(m => m.name === machine ? {...m,workers:[]} : m)}, headers:{Age:"0"}});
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
        {at:now,site:"one",source:"relay",key:flow.key,stage_title:running[0].stage_title,message:"<test>"},
        {at:now,site:"one",source:"relay",key:"workspace/jobs/suite/report@1",stage_title:"汇总结果",message:"workspace/jobs/suite/report@1 " + "x".repeat(120)},
        {at:now,source:"taskq",key:flow.key,stage_title:running[0].stage_title,kind:"submitted",message:"train/small queued by tester"}]}});
    if (filename === "tasks") return r.fulfill({json:{...base,tasks:[...tasks,...extra]}, headers:{Age:"0",ETag:'W/"tasks"'}});
    assert.equal(filename, "task");
    if (unavailable) return r.fulfill({status:500,json:{error:{kind:"failed",text:"Hub queue unavailable"}}});
    const task = [...tasks,...staged].find(t => t.key === url.searchParams.get("key"));
    if (task?.chain) return r.fulfill({headers:{Age:"0"},json:{...base,task,why:{word:task.word,queued:true,timeline:[]},
      execution:{changes:[],logs:{predict:["case 7"]},added:now-9000},jobs:[],
      pipeline:{has_links:false,nodes:staged.map((t,i) => ({...t,title:t.stage_title,own:true,known:true,...[
        {changes:[{at:now-16500,word:"running",site:"one"},{at:now-9300,word:"done",site:null}],
          schedule:[{at:now-16501,source:"relay",site:"one",message:"First claimed chain/s1 (nice 67)"}]},
        {changes:[{at:now-9000,word:"pending"},{at:now-5000,word:"running",site:"two"},
          {at:now-4400,word:"stopped"},{at:now-3000,word:"running",site:"two"}],
          schedule:[{at:now-7000,control:"queue",kind:"set"},{at:now-6000,control:"queue",kind:"cleared"}]},
        {}
      ][i]}))}}});
    if (task?.word==="dependencies")
      return r.fulfill({headers:{Age:"0"},json:{...base,task,why:{queued:true,state:"free",
        placement:{op:"wait",kind:"workspace",why:{code:"dependencies",items:[{code:"waiting",path:"upstream",done:0,total:1}]}}}}});
    if (url.searchParams.get("key")==="store")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"store",word:"pending"},why:{queued:true,state:"free",places:["two"],
        placement:{op:"wait",kind:"store",why:{code:"store_unknown"},by_site:[]}}}});
    if (url.searchParams.get("key")==="limits")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"limits",word:"pending"},why:{queued:true,state:"free",places:[],
        placement:{op:"wait",kind:"worker",by_site:[["one",{code:"limits",workers:{"a: full; b":[["gpu_mem",16,8],["mem",128,64]]}}]]}}}});
    if (url.searchParams.get("key")==="waiting")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:{key:"waiting",word:"pending"},why:{queued:true,state:"free",places:["one","two"],
        placement:{op:"wait",kind:"mixed",why:null,
          by_site:[["one",{code:"full"}],["two",{code:"unavailable"}]]}}}});
    const coming = {"back-partial":"partial","back-results":"results"}[url.searchParams.get("key")];
    if (coming) {
      const back = {key:url.searchParams.get("key"),stage_title:"回收样本",word:"back",cause:coming,where:"one"};
      return r.fulfill({headers:{Age:"0"},json:{...base,task:back,pipeline:{nodes:[{...back,title:back.stage_title,own:true,known:true}],has_links:false},
        why:{queued:true,state:"claimed",claim:{assigned:"one",since:now-100},places:["one"],timeline:[]}}});
    }
    if (url.searchParams.get("key")==="eval/small")
      return r.fulfill({headers:{Age:"0"},json:{...base,task:null,pipeline,why:{word:"planned",queued:false}}});
    if (!task) return r.fulfill({status:404,json:{error:{kind:"not_found", text:"No such task"}}});
    const detail=url.searchParams.get("detail")==="1";
    const single = {nodes:[{key:task.key,title:task.stage_title,own:true,known:true,word:"done",device:"gpu",
      changes:[{at:now-91000,site:"one",word:"running"},{at:now-90000,site:null,word:"done"}]}],has_links:false};
    return r.fulfill({json:{...base,task,pipeline:task.key===flow.key ? pipeline : task===tasks[2] ? single : null,
      execution:detail?{changes:[{at:now-130,word:"done"},{at:now-250,site:"two",word:"running"}],logs:{train:["latest line"]},added:now-1000,
        schedule:[{at:now-190,source:"relay",site:"two",message:"<test>"}]}:null,jobs:detail?[]:null,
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
      assert.equal(await liveCount(),4);
      const current = await p.locator(selector).first().innerText();
      assert.match(current,expected);
      assert.doesNotMatch(current,/预计完成时间|1 B\/s/);
      return;
    }
    assert.equal(await original.evaluate(n => n.isConnected),true,"the cached row stays mounted");
    assert.match(await original.innerText(),expected);
  }
  const liveCount = () => p.locator(".transfer-table:not(.ended-table) .grid-row:not(.headings)").count();
  const rowsOf = sel => p.locator(sel + " .grid-row:not(.headings)");
  const dialog = p.locator("dialog.detail-dialog");
  const title = () => text("dialog .dialog-bar strong");
  const closeDialog = async () => { await p.keyboard.press("Escape"); await dialog.waitFor({state:"hidden"}); };
  const fits = async width => {
    await p.setViewportSize({width,height:830});
    assert.equal(await p.evaluate(() => document.documentElement.scrollWidth),width,p.url());
  };
  await p.addInitScript(() => localStorage.setItem("taskq.theme","dark"));
  await p.emulateMedia({colorScheme:"light"});
  await p.goto("https://test.invalid/ui/");
  await ready();
  assert.doesNotMatch(await text("body"),/数据时间/);
  await p.waitForSelector(".chart-area polyline");
  assert.deepEqual([...new Set(requests)].sort(), ["history","summary"]);
  assert.equal(await p.locator(".overview .machine-table,.overview .transfer-table").count(),0);
  assert.doesNotMatch(await text(".overview"), /Progress by step/);
  assert.doesNotMatch(await text(".overview"),/即将完成|未完成/);
  assert.equal(await text(".completions .gain"),"+24");
  assert.equal(await p.locator(".completions .chart-values,.panel.cancelled,.metrics").count(),0);
  assert.doesNotMatch(await text(".overview"),/上次有效调度|本期已取消|每小时平均/);
  assert.deepEqual(await p.locator(".machine-plots strong").allInnerTexts(),["GPU","CPU"]);
  assert.deepEqual(await p.locator(".machine-plots .chart-values span").allInnerTexts(),["平均 50%","平均 30%"]);
  assert.equal(await p.locator(".machine-plots polyline.cpu").count(),1);
  assert.match(await p.locator(".traffic-chart .chart-cursor").getAttribute("aria-valuetext"),/123.6 MiB/);
  assert.match(await text(".traffic-list"),/平均带宽[\s\S]*123.6 MiB[\s\S]*1.5 KiB\/s[\s\S]*First → Second[\s\S]*82.4 MiB[\s\S]*1,000 B\/s/);
  await p.click('.traffic-list button[aria-label="Second → First"]');
  assert.match(await p.locator(".traffic-chart .chart-cursor").getAttribute("aria-valuetext"),/41.2 MiB/);
  await p.locator(".traffic-chart .chart-cursor").press("Home");
  assert.match(await p.locator(".traffic-chart .chart-cursor").getAttribute("aria-valuetext"),/0 B$/);
  await p.locator(".traffic-chart .chart-cursor").press("ArrowRight");
  assert.match(await p.locator(".traffic-chart .chart-cursor").getAttribute("aria-valuetext"),/1.7 MiB/);
  await p.click('.chart-controls button:text("GPU 小时")');
  const ranges = {hour:"1 小时",day:"1 天",week:"1 周",month:"1 月",year:"1 年"};
  assert.deepEqual(await p.locator('[aria-label="时间范围"] button').allInnerTexts(),Object.values(ranges));
  for (const [key,n] of Object.entries({hour:60,day:24,year:12,month:31,week:7})) {
    await p.click(`[aria-label="时间范围"] button:text-is("${ranges[key]}")`);
    assert.equal(await p.locator(".completions .chart-area polyline").evaluate(e=>e.points.length),n+1);
    assert.equal(await text(".completions .gain"),"+"+n);
    assert.equal(await text(".machine-plots .cpu-key"),key === "hour" ? "平均 35%" : "平均 30%");
    assert.match(await p.locator(".traffic-chart .chart-cursor").getAttribute("aria-valuetext"),
      new RegExp(Math.round(n*1800000/2**20*10)/10+" MiB"));
    assert.equal(await p.locator(".machine-plots polyline.cpu").first().evaluate(e=>e.points.length),n);
  }
  await p.locator(".completions .chart-cursor").press("Home");
  assert.match(await p.locator(".completions .chart-cursor").getAttribute("aria-valuetext"),/53 GPU 小时/);
  assert.match(await text(".completions"),/2 个任务的运行记录不完整/);
  assert.equal(await p.locator(".overview .section-title a, .overview .disclosure").count(),0);
  assert.equal(await p.locator(".overview h1").count(),0);
  assert.equal(await p.locator(".history,.job-log").count(),0);
  assert.doesNotMatch(await text(".overview"), /Due in|Finish estimate|Queue overview|Completed|\[object /);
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
  const cached = p.waitForResponse(r => r.url().endsWith("/summary") && r.request().headers()["if-none-match"] === 'W/"initial"');
  await refresh();
  assert.equal((await cached).status(),browser.browserType() === webkit ? 200 : 304);
  await ready();
  assert.equal(await p.locator("#banner").isVisible(),false);
  overview = {...summary,failed:2,steps:[...summary.steps,{step:"new",total:3,count:{pending:3}}],mains:{...summary.mains,waiting:5}};
  await p.waitForResponse(r=>r.url().endsWith("/summary") && r.status()===200,{timeout:9000});
  await ready();
  assert.equal(await p.locator(".overview .notice").count(),0,"historical failures alone need no action");
  assert.doesNotMatch(await text(".overview"),/完成趋势|等待分布|看事件|查看全部|全部运行中任务/);
  const failures = n => ({...summary,steps:[...summary.steps,{step:"new",total:n,count:{failed:n}}]});
  const notices = p.locator(".overview .notice"), restore = p.getByRole("button",{name:"恢复已隐藏的提醒"});
  const dismiss = p.getByRole("button",{name:"关闭提醒"});
  overview = failures(1);
  await refresh();
  await notices.filter({hasText:"失败 1 个"}).waitFor();
  assert.match(await dismiss.evaluate(b=>document.getElementById(b.getAttribute("aria-describedby")).textContent),/失败 1 个/);
  await dismiss.press("Enter");
  assert.equal(await notices.count(),0);
  assert.equal(await restore.evaluate(el=>el===document.activeElement),true);
  await p.reload();
  await restore.waitFor();
  assert.equal(await notices.count(),0,"a dismissal survives reload");
  await restore.click();
  assert.equal(await notices.count(),1);
  await dismiss.click();
  overview = failures(2);
  await refresh();
  await notices.filter({hasText:"失败 2 个"}).waitFor();
  assert.equal(await restore.count(),0,"a changed warning resurfaces");
  await dismiss.click();
  overview = summary;
  await refresh();
  await restore.waitFor({state:"detached"});
  overview = {...failures(2),attention:[{id:"one",text:"First warning"},{id:"two",text:"Second warning"}]};
  await refresh();
  await notices.filter({hasText:"First warning"}).waitFor();
  await fits(320);
  await notices.filter({hasText:"First warning"}).getByRole("button").click();
  assert.equal(await notices.count(),2);
  assert.match(await notices.last().innerText(),/失败 2 个/,"a resolved and recurring warning is visible");
  await refresh();
  await ready();
  assert.equal(await notices.count(),2,"only the dismissed alert stays hidden");
  await restore.click();
  await p.locator(".alerts summary").click();
  assert.equal(await notices.last().isVisible(),true);
  overview = summary;
  await refresh();
  await notices.first().waitFor({state:"detached"});
  assert.equal(await notices.count(),0);
  for (const w of [320,390,768,1024,1440]) await fits(w);

  // A task opens over the page it was clicked on, with everything at once.
  assert.equal(await text('[aria-label="时间范围"] [aria-pressed="true"]'),"1 周");
  await p.click('[data-view="tasks"]');
  await p.click('.presets button[aria-label="运行"]');
  await p.locator(".task-row .identity").filter({hasText:"Verification"}).click();
  await dialog.locator("pre").waitFor();
  assert.match(p.url(),/#tasks/);
  assert.equal(await title(), running[1].stage_title);
  const taskText = await text("dialog");
  assert.match(taskText,/Verification[\s\S]*机器[\s\S]*Second[\s\S]*流水线[\s\S]*进度[\s\S]*99%[\s\S]*调度记录[\s\S]*日志/);
  assert.equal(await text("dialog pre"),"latest line");
  assert.doesNotMatch(taskText,/任务标识|调度详情|执行配置|stdout|\[object |undefined|NaN/);
  await dialog.locator(".stage-schedule summary").click();
  assert.match(await text("dialog .stage-schedule ol"),/运行[\s\S]*2 分钟[\s\S]*<test>[\s\S]*已完成/);
  assert.equal(await p.locator("dialog .stage-schedule test,dialog pre em").count(),0);
  await fits(320);
  await p.setViewportSize({width:1280,height:830});
  await p.click('dialog a[href^="#machine?"]');
  await p.waitForFunction(() => document.querySelector("dialog .dialog-bar strong")?.textContent === "Second");
  await closeDialog();

  // Machines: one table, a row opens its details.
  await p.click('[data-view="machines"]');
  await ready();
  await p.waitForSelector(".machine-table");
  assert.equal(await rowsOf(".machine-table").count(),2);
  assert.equal(await rowsOf(".machine-table").first().locator(".cell").nth(3).innerText(),"1");
  assert.match(await text(".machine-table"),/已就绪/);
  assert.doesNotMatch(await text(".machine-table"),/传输中/);
  assert.match(await text(".machine-table"),/机器[\s\S]*状态[\s\S]*容量[\s\S]*First[\s\S]*Second[\s\S]*运行 1 · 排队 1/);
  assert.match(await text(".machine-table"),/部分停用[\s\S]*开放 1 \/ 2 · 空闲 0[\s\S]*72%[\s\S]*8 \/ 16 GiB/);
  for (const width of [320,390,768,1024,1440]) await fits(width);
  const firstRead = p.waitForResponse(r => r.url().includes("summary?machine=one"));
  await rowsOf(".machine-table").first().click();
  await firstRead;
  await dialog.locator("table").first().waitFor();
  assert.equal(await title(),"First");
  assert.match(await text("dialog"),/one\/gpu0 · 完成当前任务后停止/);
  assert.doesNotMatch(await text("dialog"),/fixture maintenance/);
  assert.match(await text("dialog"),/GPU 占用[\s\S]*GPU 0[\s\S]*8 \/ 16 GiB[\s\S]*72%[\s\S]*GPU 1[\s\S]*CPU 与内存[\s\S]*23%[\s\S]*24 \/ 32 GiB[\s\S]*任务[\s\S]*小样本训练/);
  assert.match(await text("dialog"),/GPU 0[\s\S]*未开放[\s\S]*GPU 1[\s\S]*开放[\s\S]*预计剩余/);
  assert.doesNotMatch(await text("dialog"),/机器事件|代码|上次读取/);
  await fits(320);
  await p.setViewportSize({width:1280,height:830});
  await closeDialog();
  await rowsOf(".machine-table").nth(1).click();
  await p.waitForFunction(() => /我的作业/.test(document.querySelector("dialog")?.innerText || ""));
  assert.equal(await title(),"Second");
  const cluster = await text("dialog");
  assert.match(cluster,/我的作业[\s\S]*100[\s\S]*运行中[\s\S]*node1[\s\S]*2 小时[\s\S]*1 小时[\s\S]*101[\s\S]*排队 · 优先级[\s\S]*2 小时后/);
  assert.match(cluster,/资源占用[\s\S]*CPU[\s\S]*内存[\s\S]*显存[\s\S]*GPU 利用率[\s\S]*4 \/ 8 核[\s\S]*4 \/ 16 GiB[\s\S]*12 \/ 24 GiB[\s\S]*81%/);
  assert.match(cluster,/任务[\s\S]*作业[\s\S]*Verification|任务[\s\S]*作业[\s\S]*<b>/);
  assert.match(cluster,/领取[\s\S]*100[\s\S]*暂不领取/);
  assert.equal(await p.locator('dialog span[title="fixture held"]').innerText(),"暂不领取");
  await closeDialog();

  // Tasks: presets only, rows open the same details.
  await p.click('[data-view="tasks"]');
  await p.waitForSelector(".task-row .identity");
  assert.equal(await p.locator("#search,.filter-options,.matches,select").count(),0);
  assert.deepEqual(await p.locator(".task-row.headings button").allTextContents(),["优先级","状态","任务","机器","进度","用时","预计剩余"]);
  assert.deepEqual(await p.locator(".task-row .eta time").allTextContents(),["3 分钟","25 小时"]);
  assert.equal(await p.locator(".task-row .eta time").first().evaluate(e =>
    getComputedStyle(e).color === getComputedStyle(e.closest(".task-row")).color),true);
  await agePage("tasks",".task-row .eta time", /^2 分钟$/);
  await p.click('[aria-label="按此列排序：预计剩余"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[1].stage_title);
  await fits(320);
  assert.match(await p.locator(".task-row .eta").first().innerText(),/^预计剩余\s*[23] 分钟$/);
  await p.setViewportSize({width:1280,height:830});
  await p.click('[aria-label="按此列排序：预计剩余"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[0].stage_title);
  await p.click('.presets [aria-label="已就绪"]');
  assert.equal(await text(".task-row .state"),"等待中 · 已就绪待领取");
  await p.click('.presets [aria-label="等待依赖"]');
  assert.equal(await text(".task-row .state"),"等待中 · 等待依赖");
  assert.equal(await text(".task-row .where a"),"Second");
  await p.locator(".task-row .identity").click();
  await dialog.locator(".explanation").filter({hasText:"upstream"}).waitFor();
  assert.equal(await text("dialog .task-summary a"),"Second");
  assert.equal(await text("dialog .pipeline a.jump"),"Second");
  assert.match(await text("dialog"),/等待依赖/);
  assert.doesNotMatch(await text("dialog"),/待分配|日志/);
  await closeDialog();
  await p.click('.presets [aria-label="运行"]');
  assert.equal(await p.locator(".task-row:not(.headings) .identity").count(),2);
  await p.click('[aria-label="按此列排序：进度"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[0].stage_title);
  await p.click('[aria-label="按此列排序：进度"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[1].stage_title);
  await p.click('.presets [aria-label="已结束"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),"评分 1");
  assert.equal(await p.locator(".task-row .eta").first().innerText(),"—");
  await p.click('.presets [aria-label="全部"]');
  assert.equal(await p.locator(".task-row:not(.headings)").count(),200);
  await p.click(".more");
  assert.equal(await p.locator(".task-row:not(.headings)").count(),207);
  await p.click('.presets [aria-label="已结束"]');
  const singleTask = p.locator(".task-row .identity").filter({hasText:tasks[2].stage_title});
  assert.doesNotMatch(await singleTask.innerText(),/workspace|batch-a/);
  await singleTask.click();
  await p.waitForFunction(t => document.querySelector("dialog .dialog-bar strong")?.textContent === t, tasks[2].stage_title);
  assert.equal(await dialog.locator(".pipeline .grid-row:not(.headings)").count(),1);
  assert.match(await text("dialog .pipeline"),/验证样本 · <demo>[\s\S]*First/);
  assert.match(p.url(),/#tasks/);
  await closeDialog();

  await p.locator(".task-row .identity[aria-label='评分 1']").click();
  await dialog.locator(".pipeline .grid-row.current").waitFor();
  assert.match(await text("dialog .pipeline"),/评分 1[\s\S]*Second[\s\S]*2 分钟/);
  await closeDialog();

  // The stages of one task are one row; its details cover all of them.
  extra = staged;
  await p.goto("https://test.invalid/ui/#tasks?word=all");
  await p.reload();
  const merged = p.locator(".task-row").filter({hasText:"折 1"});
  await merged.waitFor();
  assert.equal(await merged.count(),1);
  assert.match(await merged.innerText(),/运行中[\s\S]*预测 · 折 1[\s\S]*第 2\/3 阶段[\s\S]*Second[\s\S]*50%[\s\S]*3 小时[\s\S]*1 小时 30 分钟/);
  for (const width of [320,390,1280]) await fits(width);
  await p.setViewportSize({width:1280,height:830});
  await merged.locator(".identity").click();
  await dialog.locator(".pipeline .grid-row.current").waitFor();
  assert.equal(await dialog.locator(".pipeline .grid-row:not(.headings)").count(),3);
  assert.match(await text("dialog .task-summary"),/机器\s*Second[\s\S]*阶段\s*2 \/ 3[\s\S]*总用时\s*3 小时[\s\S]*预计剩余\s*1 小时 30 分钟/);
  assert.match(await text("dialog .pipeline"),/拟合[\s\S]*已完成[\s\S]*2 小时[\s\S]*预测[\s\S]*运行中[\s\S]*1 小时[\s\S]*打分[\s\S]*30 分钟/);
  assert.doesNotMatch(await text("dialog"),/事件 · 全部阶段/);
  const schedules = dialog.locator(".pipeline .stage-schedule");
  assert.equal(await schedules.count(),2);
  await schedules.first().locator("summary").click();
  assert.match(await schedules.first().innerText(),/运行 1 段[\s\S]*已领取任务[\s\S]*2 小时[\s\S]*已完成/);
  assert.doesNotMatch(await schedules.first().innerText(),/全局暂停|停止|chain\/s1/);
  await schedules.last().locator("summary").click();
  assert.match(await schedules.last().innerText(),/运行 2 段[\s\S]*等待分配[\s\S]*1 小时 7 分钟[\s\S]*全局队列暂停分配[\s\S]*全局队列恢复分配[\s\S]*10 分钟[\s\S]*已停止[\s\S]*运行/);
  await fits(320);
  await p.setViewportSize({width:1280,height:830});
  await closeDialog();
  extra = [];

  // Old links to a task or machine open it over the list.
  await p.evaluate(key => { location.hash = "task?key="+encodeURIComponent(key); }, flow.key);
  await dialog.locator(".pipeline").waitFor();
  assert.match(p.url(),/#tasks$/);
  const pipe = await text("dialog .pipeline");
  assert.match(pipe,/汇总结果/);
  assert.equal(await dialog.locator('[title*="workspace/jobs/"]').count(),0);
  assert.match(pipe,/步骤[\s\S]*状态[\s\S]*机器[\s\S]*用时[\s\S]*传输[\s\S]*小样本训练[\s\S]*2 台[\s\S]*Second[\s\S]*等待重新分配[\s\S]*First[\s\S]*评估/);
  const stints = dialog.locator(".pipeline .stint");
  assert.equal(await stints.count(),5);
  const step = dialog.locator(".pipeline .grid-row.current");
  assert.equal(await step.locator("time").first().getAttribute("datetime"),new Date((now-130000)*1000).toISOString());
  assert.match(await step.innerText(),/3 小时[\s\S]*53 分钟/);
  assert.match(await text("dialog .task-summary"),/总用时\s*3 小时[\s\S]*传输\s*53 分钟/);
  assert.match(await stints.first().innerText(),/等待 31 小时[\s\S]*0 分钟[\s\S]*15 分钟/);
  assert.match(await stints.nth(2).innerText(),/2 小时[\s\S]*15 分钟/);
  assert.match(await stints.last().innerText(),/1 小时[\s\S]*23 分钟/);
  await fits(320);
  assert.match(await stints.first().innerText(),/用时\s*0 分钟[\s\S]*传输\s*15 分钟/);
  await p.setViewportSize({width:1280,height:830});
  assert.doesNotMatch(await text("dialog"),/第 1 步|下游|上游/);
  await dialog.locator('.pipeline a').filter({hasText:"评估"}).click();
  await p.waitForFunction(() => /评估|eval\/small/.test(document.querySelector("dialog .dialog-bar strong")?.textContent || ""));
  await closeDialog();
  for (const [key,said,other] of [["back-partial","保存部分进度","结果回传"],["back-results","结果回传","保存部分进度"]]) {
    await p.evaluate(k => { location.hash = "task?key=" + k; }, key);
    await dialog.locator(".pipeline").waitFor();
    assert.match(await text("dialog .pipeline"),new RegExp("等待中 · " + said),key);
    assert.match(await text("dialog"),new RegExp("^[\\s\\S]*等待中 · " + said + "[\\s\\S]*流水线"),key);
    assert.doesNotMatch(await text("dialog"),new RegExp(other),key);
    await closeDialog();
  }
  await p.evaluate(() => { location.hash = "task?key=waiting"; });
  await dialog.locator(".explanation").first().waitFor();
  assert.deepEqual(await dialog.locator(".explanation").allTextContents(), ["暂无可用机器。","First · 槽位已满","Second · 本轮无法连接或已关闭"]);
  await closeDialog();
  await p.evaluate(() => { location.hash = "task?key=limits"; });
  await p.waitForSelector('dialog .explanation:text("a: full; b 需要 16 GB 显存，仅有 8")');
  assert.match(await text("dialog .explanation"), /a: full; b 需要 128 MB 内存，仅有 64/);
  await closeDialog();
  await p.evaluate(() => { location.hash = "task?key=store"; });
  await p.waitForSelector('dialog .explanation:text("无法核实存储端的任务结果")');
  await closeDialog();
  await p.evaluate(() => { location.hash = "machine?name=one"; });
  await p.waitForFunction(() => document.querySelector("dialog .dialog-bar strong")?.textContent === "First");
  assert.match(p.url(),/#machines$/);
  await closeDialog();

  await p.evaluate(() => { location.hash = "#activity"; });
  await p.waitForSelector(".timeline");
  assert.doesNotMatch(await p.locator(".timeline").textContent(),/workspace\/jobs\//);
  assert.match(await text(".timeline"),/汇总结果/);
  assert.match(await text(".timeline"),/任务中转[\s\S]*<test>[\s\S]*tester 已将 小样本训练 加入队列/);
  assert.equal(await p.locator('[aria-label="全部来源"]').isVisible(),false);
  await p.click(".filter-options summary");
  await p.waitForSelector('[aria-label="全部来源"]');
  assert.equal(await p.locator('option[value="relay"]').innerText(),"任务中转");
  await fits(390);

  // Transfers: the ongoing table, then the ended one; a row opens its details.
  transfers = [transfer,
    {id:8,record:"888888888888888888888888", name:"stage:one", key:"workspace/jobs/suite/train@1", stage_title:"训练 · 精调 · 折 3",label:"staging for runs/worker/train to First", step:"relay_stage", source:"store", destination:"one", to:"one", channel:"one", state:"running", started:now-60, progress:cases.queued},
    {id:9,record:"999999999999999999999999", name:"fetch:two", key:"a/very/long/parent/experiment/score", step:"relay_fetch", source:"two", destination:"store",
      to:"two", state:"running", started:now-300, progress:cases.handoff},
    {id:10,record:"101010101010101010101010", name:"fetch:one", key:"runs/final", stage_title:"最终样本", step:"relay_fetch", source:"one", destination:"store", to:"one", state:"running", started:now-900, progress:cases.final}];
  await p.setViewportSize({width:1280,height:830});
  await p.click('[data-view="transfers"]');
  await p.waitForSelector(".transfer-table");
  await ready();
  await p.waitForFunction(() => /已结束/.test(document.querySelector(".transfers")?.innerText || ""));
  assert.equal(await liveCount(),4);
  assert.deepEqual(await p.locator(".transfer-table:not(.ended-table) .headings span").allInnerTexts(),["开始","路线与任务","文件","传输","实时速度","剩余时间"]);
  const table = await text(".transfer-table:not(.ended-table)");
  assert.match(await text(".transfers"),/^进行中/);
  assert.match(table,/store → First[\s\S]*核对 40 \/ 40 项[\s\S]*50 B \/ 200 B · 25%[\s\S]*1 B\/s[\s\S]*2 分钟/);
  assert.match(table,/训练 · 精调 · 折 3[\s\S]*正在等待传输通道 · First[\s\S]*待开始[\s\S]*待开始/);
  assert.match(table,/Second → store[\s\S]*500 B \/ 3.9 KiB · 12%[\s\S]*250 B\/s/);
  assert.match(table,/最终样本[\s\S]*最终校验 42 \/ 58 项 · 72%[\s\S]*100 B \/ 100 B/);
  assert.deepEqual(await p.locator(".transfer-table:not(.ended-table) .grid-row:not(.headings)").evaluateAll(rows => rows.map(r => r.querySelectorAll(".meter").length)),[1,0,1,1]);
  assert.doesNotMatch(table,/状态|备份计划|作业 #|secret|archive|\[object |undefined|NaN/);
  assert.equal(await p.locator(".transfers a[href^='#job']").count(),0);
  assert.doesNotMatch(table,/very|experiment|score|runs\/final/);
  assert.equal(await p.locator(".transfers .caution").count(),0);
  await rowsOf(".transfer-table").filter({hasText:"训练 · 精调"}).click();
  assert.equal(await dialog.locator("a.identity").innerText(),"训练 · 精调 · 折 3");
  assert.equal(await dialog.locator("a.identity").getAttribute("href"),"#task?key=workspace%2Fjobs%2Fsuite%2Ftrain%401");
  assert.doesNotMatch(await text("dialog"),/workspace\/jobs/);
  assert.equal(await p.locator('[title*="workspace/jobs/"]').count(),0);
  await closeDialog();
  for (const width of [320,390,768,1024,1440]) await fits(width);
  await p.setViewportSize({width:320,height:830});
  assert.match(await text(".transfer-table:not(.ended-table)"),/store → First[\s\S]*传输[\s\S]*50 B \/ 200 B · 25%[\s\S]*实时速度[\s\S]*1 B\/s/);
  assert.equal(await p.locator(".transfer-table .lead .note").first().isVisible(),true,"wait reasons stay visible on a phone");
  await p.setViewportSize({width:1280,height:830});
  await agePage("transfers",".transfer-table", /2 分钟/, 4);
  await agePage("transfers",".transfer-table", /—/, 9);
  await agePage("transfers",".transfer-table", /—/);
  await rowsOf(".transfer-table").first().focus();
  await p.keyboard.press("Enter");
  await dialog.waitFor();
  assert.equal(await title(),"store → First");
  assert.match(await text("dialog"),/传输\s*50 B \/ 200 B[\s\S]*文件\s*核对 40 \/ 40 项[\s\S]*开始/);
  assert.doesNotMatch(await text("dialog"),/已传出|已确认接收|结束|未记录/,"rows with nothing to say are left out");
  assert.equal(await p.locator("dialog pre").count(),0);
  await agePage("transfers","dialog",/6 秒前/,4);
  await agePage("transfers","dialog",/实时速度\s*—/,9);
  await closeDialog();
  await rowsOf(".transfer-table").filter({hasText:"最终样本"}).click();
  assert.match(await text("dialog"),/最终校验 42 \/ 58 项/);
  transfers[3] = {...transfers[3],progress:{...cases.final,files:{...cases.final.files,n:50}}};
  await refresh();
  await p.waitForFunction(() => /最终校验 50 \/ 58 项/.test(document.querySelector("dialog")?.innerText || ""),null,{timeout:9000});
  await closeDialog();
  const finished = {...transfer,state:"done",ended:now,progress:cases.published};
  const leaving = transfers.slice(1).map(x => ({...x,state:"done",ended:now}));
  transfers=[];
  await p.waitForFunction(() => /确认结果中/.test(document.querySelector(".transfers")?.innerText || ""),null,{timeout:9000});
  assert.doesNotMatch(await text(".transfer-table:not(.ended-table)"),/1 B\/s|25%/);
  ended = [finished,...leaving];
  await p.waitForFunction(() => !/确认结果中/.test(document.querySelector(".transfers")?.innerText || "") &&
    /暂无正在进行的传输[\s\S]*已结束[\s\S]*已发布/.test(document.querySelector(".transfers")?.innerText || ""),null,{timeout:9000});
  ended = [finished];
  assert.deepEqual(await p.locator(".ended-table .headings span").allInnerTexts(),["开始","结果","路线与任务","文件摘要","数据量","总用时"]);
  assert.equal(await p.locator(".ended-table .meter").count(),0);
  ended.push(...Array.from({length:9}, (_, i) => ({...finished,id:100+i,ended:now-i-1,progress:i % 2 ? cases.partial : cases.copying})));
  const reopen = async () => {
    await p.click('[data-view="overview"]');
    await p.waitForSelector(".overview");
    await p.click('[data-view="transfers"]');
  };
  await reopen();
  await p.waitForSelector(".transfers .more");
  assert.equal(await rowsOf(".ended-table").count(),5);
  assert.match(await text(".ended-table"),/部分回收[\s\S]*正常结束/);
  await p.click(".transfers .more");
  assert.equal(await rowsOf(".ended-table").count(),10);
  ended=[];
  await reopen();
  await p.waitForFunction(() => /暂无已结束的传输/.test(document.querySelector(".transfers")?.innerText || ""));
  overview = {...summary,queue_ok:false,attention:[{id:"overdue:"+running[0].key,text:"Delayed",more:[]}]};
  await p.click('[data-view="overview"]');
  await p.waitForSelector(".notice");
  assert.match(await text(".overview"),/不可用/);
  await p.waitForSelector(".completions .chart-area");
  offline = true;
  await refresh();
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"),/当前显示的是/);
  assert.ok(await p.locator(".notice").count());
  offline = false;
  overview = {...summary, running:[], steps:[], machines:[], soon:[], finish:{tasks:0,state:"done",partial:false}, checked:null};
  await p.click("#banner-act");
  await p.waitForSelector("#banner",{state:"hidden"});
  assert.equal(await p.locator(".metrics,.overview .notice").count(),0);
  assert.doesNotMatch(await text(".overview"),/NaN|undefined/);
  overview = {...summary,checked:now-3600};
  await refresh();
  await p.waitForSelector(".notice");
  assert.match(await text(".notice"), /已过期/);
  await p.goto("https://test.invalid/ui/#task?key=unknown");
  // The loading placeholder uses .empty too. Wait for the missing-task response.
  await p.locator("dialog .empty").filter({hasText:/No such task|未找到/}).waitFor();
  assert.match(await text("dialog"),/No such task|未找到/);
  await p.goto("https://test.invalid/ui/#tasks");
  await ready();
  assert.match(await text(".tasks"), /小样本训练/);
  await p.clock.install();
  hang = true;
  await refresh();
  await p.waitForFunction(() => document.querySelector("#view").getAttribute("aria-busy") === "true");
  await p.clock.fastForward(24000);
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"), /超时.*当前显示的是/);
  assert.equal(await p.locator("#view").getAttribute("aria-busy"), "false");
  assert.match(await text(".tasks"), /小样本训练/);
  await held?.abort().catch(() => {});
  hang = false;
  deny = "tasks";
  await refresh();
  await p.locator("#banner").filter({hasText:"重新登录"}).waitFor();
  assert.match(await text("#banner"), /重新登录/);
  assert.equal(await p.title(), "登录已失效");
  assert.doesNotMatch(await text("#view"), /小样本训练|diagnostics|最近进展/);
  assert.equal(await p.locator("#updated").count(), 0);
  await p.evaluate(() => { location.hash = "#transfers"; });
  assert.doesNotMatch(await text("#view"), /传输历史|小样本训练/);

  // A secondary page reading is subject to the same boundary. The naked
  // gateway 404 is distinct from the structured no-such-task response above.
  bare = true;
  deny = "history";
  await p.goto("https://test.invalid/ui/#");
  await p.reload();
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"), /重新登录/);
  assert.equal(await p.title(), "登录已失效");
  assert.doesNotMatch(await text("#view"), /小样本训练|传输历史/);
  assert.deepEqual(errors,[]);
  console.log("PASS: overview, task, machine and transfer tables with their details over the page, refresh failures, empty queue and responsive layout");
}

(async () => {
  const browser = await (process.argv.includes("--webkit") ? webkit : chromium).launch({executablePath:process.env.TQTEST_BROWSER});
  try { await test(browser); } finally { await browser.close(); }
})().catch(e => { console.error(e); process.exitCode=1; });
