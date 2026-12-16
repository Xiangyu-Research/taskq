// Run with 'node sync/test_ui.cjs' and Playwright installed. All browser requests stay in the fixture.
const assert = require("node:assert/strict");
const { chromium, webkit } = require("playwright");
const path = require("node:path");
const now = 1800000000;
const base = { version: 6, now, checked: now - 30, queue_ok: true, labels: { one: "First", two: "Second" },
  words: ["overdue", "running", "ready", "failed", "pending", "done"].map(w => [w, w]) };
const running = [
  { key: "train/small", step: "train", exp: "sun", where: "one", word: "running", frac: 0.45, eta: now + 90000 },
  { key: "train/<b>& ?#%例", step: "train", phase: "Verification", exp: "moon", where: "two", word: "running", frac: 0.998, eta: now + 180 },
];
const tasks = [...running, ...Array.from({length:205}, (_,i) => ({key:"run/" + i, step:"score", word:"done"}))];
const summary = { ...base, attention: [], machines: running.map(t => ({
  name:t.where, label:base.labels[t.where], count:{running:1}, slots:1, running:[t], held:[]
})), steps:[{step:"train",total:2,count:{running:2}}, {step:"score",total:205,count:{done:205}}],
  finish:{tasks:1,unknown:1,over:604800,eta:now+180}, soon:[running[1]], window:86400, done:3,failed:0 };
const transfer = { id:7, step:"backup", name:"backup:one", channel:"one", to:"one", total:200, moved:50, sent:650, batches:3, speed:0 };

async function test(browser) {
  const p = await browser.newPage();
  p.setDefaultTimeout(4000);
  const errors = [], requests = [];
  p.on("pageerror", e => errors.push(e.message));
  p.on("console", msg => { if (msg.type() === "error" && !msg.text().includes("Failed to load resource")) errors.push(msg.text()); });
  let overview = summary, offline = false, transfers = [transfer];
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
    requests.push(filename);
    if (filename === "summary") return offline ? r.abort() : r.fulfill({json:overview});
    if (filename === "transfers") return r.fulfill({json:{...base,transfers}});
    if (filename === "tasks") return r.fulfill({json:{...base,tasks}});
    assert.equal(filename, "task");
    const task = tasks.find(t => t.key === url.searchParams.get("key"));
    if (!task) return r.fulfill({status:404,json:{error:{kind:"not_found", text:"No such task"}}});
    return r.fulfill({json:{...base,task,why:{next:"Look at progress"},page:"<em>diagnostics</em>"}});
  });

  const text = selector => p.locator(selector).innerText();
  const ready = () => p.waitForSelector('#view[aria-busy="false"]');
  const fits = async width => {
    await p.setViewportSize({width,height:830});
    assert.equal(await p.evaluate(() => document.documentElement.scrollWidth),width,p.url());
  };
  await p.goto("https://test.invalid/ui/");
  await ready();
  await p.waitForSelector(".mini");
  assert.deepEqual(requests.sort(), ["summary","transfers"]);
  assert.match(await text(".mini"), /First/);
  assert.doesNotMatch(await text(".overview"), /Progress by step/);
  assert.match(await text(".running"), /Verification/);
  assert.match(await text(".mini"), /Batch 4[\s\S]*25%[\s\S]*650 B/);
  assert.match(await text(".forecast"), /1 not yet estimated/);
  assert.equal(await p.locator(".running .identity").first().getAttribute("aria-label"), running[1].key);
  for (const w of [320,390,768,1024,1440]) await fits(w);
  await p.click(".running button");
  assert.equal(await p.locator(".running .identity").count(),1);
  await p.click(".running .identity");
  assert.equal(await text(".detail h2"), running[1].key);
  assert.match(await text(".hint"),/Look at progress/);
  await p.click(".diagnostics summary");
  assert.equal(await text("pre"),"<em>diagnostics</em>");
  await fits(320);
  await p.click(".task > .jump");
  await p.click(".machine:nth-of-type(2) > a");
  await p.waitForSelector(".task-row .identity");
  assert.equal(await p.locator(".task-row .identity").count(),1);
  await p.click(".matches button");
  await p.keyboard.press("/");
  assert.equal(await p.evaluate(() => document.activeElement.id),"search");
  await p.click('.chips [aria-label="running"]');
  assert.equal(await p.locator(".task-row .identity").count(),2);
  await p.selectOption('[aria-label="Sort by"]',"frac");
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[0].key);
  await fits(1280);
  await p.click('[aria-label="Sort by Progress"]');
  assert.equal(await p.locator(".task-row .identity").first().getAttribute("aria-label"),running[1].key);
  await p.click(".matches button");
  await p.fill("#search","moon train");
  assert.equal(await p.locator(".task-row .identity").count(),1);
  await p.click(".task-row .identity");
  await p.waitForSelector(".detail");
  await p.goBack();
  await p.waitForSelector("#search");
  assert.equal(await p.inputValue("#search"),"moon train");
  await p.fill("#search","missing");
  assert.match(await text(".results"),/No matching/);
  await p.click(".matches button");
  assert.equal(await p.locator('[aria-label="All steps"]').count(),0);
  await p.fill("#search","score");
  await p.click(".more");
  assert.equal(await p.locator(".task-row .identity").count(),205);
  await p.click(".task-row:last-child .identity");
  await p.waitForSelector(".detail");
  await p.click(".task > .jump");
  await p.waitForSelector("#search");
  assert.equal(await p.locator(".task-row .identity").count(),205);
  assert.ok(await p.evaluate(() => window.scrollY > 1000));
  await fits(390);
  transfers = [transfer, {id:8, name:"stage:one", step:"relay_stage", to:"one", channel:"one", waiting:"transfer",sent:0}];
  await p.click('[data-view="transfers"]');
  await p.waitForSelector(".transfer.panel");
  assert.equal(await p.locator(".command").filter({hasText:"taskq jobs log 7"}).count(),1);
  assert.match(await text(".transfers"),/Waiting for transfer channel · #7 backup/);
  await fits(320);
  transfers = [];
  overview = {...summary,queue_ok:false,attention:[{id:"overdue:"+running[0].key,text:"Delayed",more:[]}]};
  await p.click('[data-view="overview"]');
  await p.waitForSelector(".notice");
  assert.match(await text(".overview"),/unavailable/);
  assert.match(await text(".mini-transfers"),/No active/);
  offline = true;
  await p.click(".refresh");
  await p.waitForSelector("#banner");
  assert.match(await text("#banner"),/Showing/);
  assert.ok(await p.locator(".notice").count());
  offline = false;
  overview = {...summary, steps:[], machines:[], soon:[], finish:{tasks:0}, checked:null};
  await p.click("#banner-act");
  await p.waitForSelector("#banner",{state:"hidden"});
  assert.match(await text(".overview"),/No tasks running/);
  assert.doesNotMatch(await text(".overview"),/NaN|undefined/);
  overview = {...summary,checked:now-3600};
  await p.click(".refresh");
  await p.waitForSelector(".notice");
  assert.match(await text(".notice"), /out of date/);
  await p.click("#theme");
  assert.equal(await p.evaluate(() => document.documentElement.dataset.theme),"dark");
  await p.goto("https://test.invalid/ui/#task?key=unknown");
  await p.waitForSelector(".task .empty");
  assert.match(await text(".task"),/No such task/);
  assert.deepEqual(errors,[]);
  console.log("PASS: overview, filters, navigation, details, transfers, refresh failures, empty queue and responsive layout");
}

(async () => {
  const browser = await (process.argv.includes("--webkit") ? webkit : chromium).launch({executablePath:process.env.TQTEST_BROWSER});
  try { await test(browser); } finally { await browser.close(); }
})().catch(e => { console.error(e); process.exitCode=1; });
