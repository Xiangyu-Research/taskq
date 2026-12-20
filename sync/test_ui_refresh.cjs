// Isolated refresh and cache tests; use no live browser, server, or network.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const timers = new Set(), callbacks = new Map(), nodes = new Map(), requests = [];
function node() {
  return {nodeType: 1, dataset: {}, children: [], attrs: new Map(),
    setAttribute(k, v) { this.attrs.set(k, v); },
    append(...children) { this.children.push(...children); },
    replaceChildren(...children) { this.children = children; },
    addEventListener() {}, querySelector() { return null; }, querySelectorAll() { return []; },
  };
}
const document = {
  hidden: false,
  createElement: node,
  createElementNS: node,
  getElementById(k) { if (!nodes.has(k)) nodes.set(k, node()); return nodes.get(k); },
  addEventListener(k, fn) { callbacks.set(k, fn); },
};
function reply(data, {status = 200, etag = null} = {}) {
  return {status, ok: status >= 200 && status < 300, statusText: status === 200 ? "OK" : "",
    headers: {get: k => ({"Content-Type": "application/json", ETag: etag, Age:"0"})[k] || null},
    json: async () => data};
}
let response;
const context = vm.createContext({
  AbortController, URLSearchParams, document, performance,
  fetch: (url, opts) => { requests.push({url, opts}); return response; },
  setTimeout: fn => { timers.add(fn); return fn; },
  clearTimeout: fn => timers.delete(fn),
});
const code = fs.readFileSync(path.join(__dirname, "ui", "app.js"), "utf8");
const boundary = code.indexOf('  document.querySelector(".skip")');
assert.notEqual(boundary, -1);
vm.runInContext(code.slice(0, boundary) + "  globalThis.fixture = { S, reload };\n})();", context);
const {S, reload} = context.fixture;
const painted = [];
S.view = {name: "overview", minute: null, root: node(), need: () => ["summary"],
  paint(d) { if (d.failPaint) throw new TypeError("fixture rendering failure"); painted.push(d.now); }};
const old = {version:10, now: 1800000000, running: [], soon: [], machines: [], steps: [], attention: []};

async function test() {
  response = Promise.resolve(reply(old, {etag: '"safe"'}));
  await reload();
  assert.equal(S.docs.summary.etag, '"safe"');
  assert.match(nodes.get("reading").textContent, /数据时间.*0 秒前/);
  assert.equal(nodes.has("updated"), false);
  response = Promise.resolve(reply({...old, now: old.now + 300, failPaint: true}, {etag: '"unpaintable"'}));
  await reload();
  assert.equal(S.error.kind, "document");
  assert.equal(requests.at(-1).opts.headers["If-None-Match"], '"safe"');
  assert.equal(S.docs.summary.etag, '"safe"');
  assert.equal(S.docs.summary.now, old.now);
  assert.match(nodes.get("banner-text").textContent, /当前显示的是/);
  assert.deepEqual(painted, [old.now, old.now]);

  let release;
  response = new Promise(resolve => { release = resolve; });
  const before = requests.length;
  const pending = nodes.get("banner-act").onclick();
  await reload();
  callbacks.get("visibilitychange")();
  assert.equal(requests.length, before + 1);
  assert.equal(requests.at(-1).opts.headers["If-None-Match"], undefined, "fetch a full document after a failed draw");
  release(reply({...old, now: old.now + 60}));
  await pending;
  assert.equal(timers.size, 1);
  assert.equal(S.error, null);
  assert.equal(S.docs.summary.now, old.now + 60);

  response = Promise.resolve(reply({error: {kind: "bad_request", text: "Bad fixture link"}}, {status: 400}));
  await reload();
  assert.equal(S.error.kind, "bad_request");
  assert.equal(nodes.get("banner-act").textContent, "打开任务列表");
  assert.equal(timers.size, 0);
  const stopped = requests.length;
  callbacks.get("visibilitychange")();
  assert.equal(requests.length, stopped);
  console.log("PASS: console refresh validates drawn documents, coalesces requests and stops retrying a broken route");
}
test().catch(e => { console.error(e); process.exitCode = 1; });
