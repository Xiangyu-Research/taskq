"use strict";
(() => {
  const API = "api/v6/", SPEAKS = 6, EVERY = 60000, PAGE = 200;
  const SHAPE = {running: "run", sending: "move", back: "move", overdue: "warning", held: "held", ready: "idle", pending: "idle",
    not_queued: "idle", stopped: "off", missing: "serious", bad: "serious", failed: "critical", done: "good"};
  const $ = id => document.getElementById(id);
  const legend = {words: {}, order: [], labels: {}};
  const S = {view: null, docs: {}, error: null, timer: null, seq: 0, missed: false, scroll: {}};

  function h(tag, props, ...kids) {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(props || {})) {
      if (v == null || v === false) continue;
      if (k === "class") e.className = v;
      else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
      else e.setAttribute(k, v === true ? "" : v);
    }
    for (const c of kids.flat(Infinity)) if (c != null && c !== false && c !== "") e.append(c.nodeType ? c : String(c));
    return e;
  }

  const keyText = key => key.split(/(?<=\/|_(?!_))/).flatMap((p, i) => i ? [h("wbr"), p] : [p]);
  const pad = n => String(n).padStart(2, "0");
  function when(t, now) {
    const d = new Date(t * 1000), n = new Date(now * 1000), hm = pad(d.getHours()) + ":" + pad(d.getMinutes());
    return d.toDateString() === n.toDateString() ? hm : pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + " " + hm;
  }
  function full(t) {
    const d = new Date(t * 1000);
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }
  function span(sec) {
    const m = Math.round(Math.max(0, sec) / 60);
    if (m < 1) return "<1 min";
    if (m < 60) return m + " min";
    const hr = Math.floor(m / 60);
    return hr < 48 ? hr + "h" + (m % 60 ? " " + m % 60 + "m" : "") : Math.round(hr / 24) + " days";
  }
  const time = (t, now) => h("time", {datetime: new Date(t * 1000).toISOString(), title: full(t)}, when(t, now));
  const pct = f => Math.floor(f * 1000 + 1e-8) / 10 + "%";
  const label = m => m == null ? "" : legend.labels[m] || m;
  const said = w => legend.words[w] || w;
  const state = (w, text) => h("span", {class: "state " + (SHAPE[w] || "idle")}, text || said(w));
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many || one + "s"}`;
  function meter(frac) {
    const m = h("span", {class: "meter", "aria-hidden": "true"}), i = m.appendChild(h("i"));
    i.style.width = Math.max(0, Math.min(1, frac || 0)) * 100 + "%";
    return m;
  }
  function link(path, params) {
    const q = new URLSearchParams(Object.entries(params || {}).filter(([, v]) => v != null && v !== ""));
    return "#" + path + (q.toString() ? "?" + q : "");
  }
  const taskLink = key => link("task", {key});
  class Refused extends Error {
    constructor(kind, text) {
      super(text);
      this.kind = kind;
    }
  }

  async function get(name, params) {
    const q = params ? new URLSearchParams(params).toString() : "";
    let r, o = null;
    try {
      r = await fetch(API + name + (q ? "?" + q : ""), {headers: {Accept: "application/json"}, cache: "no-store", credentials: "same-origin", redirect: "manual"});
    } catch (e) {
      throw new Refused("offline", "the hub cannot be reached");
    }
    if (r.type === "opaqueredirect" || r.status === 401 || r.status === 403) throw new Refused("signed_out", "the sign-in has ended");
    if ((r.headers.get("Content-Type") || "").startsWith("application/json")) {
      try {
        o = await r.json();
      } catch (e) {
        o = null;
      }
    }
    if (o && o.error) throw new Refused(o.error.kind, o.error.text);
    if (!r.ok || !o) throw new Refused("failed", `the hub answered ${r.status}${r.statusText ? " " + r.statusText : ""}`);
    const v = name ? o.version : o.api;
    if (v !== SPEAKS) throw new Refused("version", `the hub speaks API ${v} and this page API ${SPEAKS}`);
    o.age = Number(r.headers.get("Age") || 0);
    return o;
  }

  function learn(d) {
    if (d.words) {
      legend.words = Object.fromEntries(d.words);
      legend.order = d.words.map(w => w[0]);
    }
    if (d.labels) legend.labels = d.labels;
  }

  // Keep the console self-contained under the Hub's content security policy.
  const paths = {
    overview: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
    tasks: "M9 6h12M9 12h12M9 18h12M3 6l1 1 2-2M3 12l1 1 2-2M3 18l1 1 2-2",
    transfers: "M3 7h17l-4-4M21 17H4l4 4",
    search: "M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 0 1 15 0ZM16 16l5 5",
    moon: "M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10Z",
    sun: "M16 12a4 4 0 1 1-8 0 4 4 0 0 1 8 0ZM12 2v2m0 16v2M2 12h2m16 0h2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1",
    refresh: "M20 10a8 8 0 0 0-14-4L3 9m0-6v6h6M4 14a8 8 0 0 0 14 4l3-3m0 6v-6h-6",
    play: "M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0ZM10 8.5v7l5.5-3.5Z",
    clock: "M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0ZM12 7v5l3 2",
    calendar: "M5 5h14q2 0 2 2v12q0 2-2 2H5q-2 0-2-2V7q0-2 2-2ZM8 3v4m8-4v4M3 10h18m-13 5 2.5 2.5L16 13",
    check: "M4 12l5 5L20 6",
    arrow: "M4 12h16m-6-6 6 6-6 6",
    right: "m9 6 6 6-6 6",
    back: "M20 12H4m6-6-6 6 6 6",
    server: "M3 4h18v6H3zM3 14h18v6H3zM7 7h.1M7 17h.1",
    cluster: "M8 3h8v5H8zM2 16h7v5H2zM15 16h7v5h-7zM12 8v4m-6 4v-4h12v4",
    alert: "M12 3 2 21h20ZM12 9v5m0 3v.2",
    copy: "M8 8h12v13H8zM4 16V3h12",
    sort: "M8 5v14m-4-4 4 4 4-4M16 19V5m-4 4 4-4 4 4",
  };
  function icon(name, size = 17) {
    const ns = "http://www.w3.org/2000/svg", svg = document.createElementNS(ns, "svg");
    for (const [k, v] of Object.entries({viewBox:"0 0 24 24", width:size, height:size, "aria-hidden":true, class:"icon"})) svg.setAttribute(k, v);
    const path = document.createElementNS(ns, "path");
    path.setAttribute("d", paths[name]);
    svg.append(path);
    return svg;
  }

  const btn = (cls, text, onclick) => h("button", {type:"button", class:cls, onclick}, text);
  const fmt = n => n.toLocaleString("en-US");
  const count = n => h("span", {class:"badge"}, fmt(n));
  const jump = (href, text) => h("a", {class:"jump", href}, text, icon("arrow", 15));
  const active = ["running", "overdue"], waiting = ["ready", "pending", "not_queued"];
  const taskList = (words, extra) => link("tasks", {word:words.join(",") || "all", ...extra});
  const day = t => new Date(t * 1000).toLocaleDateString("en-US", {day:"numeric", month:"short"});

  function pageTitle(title, d, status) {
    const refresh = btn("icon-btn refresh", icon("refresh"), () => reload());
    refresh.title = "Refresh now · Automatic refresh every minute";
    refresh.setAttribute("aria-label", "Refresh now");
    const checked = "checked" in d ? d.checked : d.now;
    return h("div", {class:"page-title"}, h("h1", null, title), status,
      h("div", {class:"stamp muted"}, checked ? [d.checked ? "Last pass " : "Updated ", time(checked, d.now), d.age >= 60 ? " · Cached " + span(d.age) + " ago" : ""] : "No pass yet", refresh));
  }

  function notice(text, action) {
    return h("div", {class:"notice"}, icon("alert"), h("div", null, text), action);
  }
  function identity(t) {
    const i = t.key.indexOf("/");
    const split = i > 0 && t.key.length > 32;
    const sub = [t.phase || t.title || t.step, t.exp, split ? t.key.slice(i + 1) : null].filter(Boolean);
    return h("a", {class:"identity", href:taskLink(t.key), title:t.key, "aria-label":t.key},
      h("strong", null, split ? t.key.slice(0, i) : t.key), h("small", null, sub.join(" · ")));
  }

  function progress(t, now) {
    if (t.word === "done") return h("span", {class:"positive"}, icon("check", 14), "100%");
    if (t.frac == null) return h("span", {class:"muted"}, t.since && active.includes(t.word) ? span(now - t.since) + " elapsed" : "—");
    return h("div", {class:"line", title:t.total ? `${t.epochs} / ${t.total}` : null}, meter(t.frac), pct(t.frac));
  }
  function eta(t, now) {
    if (t.word === "overdue") return state(t.word);
    if (!t.eta || t.eta <= now) return h("span", {class:"muted"}, "—");
    return h("span", {class:"estimate"}, time(t.eta, now), h("small", null,
      "in " + span(t.eta - now)));
  }

  function choice(title, options, value, change) {
    return h("select", {"aria-label":title, onchange:e => change(e.target.value)},
      options.map(([v, text]) => h("option", {value:v, selected:v === value}, text)));
  }

  function copyButton(value, text) {
    const copy = btn("secondary", [icon("copy", 15), text], async () => {
      try {
        await navigator.clipboard.writeText(value);
        copy.textContent = "Copied";
      } catch {
        copy.textContent = "Copy failed";
      }
      setTimeout(() => copy.replaceChildren(icon("copy", 15), text), 1500);
    });
    return copy;
  }

  // ---------------- overview ----------------
  function totals(d) {
    const sums = {all:0};
    for (const s of d.steps) {
      sums.all += s.total;
      for (const [w,n] of Object.entries(s.count)) sums[w] = (sums[w] || 0) + n;
    }
    return sums;
  }

  function metrics(d, n) {
    const sum = words => words.reduce((a,w) => a + (n[w] || 0), 0);
    const done = n.done || 0, f = d.finish;
    const ring = h("span", {class:"ring"}, h("b", null, n.all ? pct(done / n.all) : "—"));
    ring.style.setProperty("--done", (done / (n.all || 1)) * 360 + "deg");
    const metric = (name, tone, title, value, text, href) => h("a", {class:"metric " + tone, href},
      h("span", {class:"metric-name"}, icon(name, 18), title), h("strong", null, value), h("small", null, text));
    const estimate = !d.queue_ok ? "Unknown" : f.eta ? day(f.eta) : f.unknown || f.tasks ? "Unknown" : f.stuck ? "Blocked" : "Complete";
    const reason = [
      f.tasks ? `${fmt(f.tasks)} tasks in the forecast` : "",
      f.unknown ? `${f.unknown} not yet estimated` : "",
      f.stuck ? `${f.stuck} blocked` : "",
    ].filter(Boolean).join(" · ");
    const hours = Math.round(d.window / 3600);
    const outstanding = legend.order.filter(w => w !== "done" && n[w]);
    return h("section", {class:"panel metrics", "aria-label":"Queue totals"},
      h("a", {class:"completion", href:taskList([])}, ring,
        h("div", null, h("span", {class:"metric-name"}, "Completed"),
          h("strong", null, fmt(done), h("span", {class:"denom"}, " / " + fmt(n.all))),
          h("small", null, h("b", {class:"positive"}, "+" + fmt(d.done)), " in the last " + hours + "h"))),
      metric("play", "teal", "Running", fmt(sum(active)), `${d.soon.length} due in ${hours}h`, taskList(active)),
      metric("clock", "gold", "Waiting", fmt(sum(waiting)), `${n.ready || 0} ready to start`, taskList(waiting)),
      h("a", {class:"metric purple", href:taskList(outstanding), title:reason},
        h("span", {class:"metric-name"}, icon("calendar",18), "Est. finish"),
        h("strong", null, estimate),
        h("small", null, !d.queue_ok ? "Queue unavailable" : f.eta ? [span(f.eta - d.now), " · ", plural(f.tasks, "task")] : f.tasks ? "No recent activity" : f.unknown ? "No history yet" : f.stuck ? "Check blocked tasks" : "Queue cleared")));
  }

  function attention(d, n) {
    const blocked = ["failed","bad","missing","stopped"].filter(w => n[w]);
    const machineIssues = d.machines.filter(m => m.paused || m.stale || m.held.length);
    const issues = d.attention.map(a => {
      const key = /^(?:idle|overdue):(.+)$/.exec(a.id)?.[1];
      return notice([key ? h("a", {href:taskLink(key)}, a.text) : a.text,
        a.since ? h("span", {class:"muted"}, " · Since ", time(a.since, d.now)) : null]);
    });
    if (d.checked && d.now + d.age - d.checked > 900) issues.unshift(notice("Last scheduling pass was " + span(d.now + d.age - d.checked) + " ago. These readings may be out of date."));
    if (!d.queue_ok) issues.unshift(notice("Hub queue unavailable. Task counts may be incomplete."));
    if (blocked.length || d.failed) {
      const facts = blocked.map(w => `${n[w]} ${said(w)}`);
      if (d.failed) facts.push(`${d.failed} failed in the last ${d.window / 3600}h`);
      issues.push(notice(facts.join(" · "), blocked.length && jump(taskList(blocked), "Review tasks")));
    }
    if (!issues.length && machineIssues.length) issues.push(notice("Check machines · " + machineIssues.map(m => m.label).join(", ")));
    return issues;
  }

  function machines(d) {
    return h("section", {class:"panel machines"},
      h("div", {class:"section-title"}, h("h2", null, "Machines"), count(d.machines.length)),
      d.machines.length ? d.machines.map(m => {
        const run = m.running.length, warn = m.stale || m.paused;
        const status = m.stale ? "Stale" : m.paused ? "Paused" : run ? "Running" : "Idle";
        const detail = m.jobs ? `${plural(m.jobs.running, "job")} · ${m.jobs.queued} queued` :
          m.slots != null ? `${Math.max(0, m.slots-run)} of ${m.slots} slots free` : "No slot count";
        const extras = ["ready","sending","back"].filter(w => m.count[w]).map(w => `${m.count[w]} ${said(w)}`);
        return h("article", {class:"machine"},
          h("a", {href:taskList([], {machine:m.name}), title:m.read ? "Last read " + full(m.read) : "No report yet"},
            h("span", {class:"device"}, icon(m.jobs ? "cluster" : "server", 20)),
            h("div", null, h("strong", null, m.label), h("small", null, detail)),
            h("span", {class:"activity"}, h("span", {class:"signal " + (warn ? "warn" : run ? "on" : "")}, warn ? status : run ? run + " running" : "Idle"),
              h("small", null, extras.join(" · "))), icon("right", 15)),
          m.paused ? h("p", {class:"caution"}, m.paused) : null,
          m.stale ? h("p", {class:"caution"}, m.read ? ["Last seen ", time(m.read, d.now)] : "No report yet") : null,
          m.held.map(t => h("p", {class:"caution"}, "Held · ", h("a", {href:taskLink(t.key)}, t.key), " · ", t.why)));
      }) : empty("No machines configured"));
  }

  const empty = text => h("p", {class:"empty muted"}, text);
  function Overview() {
    const root = h("div", {class:"overview"});
    const transfers = h("section", {class:"panel mini-transfers"});
    const running = h("section", {class:"panel running"});
    let soon = false, doc;
    function runs() {
      const all = doc.machines.flatMap(m => m.running).sort((a,b) => compare(a.eta,b.eta));
      const rows = soon ? doc.soon : all;
      const toggle = btn("chip", [icon("clock", 14), "Due in " + doc.window / 3600 + "h"], () => {
        soon = !soon;
        runs();
        running.querySelector("button").focus({preventScroll:true});
      });
      toggle.setAttribute("aria-pressed", String(soon));
      running.replaceChildren(h("div", {class:"section-title"}, h("h2", null, "Running tasks"), count(rows.length),
        h("div", {class:"actions"}, toggle, jump(taskList(active), "View all"))),
        rows.length ? h("div", {class:"run-list"},
          h("div", {class:"run-row headings"}, h("span", null,"Task"), h("span", null,"Machine"), h("span", null,"Progress"), h("span", null,"Stage ETA ↓")),
          rows.slice(0, soon ? rows.length : 12).map(t => h("div", {class:"run-row"}, identity(t), h("span", {class:"where"}, label(t.where)),
            progress(t, doc.now), eta(t, doc.now), icon("right",15))),
          !soon && rows.length > 12 ? jump(taskList(active,{sort:"eta"}), "All running tasks") : null) :
          empty(soon ? "No tasks due in this window" : "No tasks running"));
    }
    return {
      root, need: () => ["summary"],
      paint(d) {
        doc = d;
        const n = totals(d), issues = attention(d,n);
        const status = issues.length ? "Needs attention" : !d.checked ? "Awaiting first pass" : "All clear";
        document.title = `taskq · ${issues.length ? status : (n.running || 0) + " running"}`;
        const extras = [];
        if (d.finish.unknown) extras.push(`${d.finish.unknown} not yet estimated`);
        if (d.finish.stuck) extras.push(`${d.finish.stuck} blocked`);
        runs();
        if (!transfers.firstChild) transfers.append(empty("Reading transfers…"));
        root.replaceChildren(pageTitle("Queue overview", d, h("span", {class:"status " + (issues.length || !d.checked ? "warn" : "on")},
          icon(issues.length || !d.checked ? "alert" : "check", 14), status)),
          ...issues.slice(0, 2),
          issues.length > 2 ? h("details", {class:"alerts",open:root.querySelector(".alerts")?.open},
            h("summary",null,plural(issues.length-2,"more alert")), issues.slice(2)) : "",
          metrics(d,n),
          h("div", {class:"columns"}, h("div", {class:"stack"}, running, transfers),
            h("aside", {class:"stack"}, machines(d),
              d.queue_ok && (d.finish.tasks || extras.length) ? h("div", {class:"forecast"}, h("strong", null, "Finish estimate"),
                h("p", null, d.finish.eta ? [time(d.finish.eta,d.now), " · "] : null,
                  `${plural(d.finish.tasks,"task")} including dependent work. Uses runtime history, worker slots and transfers.`,
                  extras.length ? " Excludes " + extras.join(" and ") + "." : "")) : null)));
      },
      async secondary(seq) {
        let d;
        try { d = await get("transfers"); } catch { /* The summary remains useful when transfers are unavailable. */ }
        if (seq !== S.seq) return;
        transfers.replaceChildren(h("div", {class:"section-title"}, h("h2", null, "Transfers"), d ? count(d.transfers.length) : null, jump("#transfers","View all")),
          ...(!d ? [empty("Transfer status unavailable")] : d.transfers.length ? d.transfers.slice(0,3).map(x => transfer(x, d, true)) : [empty("No active transfers")]), backupStatus(d));
      },
    };
  }

  // ---------------- task browser ----------------
  const collator = new Intl.Collator(undefined, {numeric:true});
  const COLS = [
    ["key", "Task"], ["exp", "Experiment"], ["word", "State"],
    ["where", "Machine"], ["frac", "Progress"], ["eta", "Stage ETA"], ["rank", "Queue"], ["nice", "Priority"], ["note", "Note"],
  ];

  function compare(a,b) {
    if (a == null || a === "") return b == null || b === "" ? 0 : 1;
    if (b == null || b === "") return -1;
    return typeof a === "number" && typeof b === "number" ? a - b : collator.compare(a,b);
  }

  function Tasks(params) {
    const f = Object.fromEntries(["q","machine","sort","dir"].map(k => [k,params.get(k) || ""]));
    f.q ||= params.get("step") || "";
    if (!COLS.some(([k]) => k === f.sort)) f.sort = "";
    const w = params.get("word");
    const words = new Set(w && w !== "all" ? w.split(",").filter(Boolean) : []);
    let doc, limit = history.state?.limit || PAGE;
    const search = h("input", {type:"search", id:"search", placeholder:"Search tasks, experiments, notes…", "aria-label":"Filter tasks",
      autocomplete:"off", spellcheck:"false", value:f.q, oninput:() => { f.q = search.value; change(); }});
    const filters = h("div", {class:"filters"});
    const chips = h("div", {class:"chips", role:"group", "aria-label":"Filter by state"});
    const total = h("span", {class:"muted", "aria-live":"polite"});
    const body = h("div", {class:"results"});
    const more = btn("more", "", () => { limit += PAGE; history.replaceState({limit}, ""); draw(); });
    const title = h("div"), warning = h("div");
    const reset = btn("jump", "Clear filters", () => {
      f.q = f.machine = search.value = "";
      words.clear();
      change();
    });
    const root = h("div", {class:"tasks"}, title, warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, h("div", {class:"toolbar"}, h("label", {class:"search"}, icon("search"), search), filters),
        chips, h("div", {class:"matches"}, total, reset)), body, more));

    function change() {
      limit = PAGE;
      const hash = link("tasks", {...f, word:[...words].join(",") || "all"});
      history.replaceState(null, "", hash);
      draw();
    }

    function sort(k) {
      if (k === f.sort) {
        if (f.dir === "desc") f.sort = f.dir = "";
        else f.dir = "desc";
      } else [f.sort,f.dir] = [k,""];
      change();
    }

    function order(a,b) {
      const read = t => f.sort === "word" ? legend.order.indexOf(t.word) : f.sort === "where" ? label(t.where) : t[f.sort];
      if (f.sort) {
        const x = read(a), y = read(b);
        const nulls = x == null || x === "" || y == null || y === "";
        const diff = compare(x,y) * (!nulls && f.dir === "desc" ? -1 : 1);
        if (diff) return diff;
      }
      return legend.order.indexOf(a.word) - legend.order.indexOf(b.word) || compare(a.nice,b.nice) || compare(a.rank,b.rank) || compare(a.key,b.key);
    }

    function draw() {
      if (!doc) return;
      const focus = document.activeElement;
      const refocus = root.contains(focus) && focus !== search && focus !== more ? focus.getAttribute("aria-label") : null;
      const select = (k, title, values) => choice(title, [["",title], ...[...new Set([...values, f[k]].filter(Boolean))].sort()
        .map(v => [v, k === "machine" ? label(v) : v])], f[k], value => { f[k] = value; change(); });
      const sorts = COLS.map(([id,text]) => [id, text + (id === f.sort && f.dir ? " ↓" : "")]);
      filters.replaceChildren(select("machine","All machines",doc.tasks.map(t => t.where)),
        choice("Sort by", [["","Default order"], ...sorts], f.sort, k => { f.sort=k; f.dir=""; change(); }),
        btn("icon-btn", icon("sort"), () => { f.sort ||= "word"; f.dir = f.dir ? "" : "desc"; change(); }));
      filters.lastChild.setAttribute("aria-label","Reverse sort order");
      const terms = f.q.toLowerCase().split(/\s+/).filter(Boolean);
      const counts = {};
      const base = doc.tasks.filter(t => {
        if (f.machine && t.where !== f.machine) return false;
        if (terms.length) {
          const hay = [t.key,t.exp,t.phase,t.step,t.title,label(t.where),t.where,t.note,said(t.word)].join(" ").toLowerCase();
          if (!terms.every(q => hay.includes(q))) return false;
        }
        counts[t.word] = (counts[t.word] || 0) + 1;
        return true;
      });
      const chip = (w, n) => h("button", {type:"button", class:"chip", "aria-label":w ? said(w) : "All states",
        "aria-pressed":String(w ? words.has(w) : !words.size), onclick:() => {
          if (!w) words.clear();
          else if (words.has(w)) words.delete(w);
          else words.add(w);
          change();
        }}, w ? state(w) : "All", h("b",null,fmt(n)));
      chips.replaceChildren(chip("",base.length), ...legend.order.filter(w => counts[w] || words.has(w)).map(w => chip(w,counts[w] || 0)));
      const rows = base.filter(t => !words.size || words.has(t.word)).sort(order);
      total.textContent = fmt(rows.length) + " of " + fmt(doc.tasks.length) + " tasks";
      reset.hidden = !(words.size || f.q || f.machine);
      const heading = (k,text) => h("button", {type:"button", "aria-label":"Sort by " + text, onclick:() => sort(k)},
        text, k === f.sort ? f.dir ? " ↓" : " ↑" : null);
      const headers = h("div", {class:"task-row headings"}, heading("key","Task"), heading("word","State"), heading("where","Machine"),
        heading("frac","Progress"),heading("eta","Stage ETA"), heading("rank","Queue"),heading("nice","Priority"));
      body.replaceChildren(headers, ...rows.slice(0,limit).map(t => h("div", {class:"task-row"},
        h("div", {class:"info"}, identity(t), t.note ? h("small",{class:"note",title:t.note},t.note) : null),
        state(t.word), h("span", {class:"where"}, label(t.where) || "—"),
        progress(t,doc.now), active.includes(t.word) ? eta(t,doc.now) : h("span",{class:"muted"},"—"),
        h("span", {class:"rank"}, t.rank ? "#" + fmt(t.rank) : "—"), h("span", {class:"nice"}, t.nice ?? "—"), icon("right",15))));
      if (!rows.length) body.replaceChildren(empty(doc.tasks.length ? "No matching tasks. Try clearing a filter." : "The queue is empty."));
      more.hidden = rows.length <= limit;
      more.textContent = "Show " + Math.min(PAGE,rows.length-limit) + " more";
      if (refocus) Array.from(root.querySelectorAll("[aria-label]")).find(el => el.getAttribute("aria-label") === refocus)?.focus({preventScroll:true});
    }

    return {
      root, need: () => ["tasks"], focus: () => search.focus(),
      paint(d) {
        doc = d;
        document.title = "taskq · Tasks";
        title.replaceChildren(pageTitle("Tasks", d));
        warning.replaceChildren(...(d.queue_ok ? [] : [notice("Hub queue unavailable. Task counts may be incomplete.")]));
        draw();
      },
    };
  }

  function Task(params) {
    const key = params.get("key");
    const root = h("div", {class:"task"});
    const back = h("a", {class:"jump", href:S.previous || "#tasks", onclick:e => {
      if (S.previous && !e.metaKey && !e.ctrlKey && !e.shiftKey) { e.preventDefault(); history.back(); }
    }}, icon("back",15), S.previous === "#" ? "Overview" : "Tasks");
    return {
      root, need:() => ["task",{key}],
      paint(d) {
        const t = d.task, why = d.why || {};
        const open = root.querySelector("details")?.open;
        document.title = "taskq · " + key;
        const rows = [];
        if (t) {
          if (t.where) rows.push(["Machine", h("a", {href:taskList([],{machine:t.where})}, label(t.where))]);
          if (t.exp) rows.push(["Experiment", h("a", {href:taskList([],{q:t.exp})},t.exp)]);
          rows.push(["Stage", t.phase || t.title || t.step]);
          if (t.frac != null) rows.push(["Progress",progress(t,d.now)]);
          if (t.total) rows.push(["Completed", `${t.epochs} / ${t.total}`]);
          if (t.eta > d.now) rows.push(["Stage finish",full(t.eta)]);
          if (t.since) rows.push(["Running since", [time(t.since,d.now)," · " + span(d.now-t.since)]]);
          if (t.last) rows.push(["Latest progress", [time(t.last,d.now)," · " + span(d.now-t.last) + " ago"]]);
          if (t.rank) rows.push(["Queue position","#" + fmt(t.rank)]);
          if (t.nice != null) rows.push(["Priority", t.nice]);
          if (t.note) rows.push(["Note",t.note]);
        }
        root.replaceChildren(back, pageTitle("Task details",d,t ? state(t.word) : null),
          h("div", {class:"panel detail"}, h("div", {class:"section-title"}, h("h2", null, keyText(key)),copyButton(key,"Copy key")),
            !d.queue_ok ? notice("Hub queue unavailable. Details may be incomplete.") : null,
            t ? h("dl", {class:"facts"}, rows.map(([k,v]) => h("div", null, h("dt",null,k), h("dd",null,v)))) : null,
            why.placement?.why && t?.word === "pending" ? h("p",{class:"hint"},why.placement.why) : null,
            why.next ? h("p",{class:"hint"},h("strong",null,"Next step"), " ",why.next) : null),
          h("details",{class:"panel diagnostics",open:open ?? !t},h("summary",null,"Full scheduling details"),h("pre",null,d.page)));
      },
      refused(e) {
        if (e.kind !== "not_found") return false;
        document.title = "taskq · Task not found";
        root.replaceChildren(back, empty(e.message));
        return true;
      },
    };
  }

  function size(b) {
    const k = Math.min(4, Math.floor(Math.log10(Math.max(1,b)) / 3));
    return Number((b / 1000 ** k).toFixed(k ? 2 : 0)) + " " + ["B","KB","MB","GB","TB"][k];
  }

  function backupStatus(d) {
    return (d?.backups || []).map(b => h("p", {class:"backup-status"},
      h("strong", null, (d.labels[b.machine] || b.machine) + " backup · " + b.state),
      h("small", null, [b.success ? "Last success " + full(b.success) : "No recent success recorded",
        b.state !== "running" && b.next > d.now ? "Next " + time(b.next,d.now) : null].filter(Boolean).join(" · "))));
  }

  function transfer(x, d, mini) {
    const speed = x.speed == null ? "Measuring…" : size(x.speed) + "/s";
    const name = x.step ? x.step.replace(/^relay_/, "").replaceAll("_", " ") : x.name;
    const batch = x.total > 0 && x.moved != null;
    const same = d.transfers.filter(y => y.id !== x.id && y.channel && y.channel === x.channel);
    const holder = same.find(y => !y.waiting && y.total != null);
    const queued = same.filter(y => y.waiting).length;
    const why = x.waiting === "staging" ? "Waiting for input staging" :
      x.waiting === "foreground" ? "Paused for task transfers" : x.waiting ? "Waiting for transfer channel" : "";
    const wait = why && holder ? why + " · #" + holder.id + " " + (holder.step || holder.name).replace(/^relay_/,"") : why;
    const remaining = x.speed > 0 && batch && x.total > x.moved ? span((x.total-x.moved)/x.speed) : null;
    const facts = [["Total transferred",size(x.sent)],["Batches finished",x.batches],["Current speed",speed],
      ["Batch average",x.average != null ? size(x.average) + "/s" : "—"],
      ["Started",x.started ? time(x.started,d.now) : "—"],["Last reading",x.last ? time(x.last,d.now) : "—"]];
    return h(mini ? "a" : "article", {class:mini ? "transfer mini" : "transfer panel", href:mini ? "#transfers" : null},
      h("div", {class:"route"}, icon("transfers",18), h("strong",null,name), x.channel || x.to ? [icon("arrow",14),d.labels[x.channel || x.to] || x.channel || x.to] : null,
        h("small",null,mini ? speed : "Job #" + x.id)),
      !mini ? h("p", {class:"muted"}, x.label || x.name) : null,
      wait ? h("p",{class:"hint"},wait) : batch ? [h("div", {class:"batch"}, "Batch " + (x.batches + 1), h("span",null,size(x.moved) + " / " + size(x.total)),
        h("b",null,pct(x.moved/x.total))), meter(x.moved/x.total)] : h("p",{class:"muted"},"Waiting for batch progress"),
      !wait && batch && (queued || remaining) ? h("small",null,[remaining && remaining+" left in batch",queued ? queued+" waiting" : ""].filter(Boolean).join(" · ")) : null,
      mini ? h("small",null,size(x.sent) + " transferred in total") :
        [h("dl", {class:"facts"}, facts.map(([k,v]) => h("div",null,h("dt",null,k),h("dd",null,v)))),
          h("div",{class:"command"},h("code",null,"taskq jobs log " + x.id),copyButton("taskq jobs log " + x.id,"Copy command"))]);
  }

  function Transfers() {
    const root = h("div", {class:"transfers"});
    return {
      root, need:() => ["transfers"],
      paint(d) {
        document.title = "taskq · Transfers";
        root.replaceChildren(pageTitle("Transfers",d,count(d.transfers.length)),
          d.transfers.length ? h("div", {class:"stack"}, d.transfers.map(x => transfer(x,d,false))) :
            h("section", {class:"panel"}, empty("No active transfers")), backupStatus(d));
      },
    };
  }

  // ---------------- views, refreshing, errors ----------------
  const VIEWS = {overview: Overview, tasks: Tasks, task: Task, transfers: Transfers};

  function where() {
    const raw = location.hash.replace(/^#\/?/, ""), i = raw.indexOf("?");
    const path = i < 0 ? raw : raw.slice(0, i), params = new URLSearchParams(i < 0 ? "" : raw.slice(i + 1));
    if (path === "tasks") return ["tasks", params];
    if (path === "transfers") return ["transfers", params];
    if (path === "task" && params.get("key")) return ["task", params];
    return ["overview", params];
  }

  const docId = ([name, params]) => name + (params ? "?" + new URLSearchParams(params) : "");

  function go() {
    const [name, params] = where();
    S.view = VIEWS[name](params);
    S.view.name = name;
    S.error = null;
    for (const a of document.querySelectorAll(".tabs a")) {
      const on = a.dataset.view === name || (name === "task" && a.dataset.view === "tasks");
      on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
    }
    const view = $("view");
    view.replaceChildren(S.view.root);

    const had = S.docs[docId(S.view.need())];
    if (had) { learn(had); S.view.paint(had); }
    view.setAttribute("aria-busy", had ? "false" : "true");
    if (!had) S.view.root.prepend(h("p", {class: "muted loading"}, "Reading the hub…"));
    window.scrollTo(0, had && S.scroll[location.hash] || 0);
    banner();
    reload();
  }

  async function reload() {
    clearTimeout(S.timer);
    S.timer = null;
    const view = S.view, need = view.need(), id = docId(need), seq = ++S.seq;
    $("view").setAttribute("aria-busy", "true");
    view.secondary?.(seq);
    let again = true;
    try {
      const d = await get(...need);
      if (seq !== S.seq) return;
      if (view.name === "task" && S.detail && S.detail !== id) delete S.docs[S.detail];
      if (view.name === "task") S.detail = id;
      S.docs[id] = d;
      S.error = null;
      learn(d);
      view.root.querySelector(":scope > .loading")?.remove();
      view.paint(d);
    } catch (e) {
      if (seq !== S.seq) return;
      view.root.querySelector(":scope > .loading")?.remove();
      if (e.kind === "not_found") delete S.docs[id];
      S.error = view.refused && view.refused(e) ? null : e;
      again = !["signed_out", "version", "not_found"].includes(e.kind);
    }
    $("view").setAttribute("aria-busy", "false");
    banner();
    if (again) S.timer = setTimeout(tick, EVERY);
  }

  function tick() {
    S.timer = null;
    if (document.hidden) S.missed = true;
    else reload();
  }

  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && S.missed) {
      S.missed = false;
      reload();
    }
  });

  function banner() {
    const e = S.error, b = $("banner"), act = $("banner-act");
    if (!e) {
      b.hidden = true;
      return;
    }
    const had = S.view && S.docs[docId(S.view.need())];
    if (e.kind === "signed_out") {
      $("banner-text").textContent = "Your sign-in has ended, so the page can no longer refresh.";
      act.textContent = "Sign in again";
      act.onclick = () => location.reload();
    } else if (e.kind === "version") {
      $("banner-text").textContent = `This page is out of date: ${e.message}.`;
      act.textContent = "Reload";
      act.onclick = () => location.reload();
    } else {
      $("banner-text").textContent = had ? `Could not refresh: ${e.message}. Showing what the hub said at ${when(had.now, had.now)}.` : `Could not read the hub: ${e.message}.`;
      act.textContent = "Try again";
      act.onclick = reload;
    }
    b.hidden = false;
  }

  const dark = matchMedia("(prefers-color-scheme: dark)");
  function theme(value) {
    const night = (value || (dark.matches ? "dark" : "light")) === "dark";
    document.documentElement.dataset.theme = night ? "dark" : "light";
    $("theme").title = night ? "Switch to light mode" : "Switch to dark mode";
    $("theme").setAttribute("aria-label", $("theme").title);
    $("theme").replaceChildren(icon(night ? "sun" : "moon",19));
  }
  let preference;
  try { preference = localStorage.getItem("taskq.theme"); } catch {}
  theme(preference);
  dark.addEventListener("change", () => { if (!preference) theme(); });
  $("theme").onclick = () => {
    preference = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    theme(preference);
    try { localStorage.setItem("taskq.theme", preference); } catch {}
  };
  for (const a of document.querySelectorAll(".tabs a")) a.prepend(icon(a.dataset.view));
  $("find").prepend(icon("search"));
  $("find").onclick = () => {
    if (S.view.focus) S.view.focus();
    else {
      S.find = true;
      location.hash = "tasks";
    }
  };
  document.querySelector(".skip").onclick = e => { e.preventDefault(); $("view").focus(); };
  document.addEventListener("keydown", e => {
    if (e.key === "/" && !e.ctrlKey && !e.altKey && !e.metaKey && !/^(input|textarea|select)$/i.test(document.activeElement.tagName)) {
      e.preventDefault();
      $("find").click();
    }
  });

  history.scrollRestoration = "manual";
  window.addEventListener("hashchange", e => {
    const old = new URL(e.oldURL).hash;
    S.scroll[old] = window.scrollY;
    if (where()[0] === "task") S.previous = old.startsWith("#tasks") ? old : "#";
    go();
    if (S.find) S.view.focus?.();
    S.find = false;
  });
  go();
})();
