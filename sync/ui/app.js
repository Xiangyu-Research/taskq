"use strict";
(() => {
  const API = "api/v6/", SPEAKS = 6, EVERY = 5000, REQUEST_MAX = 20000, PAGE = 200, NO_RETRY = new Set(["signed_out", "version", "not_found", "bad_request"]);
  const $ = id => document.getElementById(id);
  const legend = {words: {}, order: [], labels: {}};
  const S = {view: null, docs: {}, error: null, timer: null, seq: 0, pending: null, noRetry: false, scroll: {},
    signedOut: false, requests: new Set(), copies: new Map()};
  const VALIDATED = Symbol("unchanged reading");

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
    if (d.getFullYear() !== n.getFullYear()) return full(t);
    return d.toDateString() === n.toDateString() ? hm : pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + " " + hm;
  }
  function full(t) {
    const d = new Date(t * 1000);
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }
  function span(sec) {
    const m = Math.round(Math.max(0, sec) / 60);
    if (sec < 60) return "<1 min";
    if (m < 60) return m + " min";
    const hr = Math.floor(m / 60);
    return hr < 48 ? hr + "h" + (m % 60 ? " " + m % 60 + "m" : "") : Math.floor(hr / 24) + "d" + (hr % 24 ? " " + hr % 24 + "h" : "");
  }
  // A validator hit still advances the hub clock. Bind just the changing fields,
  // not the rows, filters or expanded panels that surround them.
  const clocks = new WeakMap();
  function clock(node, now, render) {
    node.dataset.clock = "";
    const update = at => node.replaceChildren(...[render(at)].flat());
    clocks.set(node, update);
    update(now);
    return node;
  }
  const time = (t, now) => clock(h("time", {datetime: new Date(t * 1000).toISOString(), title: full(t)}), now, at => when(t, at));
  const elapsed = (t, now, suffix = "") => clock(h("span"), now, at => span(at - t) + suffix);
  const pct = f => Math.floor(f * 1000 + 1e-8) / 10 + "%";
  const label = m => m == null ? "" : legend.labels[m] || m;
  const said = w => legend.words[w] || glossary[w] || w;
  const state = w => h("span", {class:"state", "data-state":w}, said(w));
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

  function endSession(text) {
    const error = new Refused("signed_out", text || "the sign-in has ended");
    if (S.signedOut) return error;
    S.signedOut = true;
    S.seq++;
    clearTimeout(S.timer);
    S.timer = S.pending = S.detail = S.previous = null;
    S.docs = {};
    S.scroll = {};
    S.noRetry = true;
    for (const {controller} of S.requests) controller.abort();
    S.requests.clear();
    clearCopyFeedback();
    Object.assign(legend, {words:{}, order:[], labels:{}, hub:null});
    S.view?.root.replaceChildren();
    S.view = null;
    $("view").replaceChildren(h("p", {class:"muted"}, "Sign in to view TaskQ."));
    $("view").setAttribute("aria-busy", "false");
    $("updated").replaceChildren();
    $("refresh").disabled = true;
    $("find").disabled = true;
    $("banner-act").disabled = false;
    history.replaceState(null, "", location.pathname + location.search);
    document.title = "taskq · Signed out";
    S.error = error;
    banner();
    return error;
  }

  async function read(name, params, signal) {
    const q = params ? new URLSearchParams(params).toString() : "";
    const previous = S.docs[docId([name,params])], headers = {Accept:"application/json"};
    if (previous?.etag) headers["If-None-Match"] = previous.etag;
    let r, o = null;
    try {
      r = await fetch(API + name + (q ? "?" + q : ""), {headers, cache:"no-store", credentials:"same-origin",
        redirect:"manual", signal});
    } catch (e) {
      throw S.signedOut ? new Refused("signed_out", "the sign-in has ended") : new Refused("offline", "the hub cannot be reached");
    }
    if (signal.aborted) throw new Refused("aborted", "the Hub reading was cancelled");
    if (r.type === "opaqueredirect" || r.status === 401 || r.status === 403) throw endSession();
    const rawAge = Number(r.headers.get("Age") || 0);
    const age = Number.isFinite(rawAge) && rawAge >= 0 ? rawAge : 0;
    if (r.status === 304 && previous) {
      // A stale request must never modify the previously accepted object.
      return {...previous, age, [VALIDATED]:true};
    }
    if ((r.headers.get("Content-Type") || "").startsWith("application/json")) {
      try { o = await r.json(); } catch {}
    }
    if (signal.aborted) throw new Refused("aborted", "the Hub reading was cancelled");
    if (o?.error?.kind === "signed_out") throw endSession(o.error.text);
    if (o && o.error) throw new Refused(o.error.kind, o.error.text);
    // The protected gateway answers with an empty 404, while document-level
    // not_found is a typed refusal. Hide cached content if identity cannot be verified.
    if (r.status === 404 && !o) throw endSession("the Hub could not verify this session");
    if (!r.ok) throw new Refused("failed", `the hub answered ${r.status}${r.statusText ? " " + r.statusText : ""}`);
    if (!o || typeof o !== "object") throw new Refused("document", "the hub response could not be read");
    const v = name ? o.version : o.api;
    if (v !== SPEAKS) throw new Refused("version", `the hub speaks API ${v} and this page API ${SPEAKS}`);
    o.age = age;
    o.etag = r.headers.get("ETag");
    return o;
  }

  async function get(name, params) {
    if (S.signedOut) throw new Refused("signed_out", "the sign-in has ended");
    const controller = new AbortController();
    const request = {controller, view:S.view};
    S.requests.add(request);
    let timer;
    try {
      return await Promise.race([read(name, params, controller.signal), new Promise((resolve, reject) => {
        controller.signal.addEventListener("abort", () => reject(S.signedOut
          ? new Refused("signed_out", "the sign-in has ended")
          : new Refused("aborted", "the Hub reading was cancelled")), {once:true});
        timer = setTimeout(() => {
          reject(new Refused("timeout", "the Hub request timed out"));
          controller.abort();
        }, REQUEST_MAX);
      })]);
    } finally {
      clearTimeout(timer);
      S.requests.delete(request);
    }
  }

  function learn(d) {
    if (d.words) {
      legend.words = Object.fromEntries(d.words);
      legend.order = d.words.map(w => w[0]);
    }
    if (d.labels) legend.labels = d.labels;
    legend.hub = d.hub;
  }

  // Keep the console self-contained under the Hub's content security policy.
  const paths = {
    search: "M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 0 1 15 0ZM16 16l5 5",
    moon: "M21 13A9 9 0 0 1 11 3a9 9 0 1 0 10 10Z",
    sun: "M16 12a4 4 0 1 1-8 0 4 4 0 0 1 8 0ZM12 2v2m0 16v2M2 12h2m16 0h2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1",
    refresh: "M20 10a8 8 0 0 0-14-4L3 9m0-6v6h6M4 14a8 8 0 0 0 14 4l3-3m0 6v-6h-6",
    alert: "M12 3 2 21h20ZM12 9v5m0 3v.2",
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
  const count = n => h("span", {class:"muted"}, "(" + fmt(n) + ")");
  const jump = (href, text) => h("a", {class:"jump", href}, text);
  const active = ["running", "overdue"], waiting = ["ready", "pending", "not_queued"];
  const taskList = (words, extra) => link("tasks", {word:words.join(",") || "all", ...extra});
  function stamp(d, now = d.now + (d.age || 0)) {
    const checked = "checked" in d ? d.checked : d.now;
    $("updated").replaceChildren(...(checked ? [d.checked ? "Last pass " : "Updated ", time(checked, now)] : ["No pass yet"]));
  }

  function notice(text, action) {
    return h("div", {class:"notice"}, icon("alert"), h("div", null, text), action);
  }
  function identity(t) {
    const sub = [t.phase || t.title || t.stage_title || t.step, t.exp, t.experiment_title].filter(Boolean);
    return h("a", {class:"identity", href:taskLink(t.key), title:t.key, "aria-label":t.key},
      h("strong", null, keyText(t.key)), h("small", null, sub.join(" · ")));
  }

  const progressValue = t => t.word === "done" ? 1 : Number.isFinite(t.frac) ? t.frac : null;
  function progress(t, now) {
    const frac = progressValue(t);
    if (t.word === "done") return h("span",null,"100%");
    if (frac == null) return h("span", {class:"muted"}, t.since && active.includes(t.word) ? elapsed(t.since,now," elapsed") : "—");
    return h("div", {class:"line", title:t.total ? `${t.epochs} / ${t.total}` : null}, meter(frac), pct(frac));
  }
  function eta(t, now) {
    if (t.word === "overdue") return state(t.word);
    if (!t.eta || t.eta <= now) return h("span", {class:"muted"}, "—");
    return clock(h("span", {class:"estimate"}), now, at => t.eta > at
      ? [time(t.eta, at), h("small", null, "in " + span(t.eta - at))] : "—");
  }

  function choice(title, options, value, change) {
    return h("select", {"aria-label":title, onchange:e => change(e.target.value)},
      options.map(([v, text]) => h("option", {value:v, selected:v === value}, text)));
  }

  function clearCopyFeedback() {
    for (const copy of S.copies.values()) clearTimeout(copy.timer);
    S.copies.clear();
  }

  function copyButton(value, text, key = text + ":" + value) {
    function render(feedback) {
      for (const button of feedback.buttons) {
        button.textContent = feedback.label;
        button.disabled = feedback.pending;
      }
    }
    const copy = btn("secondary",text,async () => {
      const previous = S.copies.get(key);
      if (previous?.pending || S.signedOut) return;
      clearTimeout(previous?.timer);
      const attempt = {pending:true,label:"Copying…",buttons:new Set([copy,...(previous?.buttons || [])])};
      S.copies.set(key,attempt);
      render(attempt);
      function finish(label) {
        if (S.copies.get(key) !== attempt || !attempt.pending) return;
        clearTimeout(attempt.timer);
        attempt.pending = false;
        attempt.label = label;
        render(attempt);
        attempt.timer = setTimeout(() => {
          if (S.copies.get(key) !== attempt) return;
          S.copies.delete(key);
          attempt.label = text;
          render(attempt);
        },1500);
      }
      attempt.timer = setTimeout(() => finish("Copy failed"),REQUEST_MAX);
      try {
        await navigator.clipboard.writeText(value);
        finish("Copied");
      } catch {
        finish("Copy failed");
      }
    });
    const active = S.copies.get(key);
    if (active) {
      active.buttons.add(copy);
      render(active);
    }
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

  function metrics(d, n, running) {
    const sum = words => words.reduce((a,w) => a + (n[w] || 0), 0);
    const f = d.finish, left = n.all - (n.done || 0);
    const outstanding = legend.order.filter(w => w !== "done");
    const metric = (title, value, text, words) => h("a", {class:"metric", href:words ? taskList(words) : "#workflows"},
      h("span", {class:"metric-name"}, title), h("strong", null, d.queue_ok ? value : "—"), d.queue_ok ? h("small", null, text) : null);
    const eta = f.eta > d.now;
    const duration = eta ? span(f.eta - d.now) :
      f.tasks || f.unknown ? "Unknown" : f.stuck ? "Blocked" : left ? "Unknown" : "Complete";
    const blocked = sum(["failed","bad","missing","stopped"]);
    const busy = new Set(running.map(t => t.where || d.hub)).size;
    const forecast = f.tasks + (f.unknown || 0) + (f.stuck || 0);
    const coverage = f.tasks < forecast ? ` · ${fmt(f.tasks)} of ${fmt(forecast)} stages estimated` : "";
    return h("section", {class:"panel metrics", "aria-label":"Queue totals"},
      metric("Running", fmt(sum(active)), n.overdue ? fmt(n.overdue) + " overdue" : "On " + plural(busy,"machine"), active),
      metric("Waiting", fmt(sum(waiting)), fmt(n.ready || 0) + " ready to start", waiting),
      metric("Unfinished", fmt(left), fmt(blocked) + " blocked", outstanding),
      metric("Est. remaining", duration, eta ? ["Finish ", time(f.eta,d.now),coverage] :
        f.unknown ? fmt(f.unknown) + " not yet estimated" : f.stuck ? fmt(f.stuck) + " blocked" : "", null));
  }

  function attention(d, n) {
    const blocked = ["failed","bad","missing","stopped"].filter(w => n[w]);
    const machineIssues = d.machines.filter(m => m.paused || m.stale || m.held.length);
    const issues = d.attention.map(a => {
      const key = /^(?:idle|overdue):(.+)$/.exec(a.id)?.[1];
      return notice([key ? h("a", {href:taskLink(key)}, a.text) : a.text,
        a.since ? h("span", {class:"muted"}, " · Since ", time(a.since, d.now)) : null]);
    });
    if (d.checked && d.now - d.checked > 900) issues.unshift(notice("Last scheduling pass was " + span(d.now - d.checked) + " ago. These readings may be out of date."));
    if (!d.queue_ok) issues.unshift(notice("Hub queue unavailable. Task counts may be incomplete."));
    if (blocked.length) {
      const facts = blocked.map(w => `${n[w]} ${said(w)}`);
      issues.push(notice(facts.join(" · "), jump(taskList(blocked), "Review tasks")));
    }
    if (!issues.length && machineIssues.length) issues.push(notice("Check machines · " + machineIssues.map(m => m.label).join(", ")));
    return issues;
  }

  function machines(d, directory=false) {
    return h("section", {class:"panel machines"},
      h("div", {class:"section-title"}, h("h2", null, directory ? "Executors" : "Machines"), count(d.machines.length), directory ? jump("#jobs?type=env_build","Environment builds →") : jump("#machines","Environments →")),
      d.machines.length ? d.machines.map(m => {
        const run = m.running.length, known = d.queue_ok && !m.stale;
        const status = m.paused ? "Paused" : m.stale ? "Stale" : !known ? "Activity unknown" : run ? run + " running" : "Idle";
        const detail = m.jobs && !m.stale ? `${plural(m.jobs.running, "job")} · ${m.jobs.queued} queued` :
          m.scheduler === "slurm" ? "Job report unavailable" : !known ? "Slot availability unknown" :
          m.slots != null ? `${Math.max(0, m.slots-run)} of ${m.slots} slots free` : "No slot count";
        const extras = known ? ["ready","sending","back","unobserved"].filter(w => m.count[w]).map(w => `${m.count[w]} ${said(w)}`) : [];
        return h("article", {class:"machine"},
          h("a", {href:link("machine",{name:m.name}), title:m.read ? "Last read " + full(m.read) : "No report yet"},
            h("div", null, h("strong", null, m.label), h("small", null, detail)),
            h("span", {class:"activity"}, h("span", {class:"signal"}, status),
              h("small", null, extras.join(" · ")))),
          m.paused ? h("p", {class:"caution"}, m.paused) : null,
          m.stale ? h("p", {class:"caution"}, m.read ? ["Last seen ", time(m.read, d.now)] : "No report yet") : null,
          m.held.map(t => h("p", {class:"caution"}, "Held · ", h("a", {href:taskLink(t.key)}, t.key), " · ", t.why)));
      }) : empty("No machines configured"));
  }

  function facts(rows) {
    return h("dl", {class:"facts"}, rows.map(([k,v]) => h("div", null, h("dt",null,k), h("dd",null,v ?? "—"))));
  }

  const section = (title, body, action) => h("section", {class:"panel detail"},
    h("div", {class:"section-title"}, h("h2", null, title), action), body);
  const ratio = (a,b) => [a ?? "—", " / ", b ?? "—"];
  const gib = mb => mb == null ? "—" : fmt(Math.round(mb / 1024 * 10) / 10);
  function resourceTable(headings, rows) {
    return h("div", {class:"table-scroll"}, h("table", null,
      h("thead",null,h("tr",null,headings.map(x => h("th",null,x)))),
      h("tbody",null,rows.map(row => h("tr",null,row.map(x => h("td",null,x ?? "—")))))));
  }

  function Machine(params) {
    const name = params.get("name"), root = h("div",{class:"machine-detail stack"});
    const back = h("a",{class:"jump",href:S.machineBack || "#machines"},"← ",S.machineBack === "#" ? "Overview" : "Machines");
    return {
      root, need:() => ["summary"],
      paint(d) {
        const m = d.machines.find(m => m.name === name);
        document.title = "taskq · " + (m?.label || name);
        if (!m) return root.replaceChildren(back,empty("Machine no longer configured"));
        const r = m.resources || {}, cluster = m.scheduler === "slurm" || m.jobs;
        const info = [["Last reading",m.read ? full(m.read) : "No report yet"],["Running tasks",d.queue_ok ? m.running.length : null],["Free disk",m.free != null ? size(m.free) : null]];
        if (cluster) {
          info.push(["Slurm user",r.user],["Running jobs",m.jobs?.running],["Queued jobs",m.jobs?.queued]);
        } else {
          const ram = r.memory && r.available != null ? [gib((r.memory-r.available)/2**20)," / ",gib(r.memory/2**20)," GiB"] : null;
          info.push(["CPU usage",r.cpu != null ? r.cpu + "%" : null],["Logical CPUs",r.cpus],["Memory used",ram],
            ["Load · 1 / 5 / 15 min",r.load?.map(x => x.toFixed(2)).join(" / ")],["Worker slots",m.slots]);
        }
        const panels = [];
        if (cluster) {
          panels.push(section("My jobs", m.squeue?.length ?
            resourceTable(["Job","Name","State","Elapsed","QoS","Node or reason"],m.squeue) :
            empty(m.squeue ? "No jobs for this account" : "Job report unavailable")));
          if (r.nodes_restricted) {
            panels.push(section("My running jobs by node", [
              empty("Slurm restricts access to cluster-wide node details."),
              r.allocations?.length ? resourceTable(["Nodes","Job","CPUs","Min. memory","Requested resources"],r.allocations) :
                empty(r.allocations ? "No running jobs" : "Allocation report unavailable"),
            ]));
          } else panels.push(section("Node allocations",r.nodes?.length ?
            resourceTable(["Node","State","GPUs","CPUs","Memory (GiB)","CPU load","Partitions","GPU configuration"],
              r.nodes.map(n => [n.name,n.state,ratio(n.gpu_alloc,n.gpus),ratio(n.cpu_alloc,n.cpus),
                ratio(gib(n.mem_alloc),gib(n.memory)),n.load,n.partitions,n.gres])) : empty("No node report available"),
            h("small",null,"Allocated / total")));
        } else {
          panels.push(section("GPUs", r.gpus?.length ?
            resourceTable(["Device","Model","Utilization","Memory used (GiB)","Temperature"],r.gpus.map(g => [
              "GPU " + g.index,g.name,g.util != null ? [meter(g.util / 100),g.util + "%"] : null,
              ratio(gib(g.used),gib(g.total)),g.temperature != null ? g.temperature + " °C" : null])) :
            empty(r.gpus ? "No GPUs detected" : "No GPU report available")));
        }
        root.replaceChildren(back, ...(m.paused ? [notice(m.paused)] : []), ...(m.stale ? [notice("Machine readings may be out of date.")] : []),
          section(m.label,facts(info),jump(taskList([],{machine:name}),"View tasks")), ...panels,
          d.queue_ok ? runningList(m.running,d.now,taskList(active,{machine:name})) : empty("Running tasks unavailable"),
          workerPanel(m),section("Environments",environments(m),jump(link("jobs",{type:"env_build",machine:name}),"Build history →")),
          section("Machine activity",[jump(link("jobs",{machine:name}),"Hub jobs →")," · ",jump(link("activity",{site:name}),"Events →")]));
      },
    };
  }

  const empty = text => h("p", {class:"empty muted"}, text);
  function runningList(tasks, now, href) {
    const rows = [...tasks].sort((a,b) => compare(a.eta,b.eta));
    return h("section", {class:"panel running"},
      h("div", {class:"section-title"}, h("h2", null, "Running tasks"), count(rows.length),jump(href,"View all")),
      rows.length ? h("div", {class:"run-list"},
        h("div", {class:"run-row headings"}, ["Task","Machine","Progress","Stage ETA ↓"].map(text => h("span", null,text))),
        rows.slice(0,12).map(t => h("div", {class:"run-row"}, identity(t), h("span", {class:"where"}, label(t.where) || "—"),
          progress(t, now), eta(t, now))),
        rows.length > 12 ? jump(href, "All running tasks") : null) : empty("No tasks running"));
  }

  const recentLink = hours => taskList(["done"],{sort:"finished",dir:"desc",period:hours});
  function activityWindow(d, n) {
    const bins = d.completions || [], peak = Math.max(1,...bins);
    const hours = Math.round(d.window/3600);
    const step = d.window / (bins.length || 12);
    const bars = bins.map((value,i) => {
      const start = d.now - d.age - (bins.length-i)*step;
      const text = when(start,d.now)+" – "+when(start+step,d.now)+" · "+value+" finished";
      const bar=h("i");
      bar.style.height=(value/peak*100)+"%";
      return h("div",{title:text,"aria-label":text},h("b",null,value),h("span",null,bar));
    });
    return section("Last "+hours+"h",[
      h("div",{class:"trend"},bars),
      bins.length ? h("div",{class:"axis"},time(d.now-d.age-d.window,d.now),h("span",null,step/3600+"h intervals"),time(d.now-d.age,d.now)) : null,
      d.failed ? h("p",{class:"failure-history muted"},plural(d.failed,"task")+" failed in the last "+hours+"h",
        n.failed ? null : " · No current failures") : null,
      (d.recent || []).slice(0,4).map(t=>h("div",{class:"digest"},identity(t),time(t.finished,d.now)))],
      jump(recentLink(hours),fmt(d.done || 0)+" finished →"));
  }

  function upNext(d, running) {
    const soon = [...running].filter(t=>t.eta>d.now).sort((a,b)=>a.eta-b.eta);
    return h("section",{class:"panel detail running"},
      h("div",{class:"section-title"},h("h2",null,"Finishing next"),jump(taskList(active,{sort:"eta"}),"All running →")),
      soon.length ? soon.slice(0,3).map(t=>h("div",{class:"digest"},identity(t),eta(t,d.now))) :
      empty(running.length ? "No finish estimates yet" : "No tasks running"));
  }

  function queueMix(d) {
    const mix = d.steps.map(s=>({step:s.step,n:sumWords(s.count,waiting)})).filter(s=>s.n).sort((a,b)=>b.n-a.n);
    const total=mix.reduce((n,x)=>n+x.n,0);
    if (!total) return null;
    return section("Waiting by stage",mix.slice(0,5).map(x=>h("a",{class:"mix",href:taskList(waiting,{stage:x.step})},
      h("span",null,x.step),meter(x.n/total),fmt(x.n))),jump(taskList(waiting),"All waiting →"));
  }

  function Overview() {
    const root = h("div", {class:"overview"});
    const transfers = h("section", {class:"panel mini-transfers"},empty("Reading transfers…"));
    let fetching = false;
    return {
      root, need: () => ["summary"],
      paint(d) {
        const n = totals(d), issues = attention(d,n), running = d.running || d.machines.flatMap(m => m.running);
        document.title = d.queue_ok ? "taskq · " + ((n.running || 0) + (n.overdue || 0)) + " running" : "taskq · Queue unavailable";
        const pulse = d.queue_ok ? [activityWindow(d,n),upNext(d,running)] : [empty("Running tasks unavailable")];
        root.replaceChildren(...issues.slice(0, 2),
          issues.length > 2 ? h("details", {class:"alerts",open:root.querySelector(".alerts")?.open},
            h("summary",null,plural(issues.length-2,"more alert")), issues.slice(2)) : "",
          metrics(d,n,running),
          h("div", {class:"columns dashboard"},
            h("div", {class:"stack"},pulse,transfers),
            h("div", {class:"stack"},machines(d),d.queue_ok ? queueMix(d) : null)));
      },
      async secondary() {
        if (fetching) return;
        fetching = true;
        try {
          const read = await get("transfers");
          if (this !== S.view) return;
          if (!Array.isArray(read.transfers) || !Number.isFinite(read.now)) throw new Refused("document", "invalid transfer readings");
          const d = {...read, now:read.now + read.age};
          transfers.replaceChildren(h("div", {class:"section-title"}, h("h2", null, "Transfers"), count(d.transfers.length), jump("#transfers","View all")),
            ...(d.transfers.length ? d.transfers.slice(0,3).map(x => transfer(x, d, true)) : [empty("No active transfers")]), ...backupStatus(d));
          S.docs.transfers = read;
        } catch {
          if (this === S.view && !S.docs.transfers)
            transfers.replaceChildren(h("h2", null, "Transfers"), empty("Transfer status unavailable"));
        } finally {
          fetching = false;
        }
      },
    };
  }

  // ---------------- task browser ----------------
  const collator = new Intl.Collator(undefined, {numeric:true});
  const COLS = [
    ["key", "Task"], ["exp", "Experiment"], ["word", "State"],
    ["finished","Finished"], ["added","Added"], ["since","Started"], ["where", "Machine"], ["frac", "Progress"], ["eta", "Stage ETA"], ["rank", "Queue"], ["nice", "Priority"], ["note", "Note"],
  ];

  function compare(a,b) {
    if (a == null || a === "") return b == null || b === "" ? 0 : 1;
    if (b == null || b === "") return -1;
    return typeof a === "number" && typeof b === "number" ? a - b : collator.compare(a,b);
  }

  function compareOrder(x, y, dir) {
    const nulls = x == null || x === "" || y == null || y === "";
    return compare(x,y) * (!nulls && dir === "desc" ? -1 : 1);
  }

  function cleanTaskWords(words, valid) {
    const prior = words.size;
    for (const word of words) if (!valid.includes(word)) words.delete(word);
    return words.size !== prior;
  }

  function Tasks(params) {
    const f = Object.fromEntries(["q","machine","stage","sort","dir","period"].map(k => [k,params.get(k) || ""]));
    f.q ||= params.get("step") || "";
    if (!["24","168","720"].includes(f.period)) f.period="";
    if (!COLS.some(([k]) => k === f.sort)) f.sort = "";
    let normalize = (f.sort && f.dir === "desc" ? "desc" : "") !== f.dir;
    if (normalize) f.dir = "";
    const w = params.get("word");
    const words = new Set(w && w !== "all" ? w.split(",").filter(Boolean) : []);
    let doc, limit = history.state?.limit || PAGE;
    const search = h("input", {type:"search", id:"search", placeholder:"Search tasks, experiments, notes…", "aria-label":"Filter tasks",
      autocomplete:"off", spellcheck:"false", value:f.q, oninput:() => { f.q = search.value; change(); }});
    const filters = h("div", {class:"filters"});
    const presets = h("div",{class:"presets",role:"group","aria-label":"Quick views"});
    const views = [
      ["All",[]],["Running",active,"eta"],["Waiting",waiting,"rank"],
      ["Recently finished",["done"],"finished","desc"],["Recently added",[],"added","desc"],
      ["Needs attention",[...problemWords,"overdue","unobserved"]],
    ];
    const place = t => t.where || (t.word==="done" ? t.last_site : null);
    function preset(states,sort="",dir="") {
      words.clear();
      for (const w of states) if (legend.order.includes(w)) words.add(w);
      Object.assign(f,{sort,dir,period:""});
      change();
    }
    const chips = h("div", {class:"chips", role:"group", "aria-label":"Filter by state"});
    const statesTitle=h("summary",null,"States");
    const stateFilter=h("details",{class:"state-filter"},statesTitle,chips);
    const total = h("span", {class:"muted", "aria-live":"polite"});
    const body = h("div", {class:"results"});
    const more = btn("more", "", () => { limit += PAGE; history.replaceState({limit}, ""); draw(); });
    const warning = h("div");
    const reset = btn("jump", "Clear filters", () => {
      f.q = f.machine = f.stage = f.period = f.sort = f.dir = search.value = "";
      words.clear();
      change();
    });
    const root = h("div", {class:"tasks"},warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, presets,h("div", {class:"toolbar"}, h("label", {class:"search"}, icon("search"), search), filters),
        h("div", {class:"matches"},stateFilter,total,reset)), body, more));

    function change() {
      limit = PAGE;
      if (!["added","finished","since"].includes(f.sort)) f.period="";
      const hash = link("tasks", {...f, word:[...words].join(",") || "all"});
      history.replaceState(null, "", hash);
      draw();
    }

    function sort(k) {
      if (k === f.sort) {
        f.dir = f.dir === "desc" ? "" : "desc";
      } else [f.sort,f.dir] = [k,["finished","added","since"].includes(k) ? "desc" : ""];
      change();
    }

    function order(a,b) {
      const read = t => f.sort === "word" ? legend.order.indexOf(t.word) : f.sort === "where" ? label(place(t)) :
        f.sort === "frac" ? progressValue(t) : t[f.sort];
      if (f.sort) {
        const diff = compareOrder(read(a),read(b),f.dir);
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
      const timeline=["finished","added","since"].includes(f.sort);
      const finishedOnly=words.size===1 && words.has("done");
      const dateField=timeline ? f.sort : finishedOnly ? "finished" : "";
      const dateName=COLS.find(([k])=>k===dateField)?.[1];
      presets.replaceChildren(...views.map(([name,states,sort="",dir=""])=>{
        const valid=states.filter(w=>legend.order.includes(w));
        const selected=words.size===valid.length && valid.every(w=>words.has(w)) && sort===f.sort && dir===f.dir;
        return h("button",{type:"button", "aria-pressed":String(selected),"aria-label":name,
          onclick:()=>preset(states,sort,dir)},name);
      }));
      filters.replaceChildren(select("machine","All machines",doc.tasks.map(place)),
        select("stage","All stages",doc.tasks.map(t=>t.step)),
        ...(timeline ? [choice("Time range",[["","All time"],["24","Last 24h"],["168","Last 7 days"],["720","Last 30 days"]],
          f.period,k=>{ f.period=k; change(); })] : []),
        choice("Sort by", [["","Default order"], ...sorts], f.sort, k => { f.sort=k; f.dir=["added","finished","since"].includes(k) ? "desc" : ""; change(); }),
        btn("icon-btn", icon("sort"), () => { f.sort ||= "word"; f.dir = f.dir ? "" : "desc"; change(); }));
      filters.lastChild.setAttribute("aria-label","Reverse sort order");
      const terms = f.q.toLowerCase().split(/\s+/).filter(Boolean);
      const counts = {};
      const base = doc.tasks.filter(t => {
        if ((f.machine && place(t) !== f.machine) || (f.stage && t.step !== f.stage)) return false;
        if (timeline && f.period && !(t[dateField] >= doc.now-Number(f.period)*3600)) return false;
        if (terms.length) {
          const hay = [t.key,t.exp,t.experiment_title,t.stage_title,t.phase,t.step,t.title,label(place(t)),place(t),t.note,said(t.word)].join(" ").toLowerCase();
          if (!terms.every(q => hay.includes(q))) return false;
        }
        counts[t.word] = (counts[t.word] || 0) + 1;
        return true;
      });
      const chip = (w, n) => h("button", {type:"button", class:"chip", "aria-label":w ? said(w) : "All states",
        "aria-pressed":String(w ? words.has(w) : !words.size), onclick:() => {
          if (words.size===1 && words.has("done") && f.sort==="finished" && w!=="done") {
            words.clear();
            f.sort=f.dir="";
          }
          if (!w) words.clear();
          else if (words.has(w)) words.delete(w);
          else words.add(w);
          if (words.size===1 && words.has("done")) { f.sort="finished"; f.dir="desc"; }
          else if (f.sort==="finished") f.sort=f.dir="";
          change();
        }}, w ? state(w) : "All", h("b",null,doc.queue_ok || n ? fmt(n) : "—"));
      statesTitle.textContent=words.size ? "States ("+words.size+")" : "States";
      chips.replaceChildren(chip("",base.length), ...legend.order.filter(w => counts[w] || words.has(w)).map(w => chip(w,counts[w] || 0)));
      const rows = base.filter(t => !words.size || words.has(t.word)).sort(order);
      total.textContent = doc.queue_ok ? fmt(rows.length) + " of " + fmt(doc.tasks.length) + " tasks" :
        rows.length ? plural(rows.length, "known task") : "Queue totals unavailable";
      reset.hidden = !(words.size || f.q || f.machine || f.sort || f.stage);
      const heading = (k,text) => h("button", {type:"button", "aria-label":"Sort by " + text, onclick:() => sort(k)},
        text, k === f.sort ? f.dir ? " ↓" : " ↑" : null);
      const layout = "task-row"+(dateField ? " dated" : "");
      const dateCell = t => h("span",{class:"task-time"},h("small",null,dateName),
        t[dateField] ? h("time",{title:tinyTime(t[dateField])},full(t[dateField])) : "—");
      const headers = h("div", {class:layout+" headings"},heading("key","Task"),heading("word","State"),heading("where","Machine"),
        dateField ? [heading(dateField,dateName),heading("nice","Priority")] :
          [heading("frac","Progress"),heading("eta","Stage ETA"),heading("rank","Queue"),heading("nice","Priority")]);
      body.replaceChildren(headers,...rows.slice(0,limit).map(t=>h("div",{class:layout},
        h("div",{class:"info"},identity(t),t.note ? h("small",{class:"note",title:t.note},t.note) : null),
        state(t.word),h("span",{class:"where"},label(place(t)) || "—"),
        dateField ? dateCell(t) : [progress(t,doc.now),active.includes(t.word) ? eta(t,doc.now) : h("span",{class:"muted"},"—"),
          h("span",{class:"rank"},t.rank ? "#"+fmt(t.rank) : "—")],h("span",{class:"nice"},t.nice ?? "—"))));
      if (!rows.length) body.replaceChildren(empty(!doc.queue_ok ? "Cannot confirm tasks while the Hub queue is unavailable." :
        doc.tasks.length ? "No matching tasks. Try clearing a filter." : "The queue is empty."));
      more.hidden = rows.length <= limit;
      more.textContent = "Show " + Math.min(PAGE,rows.length-limit) + " more";
      if (refocus) Array.from(root.querySelectorAll("[aria-label]")).find(el => el.getAttribute("aria-label") === refocus)?.focus({preventScroll:true});
    }

    return {
      root, need: () => ["tasks"], focus: () => search.focus(),
      advance(now) { doc.now = now; },
      paint(d) {
        doc = d;
        if (cleanTaskWords(words, legend.order) || normalize) {
          history.replaceState(history.state, "", link("tasks", {...f, word:[...words].join(",") || "all"}));
          normalize = false;
        }
        document.title = "taskq · Tasks";
        warning.replaceChildren(...(d.queue_ok ? [] : [notice("Hub queue unavailable. Task counts may be incomplete.")]));
        draw();
      },
    };
  }

  function scheduling(why, t) {
    const claim = why.claim || {}, p = why.placement, failure = why.fail_tail;
    const rows = [["Hub queue",why.queued ? why.state==="claimed" ? "Assigned" : why.state==="free" ? "Pending" : said(why.word || why.state) : "Not queued"]];
    const machines = list => list.map(label).join(", ");
    if (why.queued) rows.push(["Eligible machines",machines(why.places || []) || why.places_reason || "No compatible workers"]);
    if (claim.assigned || claim.host) rows.push(["Claimed by",label(claim.assigned || claim.host)]);
    if (claim.worker && claim.worker !== claim.assigned) rows.push(["Worker",claim.worker]);
    if (claim.since) rows.push(["Claimed at",full(claim.since)]);
    if (claim.beat) rows.push(["Last heartbeat",full(claim.beat)]);
    if (why.note && why.note !== t?.note) rows.push(["Queue note",why.note]);
    if (why.stopped) rows.push(["Stopped",why.stopped]);
    if (why.input_since) rows.push(["Waiting for inputs since",full(why.input_since)]);
    if (why.skipped_by?.length) rows.push(["Unable to run on",machines(why.skipped_by)]);
    if (why.failures) rows.push(["Failures",why.failures]);
    for (const [n,at] of Object.entries(why.retry_at || {})) rows.push(["Automatic retry · " + label(n),at]);
    for (const [n,reason] of Object.entries(why.in_use || {})) rows.push(["Held on " + label(n),reason]);
    for (const s of why.switches || []) rows.push([[s.name,s.target,s.value].filter(Boolean).join(" · "),s.why]);
    for (const i of why.intents || []) rows.push(["In progress · " + i.kind + " #" + i.id,i.note || i.key]);
    const parts = [section("Scheduling details",facts(rows))];
    if (why.ws) parts.push(section(why.ws.title || "Workspace",[facts([["Workspace",why.ws.path]]),
      ...why.ws.cmds.map(cmd => h("pre",null,cmd))]));
    if (t?.word === "pending") {
      const reasons = new Map(p?.by_site || []);
      for (const [n,reason] of Object.entries(p?.sites || {})) if (!reasons.has(n)) reasons.set(n,reason);
      parts.push(section("Last assignment",[h("p",{class:"explanation"},p?.why || p?.wait || (p ? "No obstacle recorded" : "Awaiting first assignment")),
        ...[...reasons].map(([n,reason]) => h("p",{class:"explanation"},h("strong",null,label(n)), " · ",reason))],h("small",null,p?.time)));
    }
    if (failure) parts.push(section("Last failure",[facts([["When",failure.time],["Machine",label(failure.machine)],["Reason",failure.why || why.failure_class]]),
      failure.lines?.length ? h("pre",null,failure.lines.slice(-8).join("\n")) : null]));
    const events = why.timeline || (why.events || []).map(message => ({message}));
    if (events.length) parts.push(section("Recent events",eventList([...events].reverse()),
      why.key ? jump(link("activity",{key:why.key}),"More events →") : null));
    return parts;
  }

  function Task(params) {
    const key = params.get("key");
    const root = h("div", {class:"task"});
    const back = h("a", {class:"jump", href:S.previous || "#tasks", onclick:e => {
      if (S.previous && !e.metaKey && !e.ctrlKey && !e.shiftKey) { e.preventDefault(); history.back(); }
    }}, "← ", S.previous === "#" ? "Overview" : S.previous?.startsWith("#machine") ? "Machine" :
      S.previous?.startsWith("#workflow") ? "Workflow" : S.previous?.startsWith("#job") ? "Jobs" :
      S.previous?.startsWith("#activity") ? "Activity" : S.previous?.startsWith("#task?") ? "Previous task" : "Tasks");
    return {
      root, need:() => ["task",{key}],
      paint(d) {
        const t = d.task, why = d.why || {};
        document.title = "taskq · " + key;
        const rows = [];
        if (t) {
          if (t.where) rows.push(["Machine", machineLink(t.where)]);
          if (t.exp) rows.push(["Experiment", h("a", {href:d.workflow ? flowLink(key) : taskList([],{q:t.exp})},t.exp)]);
          rows.push(["Stage", t.phase || t.title || t.stage_title || t.step]);
          if (t.frac != null) rows.push(["Progress",progress(t,d.now)]);
          if (t.total) rows.push(["Completed", `${t.epochs} / ${t.total}`]);
          if (t.eta > d.now) rows.push(["Stage finish",clock(h("span"),d.now,at => t.eta > at ? full(t.eta) : "—")]);
          if (t.since) rows.push(["Running since", [time(t.since,d.now)," · ",elapsed(t.since,d.now)]]);
          if (t.last) rows.push(["Latest progress", [time(t.last,d.now)," · ",elapsed(t.last,d.now," ago")]]);
          if (t.rank) rows.push(["Queue position","#" + fmt(t.rank)]);
          if (t.nice != null) rows.push(["Priority", t.nice]);
          if (t.note) rows.push(["Note",t.note]);
        }
        const planned=d.workflow?.nodes.find(n=>n.key===key);
        if (!t && planned) rows.push(["Stage",planned.title || planned.step],["Queue","Not queued"]);
        if (!t?.where && planned?.last_site) rows.push(["Last executor",machineLink(planned.last_site)]);
        const hint=why.next && !(d.execution && /^taskq show .* --log$/.test(why.next)) ? why.next : null;
        const expanded=root.querySelector("details[open]");
        if (t?.finished) rows.push(["Finished",tinyTime(t.finished)]);
        root.replaceChildren(back,
          h("section", {class:"panel detail"}, h("div", {class:"section-title"}, h("h2", null, keyText(key)),state(planned?.word || t?.word || why.word),copyButton(key,"Copy key")),
            !d.queue_ok ? notice("Hub queue unavailable. Details may be incomplete.") : null,
            rows.length ? facts(rows) : null,
            hint ? h("p",{class:"hint"},h("strong",null,"Operator guidance"),hint) : null),
          ...(d.workflow ? [contextPanel(d,key)] : []),...executionPanels(d,key),...scheduling(why,t));
        if (expanded) root.querySelector("details")?.setAttribute("open","");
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
      h("small", null, b.success ? "Last success " + full(b.success) : "No recent success recorded",
        b.state !== "running" && b.next > d.now ? clock(h("span"),d.now,at => b.next > at ? [" · Earliest next run ",time(b.next,at)] : "") : null)));
  }

  function route(x, d, right) {
    const name = jobType(x);
    const site = x.to || x.channel;
    const direction = x.step === "relay_fetch" ? "from " : "→ ";
    return h("span", {class:"route"}, h("strong",null,name), site ? [" ",direction,d.labels[site] || site] : null,
      h("small",null,right));
  }

  function jobLog(id, log, active, record = id) {
    return h("div", {class:"job-log"},
      h("div", {class:"section-title"}, h("strong",null,"Recent log"), log ? copyButton(log,"Copy log","job-log:" + record) : null),
      log ? h("pre", {tabindex:0, "aria-label":"Log for job #" + id}, log) :
        h("small",null,active ? "Waiting for log output…" : "No log output available"));
  }

  const transferColumns = ["From → To", "Task", "Transferred / Total", "Speed", "Started", "Elapsed", "Remaining"];
  const durationText = seconds => seconds < 60 ? Math.ceil(Math.max(0,seconds)) + "s" : span(seconds);

  function transferSummary(x, d, wait, batch, rate, finish) {
    const incoming = x.step === "relay_fetch";
    const site = x.channel || x.to;
    const machine = id => d.labels[id] || id || "—";
    const from = machine(x.source || (incoming ? site : d.hub));
    const to = machine(x.destination || (incoming ? d.hub : site));
    const key = x.key || (x.step === "backup" ? jobType(x) : x.name.replace(/^relay_(stage|fetch):/, ""));
    const parts = key.split("/");
    const short = parts.length > 2 ? parts.slice(-2).join("/") : key;
    const bytes = batch && x.total >= 1e9 ?
      (x.moved && x.moved < 1e7 ? "<0.01" : (x.moved/1e9).toFixed(2)) + " / " + (x.total/1e9).toFixed(2) + " GB" :
      batch ? size(x.moved) + " / " + size(x.total) : null;
    const prefix = x.batches || x.step === "backup" ? "Batch " + ((x.batches || 0)+1) + " · " : "";
    const progress = wait ? (x.waiting === "foreground" ? "Paused" : "Waiting") :
      batch ? [h("span", {class:"x-count"}, h("span",null,prefix + bytes), h("b",null,pct(x.moved/x.total))), meter(x.moved/x.total)] :
      x.batches ? size(x.sent) + " sent" : "Preparing…";
    const started = !wait && x.batch_started;
    const cells = [
      h("strong",null,from," → ",to),
      h("span",{class:"x-task", title:key},short),
      progress,
      !wait && batch && rate != null ? size(rate) + "/s" : "—",
      started ? time(started,d.now) : "—",
      started ? clock(h("span"),d.now,at => durationText(at-started)) : "—",
      finish ? clock(h("span"),d.now,at => finish > at ? durationText(finish-at) : "—") : "—",
    ];
    return h("summary",{class:wait ? "x-grid x-wait" : "x-grid"},
      cells.map((value,i) => h("span",{class:"x-cell"},h("small",null,transferColumns[i]),value)),
      h("span",{class:"x-toggle","aria-hidden":"true"}));
  }

  function transfer(x, d, mini, expanded = false) {
    const speed = x.speed == null || !x.clocked ? "Measuring…" : size(x.speed) + "/s";
    const batch = x.total > 0 && x.moved != null;
    const queued = d.transfers.filter(y => y.id !== x.id && y.channel && y.channel === x.channel && y.waiting === "transfer").length;
    // The channel is known for a tunnel wait, but parallel jobs on the same
    // machine do not identify a holder of a different staging/priority lock.
    const wait = x.waiting === "staging" ? "Waiting for input staging" :
      x.waiting === "foreground" ? "Paused for task transfers" : x.waiting === "transfer" ?
      "Waiting for transfer channel" + (x.channel ? " · " + (d.labels[x.channel] || x.channel) : "") : "";
    const rate = x.clocked ? x.speed ?? x.average : null;
    const finish = !wait && batch && rate > 0 && x.total > x.moved ? (x.last || d.now - (d.age || 0)) + (x.total-x.moved)/rate : null;
    const batchEta = at => {
      const left = finish - at;
      if (left <= 0) return x.moved >= x.total ? "Finalizing batch" : "Batch ETA unavailable";
      return ["Est. batch finish ", time(finish,at), " · " + (left < 60 ? Math.ceil(left) + "s" : span(left)) + " left"];
    };
    const reading = [
      wait ? h("p",{class:"hint"},wait) : batch ? [h("div", {class:"batch"}, "Batch " + (x.batches + 1), h("span",null,size(x.moved) + " / " + size(x.total)),
        h("b",null,pct(x.moved/x.total))), meter(x.moved/x.total)] : h("p",{class:"muted"},"Waiting for batch progress"),
      !wait && batch ? h("small",{class:"batch-eta"},clock(h("span"),d.now,batchEta), queued ? " · " + queued + " waiting" : "") : null,
    ];
    const identity = {"data-job":x.id,"data-generation":generation(x,d)};
    if (mini) return h("a", {class:"transfer mini", href:"#transfers", ...identity},
      route(x,d,speed), reading, h("small",null,size(x.sent) + " transferred in total"));

    const details = [["Total transferred",size(x.sent)],["Batches finished",x.batches],["Current speed",speed],
      ["Batch average",x.clocked && x.average != null ? size(x.average) + "/s" : "—"],
      ["Job started",x.started ? time(x.started,d.now) : "—"],["Last reading",x.last ? x.clocked ? time(x.last,d.now) : "Source time unverified" : "—"]];
    const row = h("details", {class:"transfer panel",open:expanded,...identity},
      transferSummary(x,d,wait,batch,rate,finish),
      h("div", {class:"x-detail"},
        route(x,d,x.record ? jump(jobLink(x),"Job #"+x.id) : "Job #" + x.id),
        h("p", {class:"muted"}, x.label || x.name),
        x.key ? jump(taskLink(x.key),"Open task →") : null,
        reading, facts(details), jobLog(x.id, x.log, true, generation(x,d))));
    row.ontoggle = () => {
      const log = row.querySelector("pre");
      if (row.open && log && !expanded) log.scrollTop = log.scrollHeight;
      expanded = false;
    };
    return row;
  }

  const generation = (x,d) => x.record || JSON.stringify([d.hub || "",x.id,x.started,x.name]);
  const jobDisplay = (x,d) => JSON.stringify([x.state,x.rc,x.ended,x.step,x.to,x.label,x.name,d.labels[x.to]]);
  const historyResult = x => x.state === "done" && x.step === "relay_stage" ? "Process ended; delivery unconfirmed" :
    x.state === "done" ? "Completed" : x.state + (x.rc ? " (exit " + x.rc + ")" : "");
  const retainedHistory = (jobs, limit, open, d) => jobs.filter((x,i) => i < limit || open.has(generation(x,d)));

  function historyRow(x, d, expanded = false) {
    const duration = x.ended && x.started ? x.ended - x.started : null;
    const result = historyResult(x);
    const row = h("details", {open:expanded, "data-job":x.id,"data-generation":generation(x,d),"data-display":jobDisplay(x,d)},
      h("summary",null,
        h("span", {class:"info"}, route(x,d,"Job #" + x.id), h("small",null,x.label || x.name)),
        h("span", {class:"result"}, h("strong",null,result),
          h("small",null,x.ended ? full(x.ended) : x.started ? "Started " + full(x.started) : "",
            duration != null ? " · " + (duration < 60 ? duration + "s" : span(duration)) : "")),
        h("span", {class:"log-link"}, "Log")));
    const output = h("div");
    if (x.record) row.append(jump(jobLink(x),"Open job →"));
    row.append(output);
    async function load() {
      output.replaceChildren(h("small",null,"Reading log…"));
      try {
        const doc = await get("transfer_log", {job:x.id, ...(x.record ? {record:x.record} : {})});
        if (S.signedOut || !row.isConnected) return;
        if (doc.id !== x.id || x.record && doc.record !== x.record) {
          throw new Refused("not_found", "The job record changed. Refresh transfer history before reading its log.");
        }
        output.replaceChildren(jobLog(x.id, doc.log, false, generation(x,d)));
        const log = output.querySelector("pre");
        if (log) log.scrollTop = log.scrollHeight;
      } catch (e) {
        if (!S.signedOut && row.isConnected) output.replaceChildren(notice(e.message,btn("secondary","Retry",load)));
      }
    }
    row.ontoggle = () => { if (row.open && !output.hasChildNodes()) load(); };
    if (expanded) queueMicrotask(row.ontoggle);
    return row;
  }

  function lineTop(node, lines, index) {
    const unit = parseFloat(getComputedStyle(node).lineHeight) || 18;
    const text = node.firstChild;
    if (!text || text.nodeType !== 3 || !document.createRange) return index * unit;
    let offset = 0;
    for (let i = 0; i < index; i++) offset += lines[i].length + 1;
    if (offset >= text.length) return index * unit;
    const r = document.createRange();
    r.setStart(text,offset);
    r.setEnd(text,offset+1);
    return r.getBoundingClientRect().top - node.getBoundingClientRect().top + node.scrollTop;
  }

  function scrollAnchor(lines, index) {
    return lines.slice(index, index + 3);
  }

  function locateAnchor(lines, anchor) {
    if (!anchor.length) return -1;
    return lines.findIndex((_,i) => anchor.every((line,j) => lines[i+j] === line));
  }

  function Transfers() {
    const live = h("div"), history = h("section", {class:"history"});
    const backups = h("details", {class:"x-backups"});
    const root = h("div", {class:"transfers"},live,backups,history);
    let limit = 50, previous;
    function showHistory(d) {
      const jobs = d.history || [];
      const open = new Map(Array.from(history.querySelectorAll("details[open]"), el => [el.dataset.generation,el]));
      const visible = retainedHistory(jobs, limit, open, d);
      const key = JSON.stringify([d.hub,d.labels,jobs.length,visible]);
      if (key === previous) return;
      previous = key;
      history.replaceChildren(h("div", {class:"section-title"}, h("h2",null,"Transfer history"), count(jobs.length)),
        ...(jobs.length ? visible.map(x => {
          const was = open.get(generation(x,d));
          return was?.dataset.display === jobDisplay(x,d) ? was : historyRow(x,d,Boolean(was));
        }) : [empty("No past transfers")]));
      if (visible.length < jobs.length) history.append(btn("more","Show more",() => { limit += 50; showHistory(d); }));
    }
    return {
      root, need:() => ["transfers"],
      paint(d) {
        document.title = "taskq · Transfers";
        // Follow new output unless the reader scrolled back to an earlier line.
        const opened = new Set(Array.from(live.querySelectorAll("details[open]"), el => el.dataset.generation));
        const focused = live.contains(document.activeElement) && document.activeElement.closest("summary")?.parentElement.dataset.generation;
        const positions = new Map();
        for (const log of live.querySelectorAll("details[open] pre")) {
          if (log.scrollTop + log.clientHeight >= log.scrollHeight - 1) continue;
          const lines = log.textContent.split("\n");
          let i = 0;
          while (i + 1 < lines.length && lineTop(log,lines,i+1) <= log.scrollTop) i++;
          positions.set(log.closest("details").dataset.generation,
            {anchor:scrollAnchor(lines,i),offset:Math.max(0,log.scrollTop-lineTop(log,lines,i))});
        }
        const heading = h("div",{class:"x-grid x-head","aria-hidden":"true"},transferColumns.map(name=>h("span",null,name)));
        const activeFirst = [...d.transfers].sort((a,b) => Number(!!a.waiting) - Number(!!b.waiting));
        const rows = activeFirst.map(x => transfer(x,d,false,opened.has(generation(x,d))));
        live.replaceChildren(...(rows.length ? [heading, ...rows] : [empty("No active transfers")]));
        backups.hidden = !d.backups?.length;
        backups.replaceChildren(h("summary",null,"Backup schedule"), ...backupStatus(d));
        if (focused) rows.find(r => r.dataset.generation === focused)?.querySelector("summary").focus({preventScroll:true});
        for (const log of live.querySelectorAll("details[open] pre")) {
          const position = positions.get(log.closest("details").dataset.generation);
          if (!position) {
            log.scrollTop = log.scrollHeight;
            continue;
          }
          const lines = log.textContent.split("\n"), index = locateAnchor(lines,position.anchor);
          log.scrollTop = index < 0 ? 0 : lineTop(log,lines,index) + position.offset;
          if (index < 0) log.closest(".job-log").prepend(h("small",{class:"muted"},"Earlier log lines left the preview."));
        }
        showHistory(d);
      },
    };
  }

  // A workflow includes stages that have not reached the queue. Only the selected
  // group contributes to its counts. Adjacent groups are included for navigation.
  const heading = (title, subtitle, action) => h("div",{class:"page-heading"},
    h("div",null,h("h1",null,title),subtitle ? h("p",{class:"muted"},subtitle) : null),action);
  const machineLink = name => name ? name===legend.hub ? label(name) : jump(link("machine",{name}),label(name)) : null;
  const flowLink = key => link("workflow",{key});
  const jobLink = j => link("job",{job:j.id,record:j.record});
  const jobTypes = {relay_stage:"Input staging",relay_fetch:"Result retrieval",env_build:"Environment build",
    backup:"Backup",relay_archive:"Archive",relay_clean:"Cleanup"};
  const jobType = j => jobTypes[j.step] || j.step?.replaceAll("_"," ") || j.name;
  const problemWords = ["failed","bad","missing","stopped"];
  const sumWords = (counts, words) => words.reduce((sum,w) => sum + (counts[w] || 0),0);
  const flowState = g => !g.total ? "observed" : g.counts.done === g.total ? "done" :
    sumWords(g.counts,problemWords) ? "blocked" : sumWords(g.counts,active) ? "running" :
    g.counts.unobserved ? "unknown" : "waiting";
  const glossary = {planned:"planned",observed:"observed only",unknown:"unknown",blocked:"blocked",waiting:"waiting",
    lost:"lost",stopped:"stopped"};
  const sourceLabel = x => x.origin === "advanced" ? "Automatic · TaskQ" :
    x.origin === "submitted" ? x.actor : null;
  const taskRef = k => h("a",{class:"ref",href:taskLink(k)},keyText(k));
  const groupLink = g => jump(flowLink(g.key),g.name);
  const checkQueue = d => !d.queue_ok ? notice("Hub queue unavailable. Stage states and totals may be incomplete.") : null;
  const tinyTime = t => t ? full(t) + ":" + pad(new Date(t * 1000).getSeconds()) : "—";

  function listing(name, params, title, filters, items, matches, build, quickViews) {
    const values = Object.fromEntries(["q",...filters.map(x => x[0])].map(k => [k,params.get(k) || ""]));
    let doc, limit = 60;
    const search = h("input",{type:"search",placeholder:"Search " + name + "…","aria-label":"Filter " + name,
      autocomplete:"off",value:values.q,oninput:() => change("q",search.value)});
    const selects = h("div",{class:"selects"});
    const summary = h("span",{class:"muted","aria-live":"polite"});
    const reset = btn("jump","Clear filters",() => {
      for (const k in values) values[k] = "";
      search.value = "";
      change("q","");
    });
    const rows = h("div"), warning = h("div");
    const more = btn("more","Show more",()=>{ limit += 60; draw(); });
    const root = h("div",{class:"stack collection"},warning,
      h("section",{class:"panel"},quickViews,h("div",{class:"toolbar"},h("label",{class:"search"},icon("search"),search),selects),
        h("div",{class:"matches"},summary,reset),rows,more));
    function change(key,value) {
      values[key] = value;
      history.replaceState(null,"",link(name,values));
      limit = 60;
      draw();
    }
    function draw() {
      if (!doc) return;
      const list = items(doc);
      if (quickViews) markJobView(quickViews,values.type==="env_build" ? 1 : 0);
      const terms = values.q.toLowerCase().trim().split(/\s+/);
      const selected = list.filter(x => matches(x,values,terms));
      const focus = selects.contains(document.activeElement) && document.activeElement.getAttribute("aria-label");
      selects.replaceChildren(...filters.map(([k,text,options]) => {
        const opts = options(list,doc);
        if (values[k] && !opts.some(([id]) => values[k] === id)) opts.push([values[k],values[k]]);
        return choice(text,[["",text],...opts],values[k],v => change(k,v));
      }));
      if (focus) Array.from(selects.children).find(y => y.getAttribute("aria-label") === focus)?.focus({preventScroll:true});
      reset.hidden = !Object.values(values).some(Boolean);
      summary.textContent = fmt(selected.length) + " of " + fmt(list.length) + " " + (name === "jobs" ? "Hub jobs" : name);
      rows.replaceChildren(...(selected.length ? selected.slice(0,limit).map(x => build(x,doc)) :
        [empty(list.length ? "No matches for these filters." : "No " + name + " recorded.")]));
      more.hidden = selected.length <= limit;
      more.textContent = "Show " + Math.min(60,selected.length-limit) + " more";
    }
    return {root,need:() => [name],focus:()=>search.focus(),advance(now){ doc.now=now; },
      paint(d) {
        doc=d;
        document.title = "taskq · " + title;
        warning.replaceChildren(...(d.queue_ok === false ? [checkQueue(d)] : []));
        draw();
      }};
  }
  const optionsFor = (items,field,display = v => v) =>
    [...new Set(items.map(field).filter(Boolean))].sort(compare).map(v => [v,display(v)]);
  const includesAll = (terms, ...values) => {
    const text = values.join(" ").toLowerCase();
    return terms.every(t => text.includes(t));
  };
  const flowOrder = ["blocked","running","unknown","waiting","done","observed"];
  function Workflows(params) {
    return listing("workflows",params,"Workflows",
      [["kind","All types",xs=>optionsFor(xs,x=>x.kind)],["state","All states",xs=>optionsFor(xs,flowState,said)]],
      d => [...d.workflows].sort((a,b)=>flowOrder.indexOf(flowState(a))-flowOrder.indexOf(flowState(b)) ||
        (b.latest || 0)-(a.latest || 0) || compare(a.name,b.name)),
      (g,f,q) => (!f.kind || f.kind===g.kind) && (!f.state || f.state===flowState(g)) &&
        includesAll(q,g.name,g.title,g.current,g.kind,g.authors,g.machines.map(label),g.key),
      g => h("a",{href:flowLink(g.key),class:"catalog-row flow-row"},
        h("div",null,h("strong",null,keyText(g.name)),g.title ? h("small",null,g.title) : null,h("small",null,g.kind,g.first ? " · " + full(g.first) : "")),
        state(flowState(g)),h("div",null,g.current.join(", ") || (g.counts.planned ? plural(g.counts.planned,"planned stage") : "—"),
          h("small",null,g.machines.map(label).join(", "))),
        g.total ? h("div",{class:"line"},meter((g.counts.done || 0)/g.total), (g.counts.done || 0) + " / " + g.total) : "—"));
  }

  function nodeLink(n, current=false) {
    const title = n.title || n.step || n.key;
    const props = {class:"node" + (current ? " selected" : ""),"data-state":n.word,
      href:n.known ? taskLink(n.key) : null,title:n.key,"aria-current":current ? "step" : null};
    return h(n.known ? "a" : "span",props,
      h("strong",null,title),state(n.word),
      h("small",null,[n.device?.toUpperCase(),label(n.where || n.last_site),n.frac != null ? pct(n.frac) : ""].filter(Boolean).join(" · ")),
      h("small",{class:"node-key"},keyText(n.key)));
  }
  function workflowData(w) {
    const index = new Map(w.nodes.map(n=>[n.key,n]));
    const own = w.nodes.filter(n=>n.own);
    const deps = n => n.deps.map(k=>index.get(k)).filter(Boolean);
    const next = key => w.nodes.filter(n=>n.deps.includes(key));
    const waitingFor = n => deps(n).filter(x=>x.word!=="done");
    return {index,own,deps,next,waitingFor};
  }

  function workflowSummary(g) {
    return h("div",{class:"flow-progress"},meter(g.total ? (g.counts.done || 0)/g.total : 0),
      h("strong",null,(g.counts.done || 0) + " / " + g.total + " stages done"),
      Object.entries(g.counts).filter(([k])=>k!=="done").map(([k,v])=>h("span",null,v+" ",state(k))),
      g.observers ? h("small",null,plural(g.observers,"observed dependency","observed dependencies")+" excluded") : null);
  }
  function Workflow(params) {
    const key=params.get("key"),root=h("div",{class:"stack"});
    return {root,need:()=>["task",{key}],paint(d){
      const g=d.workflow,back=jump("#workflows","← Workflows");
      if (!g) return root.replaceChildren(back,empty("No submitted plan is available for this task."));
      document.title = "taskq · " + g.name;
      const {own,waitingFor,deps}=workflowData(g);
      const lanes=new Map(), joins=[], observed=[];
      for (const n of own) {
        if (n.external) { observed.push(n); continue; }
        if (n.scope==="gather" || n.scope==="global") { joins.push(n); continue; }
        const id=n.scope==="workspace" ? g.name : n.root || n.key;
        if (!lanes.has(id)) lanes.set(id,[]);
        lanes.get(id).push(n);
      }
      const lane = nodes => h("div",{class:"lane"},nodes.map((n,i) =>
        [i && n.deps.includes(nodes[i-1].key) ? h("span",{class:"arrow","aria-hidden":true},"→") : null,
          nodeLink(n,n.key===key)]));
      const dependencies = n => {
        const waiting=waitingFor(n);
        return h("div",{class:"join"},nodeLink(n,n.key===key),h("div",null,
          !deps(n).length ? "No prerequisites" : waiting.length ? "Waiting for " + waiting.length + " of " + deps(n).length :
          "All " + deps(n).length + " prerequisites finished",
          h("div",{class:"links"},(waiting.length ? waiting : deps(n)).map(x=>taskRef(x.key)))));
      };
      const other = g.nodes.filter(n=>!n.own && (n.deps.some(k=>own.some(x=>x.key===k)) || own.some(x=>x.deps.includes(n.key))));
      const externalDeps = own.filter(n=>n.scope!=="gather" && n.scope!=="global" && deps(n).some(x=>!x.own || x.external || ![...lanes.values()].some(l=>l.includes(x)&&l.includes(n))));
      root.replaceChildren(back,heading(g.name,[g.kind,g.title].filter(Boolean).join(" · "),state(flowState(g))),checkQueue(d) || "",
        section("Workflow progress",[workflowSummary(g),facts([["First recorded entry",g.first ? full(g.first) : null],
          ["Latest entry",g.latest ? full(g.latest) : null],["Recorded submitters",g.authors.join(", ") || "Not recorded"]])]),
        ...(!lanes.size ? [] : [section("Stages",[...lanes.values()].map(lane))]),
        ...(externalDeps.length ? [section("Additional dependencies",externalDeps.map(dependencies))] : []),
        ...(joins.length ? [section("Aggregate stages",joins.map(dependencies))] : []),
        ...(observed.length ? [section("Observed only",lane(observed))] : []),
        ...(other.length ? [section("Connected workflows",lane(other))] : []));
    }};
  }

  function contextPanel(d,key) {
    const g=d.workflow;
    if (!g) return null;
    const {index,own,deps,next,waitingFor}=workflowData(g);
    const here=index.get(key),before=deps(here),after=next(key);
    const other = own.filter(n=>n.key!==key && !n.external && n.scope==="gather" && n.word==="planned" &&
      !after.includes(n) && !deps(n).some(x=>x.scope==="gather" && x.word!=="done"));
    const group = (title,nodes,fallback) => h("div",null,h("h3",null,title),
      nodes.length ? nodes.map(n=>nodeLink(n)) : h("p",{class:"muted"},fallback));
    const origin = sourceLabel(here) || (here.external ? "Observed dependency" :
      here.word==="planned" ? "Planned · not queued" :
      d.why.timeline?.some(x=>x.source==="advance" && here.added && x.at>=here.added && x.message.startsWith("queued " + key + " ")) ? "Automatic · TaskQ" :
      here.requires.length ? "Workflow stage · caller not recorded" : "Submitter not recorded");
    return section("Workflow",[h("div",{class:"flow-title"},groupLink(g),h("small",null,g.title || g.kind)),
      workflowSummary(g),h("div",{class:"context-grid"},
        group("Upstream",before,"No preceding stage"),h("div",null,h("h3",null,"This stage"),nodeLink(here,true),h("p",{class:"origin"},origin),g.authors.length && here.origin!=="submitted" ? h("small",null,"Workflow submitters · "+g.authors.join(", ")) : null),
        group("Next stages",after,"This branch ends here.")),
      other.length ? other.map(n=>h("div",{class:"join-note"},"Elsewhere in this workflow · ",taskRef(n.key),
        waitingFor(n).length ? [" waits for ",waitingFor(n).map((x,i)=>[i ? ", " : "",taskRef(x.key)])] : " · prerequisites finished")) : null,
      here.external ? notice("This dependency is observed only. The Hub will not queue it automatically.") : null,
      here.requires.length>before.length ? h("details",null,h("summary",null,"All required stages · " + here.requires.length),
        h("div",{class:"links"},here.requires.map(taskRef))) : null],jump(flowLink(key),"Full workflow →"));
  }

  function executionPanels(d,key) {
    const e=d.execution;
    if (!e) return [];
    const info=[["Entered queue",tinyTime(e.added)],["Device",e.device?.toUpperCase()],["Worker",e.worker],
      ["Environments",e.environments?.join(", ") || "None specified"],["Declared inputs",e.inputs],
      ["Resources",Object.entries(e.resources || {}).map(([k,v])=>k+" "+v).join(" · ") || "Default"]];
    const panels=[];
    if (Object.keys(e.logs || {}).length) panels.push(section("Latest worker output",[
      e.clipped ? h("small",null,"Partial snapshot") : null,
      Object.entries(e.logs).map(([name,lines])=>[h("small",null,name),h("pre",null,lines.join("\n"))])]));
    panels.push(section("Execution",[facts(info),e.outputs?.length ? h("div",{class:"paths"},h("h3",null,"Outputs"),
      e.outputs.map(p=>h("code",null,p)),e.done?.length ? h("small",null,"Completion markers · "+[e.done].flat().join(", ")) : null) : null],
      e.environments?.length ? jump("#machines","Environments →") : null));
    if (e.changes?.length) panels.push(section("Task history",
      resourceTable(["Observed","State","Machine"],e.changes.map(x=>[tinyTime(x.at),x.word,machineLink(x.site) || "—"])),
      h("small",null,"Last 32 state or machine changes")));
    panels.push(section("Related Hub jobs",d.jobs===null ? empty("Job records unavailable") :
      d.jobs?.length ? [...d.jobs].reverse().map(j=>jobCard(j,d)) : empty("No retained transfer jobs for this task."),
      jump(link("jobs",{q:key}),"Search jobs →")));
    return panels;
  }

  function jobCard(j,d) {
    const duration = j.ended && j.started ? j.ended-j.started : null;
    return h("a",{href:jobLink(j),class:"catalog-row job-row"},
      h("div",null,h("strong",null,"#"+j.id+" · "+jobType(j)), h("small",null,keyText(j.key || j.envs?.join(", ") || j.label || j.name))),
      h("span",null,label(j.to) || "Hub"),h("span",{"data-state":j.state,class:"state"},j.state==="running" ? "Running" : historyResult(j)),
      h("div",null,time(j.started,d.now),h("small",null,j.state==="running" ? elapsed(j.started,d.now," elapsed") :
        duration != null ? duration < 60 ? duration+"s" : span(duration) : "")));
  }
  function workerTable(rows) {
    return rows?.length ? resourceTable(["Job","Worker","State","Started","Ended","Exit"],[...rows].reverse().map(j=>
      ["#"+j.id,j.name,state(j.state),tinyTime(j.started),tinyTime(j.ended),j.rc])) :
      empty(rows ? "No retained worker jobs" : "Worker job report unavailable");
  }
  const slurmTable = rows => rows?.length ? resourceTable(["Job","Name","State","Elapsed","QoS","Node or reason"],rows) :
    empty(rows ? "No jobs for this account" : "Job report unavailable");
  function markJobView(nav, index) {
    Array.from(nav.children).forEach((a,i) => {
      if (i===index) a.setAttribute("aria-current","page");
      else a.removeAttribute("aria-current");
    });
  }
  function Jobs(params) {
    const executors = params.get("scope")==="executors";
    const quickViews = h("nav",{class:"presets","aria-label":"Job views"},
      jump("#jobs","Hub jobs"),jump("#jobs?type=env_build","Environment builds"),jump("#jobs?scope=executors","Executor jobs"));
    if (executors) {
      const root=h("section",{class:"panel"}),rows=h("div");
      markJobView(quickViews,2);
      root.append(quickViews,rows);
      return {root,need:()=>["jobs"],paint(d){
        document.title="taskq · Executor jobs";
        rows.replaceChildren(...(d.executors.length ? d.executors.map(x=>h("div",{class:"executor"},
          h("div",{class:"section-title"},machineLink(x.name),
            h("small",null,x.stale ? "Reading out of date" : "Last read "+tinyTime(x.read))),
          x.scheduler==="slurm" || x.slurm ? slurmTable(x.slurm) : workerTable(x.workers))) : [empty("No executors configured")]));
      }};
    }
    return listing("jobs",params,"Hub jobs",
      [["type","All job types",xs=>optionsFor(xs,j=>j.step,k=>jobType({step:k}))],
       ["state","All states",xs=>optionsFor(xs,x=>x.state,said)],["machine","All machines",xs=>optionsFor(xs,x=>x.to,label)]],
      d=>d.jobs,(j,f,q)=>(!f.state || j.state===f.state) && (!f.type || j.step===f.type) && (!f.machine || j.to===f.machine) &&
        includesAll(q,"#"+j.id,j.name,j.label,j.key,j.envs,jobType(j),label(j.to)),jobCard,quickViews);
  }
  function Job(params) {
    const root=h("div",{class:"stack narrow"}),job=params.get("job"),record=params.get("record");
    const back=jump("#jobs","← Jobs");
    return {root,need:()=>["job",{job,record}],paint(d){
      const j=d.job;
      document.title="taskq · Job #"+j.id;
      const was=root.querySelector("pre");
      const top=was && was.scrollTop + was.clientHeight < was.scrollHeight-1 ? was.scrollTop : null;
      const rows=[["State",j.state==="running" ? "Running" : historyResult(j)],["Machine",machineLink(j.to)],["Exit code",j.rc],
        ["Started",tinyTime(j.started)],["Ended",tinyTime(j.ended)],["Duration",j.ended ? (j.ended-j.started)+"s" :
          j.state==="running" ? elapsed(j.started,d.now) : null]];
      if (j.key) rows.push(["Task",taskRef(j.key)]);
      if (j.step==="env_build") rows.push(["Build request",j.envs.join(", ") || "All environments needing a build"]);
      root.replaceChildren(back,heading("Job #"+j.id+" · "+jobType(j),j.label || j.name),
        section("Hub job",facts(rows),j.step==="env_build" ? jump("#machines","Environment status →") : jump("#transfers","Transfers →")),
        section("Output",jobLog(j.id,d.log,j.state==="running" && d.log!==null,record),h("small",null,"Latest 50 lines · up to 16 KiB")));
      const log=root.querySelector("pre");
      if (log) log.scrollTop=top ?? log.scrollHeight;
    },refused(e){
      if (e.kind!=="not_found") return false;
      root.replaceChildren(back,empty(e.message));
      return true;
    }};
  }

  function environments(m) {
    return m.environments?.length ? h("div",{class:"env-list"},m.environments.map(e =>
      h("a",{href:link("jobs",{type:"env_build",machine:m.name}),class:"env",title:"View retained build jobs"},
        h("strong",null,e.name,e.variant ? h("small",null," · "+e.variant) : null),h("span",{class:"state","data-state":e.state==="ok" ? "done" :
          ["no space","check failed","not built","spec changed"].includes(e.state) ? "failed" : "unknown"},
          e.state==="ok" ? "Ready" : e.state==="not spec-built" ? "External" : e.state || "No reading")))) :
      empty("No environment report");
  }
  function workerPanel(m) {
    return section("Workers",[
      m.workers?.length ? resourceTable(["Worker","Device","GPU","CPUs","Slots"],m.workers.map(w=>
        [w.id,w.kind?.toUpperCase(),w.gpu,w.cpus,w.slots])) : empty("No configured workers"),
      m.bundle ? h("small",null,"Installed bundle · "+m.bundle) : null,
      m.scheduler==="resident" ? [h("h3",null,"Worker jobs"),workerTable(m.worker_jobs)] : null]);
  }
  function Machines() {
    const root=h("div",{class:"stack"});
    return {root,need:()=>["summary"],paint(d){
      document.title="taskq · Machines";
      root.replaceChildren(machines(d,true),
        section("Environments",[
          d.machines.map(m=>h("div",{class:"executor"},h("div",{class:"section-title"},machineLink(m.name),
            h("small",null,m.stale ? "Reading out of date" : "Last read "+tinyTime(m.read))),environments(m)))]));
    }};
  }

  function Activity(params) {
    const root=h("div",{class:"stack"});
    const query=Object.fromEntries([...params].filter(([k,v])=>["source","site","key"].includes(k) && v));
    const set = k => v => { location.hash=link("activity",{...query,[k]:v}); };
    return {root,need:()=>["activity",query],paint(d){
      document.title="taskq · Activity";
      const issues=d.problems.map(p=>h("div",{class:"issue"},h("strong",null,p.id),h("small",null,
        [p.active ? "Active" : "Recorded",p.level,p.since ? "Since "+full(p.since) : ""].filter(Boolean).join(" · ")),h("p",null,p.text)));
      const ops=d.intents.map(i=>h("div",{class:"issue"},h("strong",null,i.kind+" #"+i.id+" "),taskRef(i.key),
        h("p",null,i.note),h("small",null,tinyTime(i.t)," · ",i.by,i.deadline ? " · Deadline "+full(i.deadline) : "")));
      const controls=d.switches.map(x=>h("div",{class:"issue"},h("strong",null,[x.name,x.target,x.value].filter(Boolean).join(" · ")),
        h("p",null,x.why),h("small",null,"Since "+tinyTime(x.t),x.until ? " · Until "+full(x.until) : " · No expiry",x.by ? " · "+x.by : "")));
      const select=(k,text,opts)=>choice(text,[["",text],...opts],query[k] || "",set(k));
      const filters=h("div",{class:"selects"},select("source","All sources",d.sources.map(x=>[x,x])),
        select("site","All machines",Object.keys(d.labels).map(k=>[k,label(k)])),Object.keys(query).length ? jump("#activity","Clear filters") : null);
      root.replaceChildren(
        h("div",{class:"split"},section("Scheduling",[
          h("p",null,"Automatic stage scheduling · ",h("strong",null,d.automatic ? "On" : "Off")),
          controls.length ? controls : empty("No active queue, pause or drain switches"),
          h("h3",null,"Pending operations"),ops.length ? ops : empty("No moves or removals pending")]),
          section("Problems",issues.length ? issues : empty("No recorded problems"),count(issues.length))),
        section("Recent events",[query.key ? taskRef(query.key) : null,
          d.events.length ? eventList(d.events) : empty("No matching events")],filters));
    }};
  }
  function eventList(events) {
    return h("ol",{class:"timeline"},events.map(e=>h("li",null,
      h("div",null,h("strong",null,[e.source,e.kind,label(e.site)].filter(Boolean).join(" · ")),
        e.at ? h("small",null,tinyTime(e.at)) : null),
      h("div",null,e.key ? taskRef(e.key) : null,h("p",null,e.message)))));
  }

  // ---------------- views, refreshing, errors ----------------
  const VIEWS = {overview: Overview, machine: Machine, tasks: Tasks, task: Task, transfers: Transfers,
    activity:Activity, jobs:Jobs, job:Job, workflows:Workflows, workflow:Workflow, machines:Machines};

  function where() {
    const raw = location.hash.replace(/^#\/?/, ""), i = raw.indexOf("?");
    const path = i < 0 ? raw : raw.slice(0, i), params = new URLSearchParams(i < 0 ? "" : raw.slice(i + 1));
    if (path === "machine" && params.get("name")) return ["machine", params];
    if (["workflows","activity","jobs","machines"].includes(path)) return [path,params];
    if (path === "workflow" && params.get("key")) return [path,params];
    if (path === "job" && params.get("job") && params.get("record")) return [path,params];
    if (path === "tasks") return ["tasks", params];
    if (path === "transfers") return ["transfers", params];
    if (path === "task" && params.get("key")) return ["task", params];
    return ["overview", params];
  }

  const docId = ([name, params]) => name + (params ? "?" + new URLSearchParams(params) : "");

  function paint(view, d) {
    const arrays = {
      overview: ["machines", "steps", "attention"], machine: ["machines"],
      tasks: ["tasks"], transfers: ["transfers"], machines:["machines"], workflows:["workflows"],
      jobs:["jobs","executors"], activity:["events","problems","intents","switches"],
    };
    if (!Number.isFinite(d.now) || !(arrays[view.name] || []).every(k => Array.isArray(d[k]))
        || (view.name === "task" && !(d.task?.key || (d.task === null && d.why && typeof d.why === "object")))) {
      throw new Refused("document", "the hub response could not be displayed");
    }
    // Only advance the reading and global legend after a successful draw.
    const now = d.now + d.age, before = {...legend}, title = document.title;
    try {
      learn(d);
      view.paint({...d, now});
      stamp(d,now);
    } catch (e) {
      Object.assign(legend, before);
      document.title = title;
      const err = new Refused("document", "the hub response could not be displayed");
      err.partial = true;
      throw err;
    }
    view.minute = Math.floor(now / 60);
  }

  function go() {
    if (S.signedOut) return;
    for (const {controller,view} of S.requests) if (view === S.view) controller.abort();
    clearCopyFeedback();
    const [name, params] = where();
    S.view = VIEWS[name](params);
    S.view.name = name;
    S.error = null;
    S.noRetry = false;
    for (const a of document.querySelectorAll(".tabs a")) {
      const on = a.dataset.view === ({machine:"machines",task:"tasks",job:"jobs",workflow:"workflows"}[name] || name);
      on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
    }
    const view = $("view");
    view.replaceChildren(S.view.root);

    const id = docId(S.view.need());
    let had = S.docs[id];
    $("updated").replaceChildren();
    view.setAttribute("aria-label", name[0].toUpperCase() + name.slice(1));
    if (had) {
      try {
        paint(S.view, had);
      } catch {
        delete S.docs[id];
        S.view.root.replaceChildren();
        had = null;
      }
    }
    view.setAttribute("aria-busy", had ? "false" : "true");
    if (!had) S.view.root.prepend(h("p", {class: "muted loading"}, "Reading the hub…"));
    window.scrollTo(0, had && S.scroll[location.hash] || 0);
    banner();
    reload();
  }

  async function reload() {
    if (S.signedOut || !S.view) return;
    const view = S.view, need = view.need(), id = docId(need);
    if (S.pending?.view === view && S.pending.id === id) return;
    clearTimeout(S.timer);
    S.timer = null;
    const seq = ++S.seq;
    S.pending = {view, id};
    $("view").setAttribute("aria-busy", "true");
    $("refresh").disabled = true;
    if (S.error) $("banner-act").disabled = true;
    let again = true;
    try {
      view.secondary?.();
      const d = await get(...need);
      if (seq !== S.seq) return;
      const changed = !d[VALIDATED];
      delete d[VALIDATED];
      const now = d.now + d.age;
      if (changed || (view.name === "overview" && view.minute !== Math.floor(now / 60))) paint(view, d);
      else {
        view.advance?.(now);
        for (const el of view.root.querySelectorAll("[data-clock]")) {
          if (el.isConnected) clocks.get(el)?.(now);
        }
        stamp(d);
      }
      if (["task","workflow","job","activity"].includes(view.name) && S.detail && S.detail !== id) delete S.docs[S.detail];
      if (["task","workflow","job","activity"].includes(view.name)) S.detail = id;
      S.docs[id] = d;
      S.error = null;
    } catch (e) {
      if (seq !== S.seq) return;
      if (e.kind === "not_found") delete S.docs[id];
      if (e.partial) {
        const previous = S.docs[id];
        try {
          if (previous) paint(view,previous);
          else view.root.replaceChildren(empty("No readable document yet"));
        } catch {
          delete S.docs[id];
          view.root.replaceChildren(empty("The previous document could not be restored"));
        }
      }
      S.error = view.refused && view.refused(e) ? null : e;
      again = !NO_RETRY.has(e.kind);
    }
    S.pending = null;
    S.noRetry = !again;
    view.root.querySelector(":scope > .loading")?.remove();
    $("refresh").disabled = false;
    $("banner-act").disabled = false;
    $("view").setAttribute("aria-busy", "false");
    banner();
    if (again) S.timer = setTimeout(tick, EVERY);
  }

  function tick() {
    S.timer = null;
    if (!document.hidden) reload();
  }

  $("refresh").replaceChildren(icon("refresh"));
  $("refresh").onclick = reload;
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && !$("refresh").disabled && !S.noRetry) reload();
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
    } else if (e.kind === "bad_request") {
      $("banner-text").textContent = "This link could not be read. Return to the task list and choose a task.";
      act.textContent = "Open task list";
      act.onclick = () => { location.hash = "#tasks"; };
    } else {
      $("banner-text").textContent = had ? `Could not refresh: ${e.message}. Showing what the hub said at ${full(had.now)}.` : `Could not read the hub: ${e.message}.`;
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
  $("find").prepend(icon("search"));
  $("find").onclick = () => {
    if (S.view?.focus) S.view.focus();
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
    if (S.signedOut) return;
    const old = new URL(e.oldURL).hash;
    S.scroll[old] = window.scrollY;
    if (where()[0] === "task") S.previous = old || "#";
    if (where()[0] === "machine") S.machineBack = old === "" || old === "#" ? "#" : "#machines";
    go();
    if (S.find) S.view?.focus?.();
    S.find = false;
  });
  go();
})();
