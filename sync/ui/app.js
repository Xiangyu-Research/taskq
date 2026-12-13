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
    if (m < 1) return "under a minute";
    if (m < 90) return m + " min";
    const hr = Math.round(m / 60);
    return hr < 48 ? hr + " h" : Math.round(hr / 24) + " days";
  }
  const time = (t, now) => h("time", {datetime: new Date(t * 1000).toISOString(), title: full(t)}, when(t, now));
  const pct = f => Math.floor(f * 100) + "%";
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
  function progress(t, now) {
    const bits = [];
    if (t.frac != null) bits.push(pct(t.frac));
    if (t.word === "overdue") bits.push(t.eta ? "expected " + when(t.eta, now) : "overdue");
    else if (t.eta && t.word === "running") bits.push("done ~" + when(t.eta, now));
    else if (t.since && t.frac == null && t.word === "running") bits.push("for " + span(now - t.since));
    return bits.join(" · ");
  }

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
    return o;
  }

  function learn(d) {
    if (d.words) {
      legend.words = Object.fromEntries(d.words);
      legend.order = d.words.map(w => w[0]);
    }
    if (d.labels) legend.labels = d.labels;
  }

  // ---------------- overview (summary) ----------------
  function Overview() {
    const root = h("div", {class: "overview"});
    let finished = false;

    function headline(d) {
      const n = d.attention.length;
      if (!d.queue_ok) return ["critical", "Hub queue unreadable"];
      return n ? ["warning", n === 1 ? "1 thing needs you" : `${n} things need you`] : ["good", "Running normally"];
    }

    function hero(d) {
      const [shape, text] = headline(d);
      document.title = "taskq · " + text.toLowerCase();
      const hours = Math.round(d.window / 3600);
      return h("section", {class: "hero"},
        h("p", {class: "headline state " + shape}, text),
        h("p", {class: "muted"}, d.checked == null ? "No pass has run yet."
          : ["As of the pass at ", time(d.checked, d.now), ` (${span(d.now - d.checked)} ago). `,
            `Last ${hours} hours: ${d.done} done, ${d.failed} failed.`]),
        finish(d));
    }

    function finish(d) {
      const f = d.finish, out = [];
      if (f.unknown) out.push(`${f.unknown} whose step has no finished run yet`);
      if (f.stuck) out.push(`${f.stuck} failed, stopped or missing inputs`);
      const but = out.length ? h("span", {class: "muted"}, ` Not counting ${out.join(" and ")}.`) : null;
      if (!f.tasks) return h("p", {class: "finish"}, "Nothing left to run.", but);
      if (f.eta == null) return h("p", {class: "finish"}, `${plural(f.tasks, "task")} left, but nothing ran in the last ${span(f.over)}, so no estimate.`, but);
      return h("p", {class: "finish"}, h("b", null, `About ${span(f.eta - d.now)} to finish the ${plural(f.tasks, "task")} left`),
        ` (around ${full(f.eta).slice(5, 10)}), at the last ${span(f.over)}' pace.`, but);
    }

    function tiles(d) {
      const total = {}, all = d.steps.reduce((n, s) => n + s.total, 0);
      for (const s of d.steps) for (const [w, n] of Object.entries(s.count)) total[w] = (total[w] || 0) + n;
      return h("nav", {class: "tiles", "aria-label": "Tasks by state"},
        legend.order.filter(w => total[w]).map(w => h("a", {class: "tile", href: link("tasks", {word: w})},
          h("span", {class: "value"}, total[w]), state(w))),
        h("a", {class: "tile", href: link("tasks", {word: "all"})}, h("span", {class: "value"}, all), h("span", {class: "state none"}, "in total")));
    }

    function attention(d) {
      if (!d.attention.length) return null;
      return h("section", null, h("h2", null, "Needs you"),
        h("ul", {class: "list attention"}, d.attention.map(a => {
          const key = a.id.startsWith("overdue:") ? a.id.slice(8) : null;
          return h("li", null, h("span", {class: "state warning", "aria-label": "needs you"}),
            h("div", null, h("p", null, key ? h("a", {href: taskLink(key)}, a.text) : a.text),
              h("p", {class: "muted small"}, a.since != null ? ["since ", time(a.since, d.now)] : null,
                a.more.length ? `${a.since != null ? " · " : ""}and ${plural(a.more.length, "more problem")} with the same cause` : null)));
        })));
    }

    function card(m, now) {
      const n = w => m.count[w] || 0, run = n("running") + n("overdue");
      const facts = [["Running", run]];
      if (m.slots != null) facts.push(["Free", `${Math.max(0, m.slots - run)} of ${m.slots}`]);
      if (m.jobs) facts.push(["Jobs", `${m.jobs.running} running, ${m.jobs.queued} queued`]);
      if (n("ready")) facts.push(["Ready", n("ready")]);
      if (n("sending")) facts.push(["Being sent", n("sending")]);
      if (n("back")) facts.push(["Coming back", n("back")]);
      const flags = [];
      if (m.paused) flags.push(h("span", {class: "state off"}, "paused: " + m.paused));
      if (m.stale) flags.push(h("span", {class: "state warning"}, m.read != null ? ["no news since ", time(m.read, now)] : "never read"));
      return h("article", {class: "card"},
        h("h3", null, m.label, flags),
        h("dl", {class: "facts"}, facts.map(([k, v]) => h("div", null, h("dt", null, k), h("dd", null, v)))),
        m.running.length ? h("ul", {class: "runs"}, m.running.map(t => h("li", null,
          h("a", {class: "key", href: taskLink(t.key)}, keyText(t.key)), t.exp ? h("span", {class: "exp"}, t.exp) : null,
          h("div", {class: t.frac != null ? "line" : "line plain"}, t.frac != null ? meter(t.frac) : null, h("span", {class: "figure"},
            t.word === "overdue" ? state("overdue", progress(t, now)) : progress(t, now)))))) : h("p", {class: "muted empty"}, "Nothing running"),
        m.held.length ? h("ul", {class: "held"}, m.held.map(x => h("li", null, state("held", "refused"), " ",
          h("a", {class: "key", href: taskLink(x.key)}, keyText(x.key)), h("span", {class: "muted"}, ` ${x.why}`)))) : null,
        m.read != null && !m.stale ? h("p", {class: "muted small read"}, "read ", time(m.read, now)) : null);
    }

    function soon(d) {
      const hours = Math.round(d.window / 3600);
      return h("section", null, h("h2", null, `Due in the next ${hours} hours`),
        d.soon.length ? h("ol", {class: "list due"}, d.soon.map(t => h("li", null, h("span", {class: "when"}, time(t.eta, d.now)),
          h("span", {class: "where"}, label(t.where)), h("a", {class: "key", href: taskLink(t.key)}, keyText(t.key)), t.exp ? h("span", {class: "exp"}, t.exp) : null)))
          : h("p", {class: "muted"}, `Nothing is expected to finish in the next ${hours} hours.`));
    }

    function stepRow(s) {
      const done = s.count.done || 0;
      const rest = legend.order.filter(w => w !== "done" && s.count[w]).map(w => `${s.count[w]} ${said(w)}`).join(", ");
      return h("tr", null, h("th", {scope: "row"}, h("a", {href: link("tasks", {step: s.step})}, s.step)),
        h("td", {class: "num"}, `${done} / ${s.total}`), h("td", {class: "share"}, meter(done / s.total)), h("td", {class: "rest"}, rest));
    }

    function steps(d) {
      const busy = d.steps.filter(s => (s.count.done || 0) < s.total), over = d.steps.filter(s => (s.count.done || 0) >= s.total);
      const table = rows => h("table", {class: "steps"}, h("thead", null, h("tr", null, h("th", {scope: "col"}, "Step"),
        h("th", {scope: "col", class: "num"}, "Done / all"), h("th", {scope: "col"}, h("span", {class: "sr"}, "Share done")),
        h("th", {scope: "col"}, "The rest"))), h("tbody", null, rows.map(stepRow)));
      const more = over.length ? h("details", {class: "finished", open: finished || !busy.length},
        h("summary", null, `${plural(over.length, "finished step")}`), table(over)) : null;
      if (more) more.addEventListener("toggle", () => { finished = more.open; });
      return h("section", null, h("h2", null, "Progress by step"), busy.length ? h("div", {class: "panel"}, table(busy)) : null, more);
    }

    return {
      root, need: () => ["summary"],
      paint(d) {
        root.replaceChildren(hero(d), tiles(d), attention(d) || "",
          h("section", null, h("h2", null, "Machines"), h("div", {class: "cards"}, d.machines.map(m => card(m, d.now)))),
          soon(d), steps(d));
      },
    };
  }

  // ---------------- every task (tasks) ----------------
  const COLS = [
    {id: "nice", name: "Nice", get: t => t.nice, num: true},
    {id: "exp", name: "Experiment", get: t => t.exp},
    {id: "key", name: "Task", get: t => t.key},
    {id: "step", name: "Step", get: t => t.step},
    {id: "word", name: "State", get: t => legend.order.indexOf(t.word)},
    {id: "where", name: "Where", get: t => t.where == null ? null : label(t.where)},
    {id: "frac", name: "Progress", get: t => t.frac, num: true},
    {id: "eta", name: "Expected done", get: t => t.eta, num: true},
    {id: "rank", name: "Queue place", get: t => t.rank, num: true},
    {id: "note", name: "Note", get: t => t.note},
  ];

  function compare(a, b) {
    if (a == null || a === "") return b == null || b === "" ? 0 : 1;
    if (b == null || b === "") return -1;
    return typeof a === "number" && typeof b === "number" ? a - b : String(a).localeCompare(String(b), undefined, {numeric: true});
  }

  const SHOWN = ["running", "ready", "pending"];

  function Tasks(params) {
    const w = params.get("word");
    const f = {q: params.get("q") || "", words: new Set(w == null ? SHOWN : w === "all" ? [] : w.split(",").filter(Boolean)), step: params.get("step") || "",
      sort: COLS.some(c => c.id === params.get("sort")) ? params.get("sort") : "", dir: params.get("dir") === "desc" ? -1 : 1};
    let doc = null, limit = PAGE, typing = null;
    const search = h("input", {type: "search", id: "search", placeholder: "Filter by task, experiment, step, machine or note", "aria-label": "Filter tasks",
      autocomplete: "off", spellcheck: "false", value: f.q});
    const chips = h("div", {class: "chips", role: "group", "aria-label": "Show tasks that are"});
    const count = h("span", {class: "muted count", "aria-live": "polite"});
    const head = h("tr");
    const body = h("tbody");
    const more = h("button", {type: "button", class: "more", hidden: true});
    const root = h("div", {class: "tasks"}, h("div", {class: "controls"}, search, chips, count),
      h("div", {class: "scroll"}, h("table", {class: "all"}, h("thead", null, head), body)), more);

    function keep() {
      const word = f.words.size === SHOWN.length && SHOWN.every(x => f.words.has(x)) ? "" : f.words.size ? [...f.words].join(",") : "all";
      history.replaceState(null, "", link("tasks", {q: f.q, word, step: f.step, sort: f.sort, dir: f.sort && f.dir < 0 ? "desc" : ""}));
    }
    function reset() {
      f.q = "";
      search.value = "";
      f.words.clear();
      f.step = "";
      limit = PAGE;
      keep();
      draw();
    }
    search.addEventListener("input", () => {
      clearTimeout(typing);
      typing = setTimeout(() => {
        f.q = search.value.trim();
        limit = PAGE;
        keep();
        draw();
      }, 120);
    });
    more.addEventListener("click", () => {
      limit += PAGE;
      draw();
    });

    function heads() {
      head.replaceChildren(...COLS.map(c => h("th", {scope: "col", class: c.num ? "num" : null,
        "aria-sort": f.sort === c.id ? (f.dir > 0 ? "ascending" : "descending") : null},
        h("button", {type: "button", onclick: () => {
          if (f.sort !== c.id) [f.sort, f.dir] = [c.id, 1];
          else if (f.dir > 0) f.dir = -1;
          else [f.sort, f.dir] = ["", 1];
          keep();
          draw();
        }}, c.name))));
    }

    function matches(t) {
      if (f.words.size && !f.words.has(t.word)) return false;
      if (f.step && t.step !== f.step) return false;
      if (!f.q) return true;
      const hay = [t.key, t.exp, t.step, t.title, label(t.where), t.where, t.note, said(t.word)].filter(Boolean).join("\n").toLowerCase();
      return f.q.toLowerCase().split(/\s+/).every(w => hay.includes(w));
    }

    function order(rows) {
      const col = COLS.find(c => c.id === f.sort);
      const byState = (a, b) => compare(legend.order.indexOf(a.word), legend.order.indexOf(b.word)) || compare(label(a.where), label(b.where))
        || compare(a.key, b.key);
      const byNice = (a, b) => compare(a.nice, b.nice) || compare(a.rank, b.rank) || byState(a, b);
      return rows.map((t, i) => [t, i]).sort(([a, i], [b, j]) => {
        if (!col) return byNice(a, b) || i - j;
        const x = col.get(a), y = col.get(b);
        if (x == null || x === "" || y == null || y === "") return compare(x, y) || byState(a, b);
        return f.dir * compare(x, y) || byState(a, b) || i - j;
      }).map(([t]) => t);
    }

    function chip(text, pressed, onclick, extra) {
      return h("button", {type: "button", class: "chip" + (extra ? " " + extra : ""), "aria-pressed": pressed ? "true" : "false", onclick}, text);
    }

    function draw() {
      heads();
      if (!doc) return;
      const n = {};
      for (const t of doc.tasks) n[t.word] = (n[t.word] || 0) + 1;
      chips.replaceChildren(chip("all", !f.words.size, () => {
        f.words.clear();
        limit = PAGE;
        keep();
        draw();
      }), ...legend.order.filter(w => n[w] || f.words.has(w)).map(w => chip([state(w), h("span", {class: "n"}, n[w] || 0)], f.words.has(w), () => {
        f.words.has(w) ? f.words.delete(w) : f.words.add(w);
        limit = PAGE;
        keep();
        draw();
      })), f.step ? chip(["step ", h("b", null, f.step), h("span", {"aria-hidden": "true"}, " ×")], true, () => {
        f.step = "";
        limit = PAGE;
        keep();
        draw();
      }, "step") : "");
      const rows = order(doc.tasks.filter(matches)), now = doc.now;
      count.textContent = rows.length === doc.tasks.length ? "" : `${rows.length} of ${doc.tasks.length} tasks`;
      body.replaceChildren(...rows.slice(0, limit).map(t => h("tr", null,
        h("td", {class: "num"}, t.nice != null ? t.nice : ""),
        h("td", {class: "exp"}, t.exp || ""),
        h("td", {class: "key"}, h("a", {href: taskLink(t.key)}, keyText(t.key))),
        h("td", null, t.step),
        h("td", null, state(t.word)),
        h("td", null, label(t.where)),
        h("td", {class: "progress"}, t.frac != null ? h("div", {class: "line"}, meter(t.frac), h("span", {class: "figure"}, pct(t.frac))) : ""),
        h("td", {class: "when"}, t.eta != null && (t.word === "running" || t.word === "overdue") ? time(t.eta, now) : ""),
        h("td", {class: "num"}, t.rank != null ? h("span", {title: `nice ${t.nice}`}, "#" + t.rank) : ""),
        h("td", {class: "note"}, t.note ? h("span", {title: t.note}, t.note) : ""))));
      if (!rows.length) {
        body.append(h("tr", {class: "nothing"}, h("td", {colspan: COLS.length}, "No task matches. ",
          h("button", {type: "button", class: "linkish", onclick: reset}, "Clear the filters"))));
      }
      const left = rows.length - limit;
      more.hidden = left <= 0;
      more.textContent = left > 0 ? `Show ${Math.min(PAGE, left)} more (${left} not shown)` : "";
    }

    return {
      root, need: () => ["tasks"],
      focus: () => search.focus(),
      paint(d) {
        doc = d;
        document.title = "taskq · tasks";
        draw();
      },
      start: draw,
    };
  }

  // ---------------- one task (task) ----------------
  function Task(params) {
    const key = params.get("key");
    const copy = h("button", {type: "button", class: "copy", onclick: async () => {
      try {
        await navigator.clipboard.writeText(key);
        copy.textContent = "Copied";
      } catch (e) {
        copy.textContent = "Copy failed";
      }
      setTimeout(() => { copy.textContent = "Copy key"; }, 1500);
    }}, "Copy key");
    const body = h("div", {class: "task-body"}, h("p", {class: "muted"}, "Reading…"));
    const root = h("div", {class: "task"}, h("p", {class: "crumbs"}, h("a", {href: "#tasks"}, "← Tasks")),
      h("div", {class: "task-head"}, h("h1", {class: "key"}, keyText(key)), copy), body);

    function facts(t, now) {
      const rows = [["State", state(t.word)]];
      if (t.where) rows.push(["Where", label(t.where)]);
      if (t.frac != null) rows.push(["Progress", h("span", {class: "line"}, meter(t.frac), h("span", {class: "figure"},
        pct(t.frac) + (t.epochs != null && t.total ? ` · ${t.epochs} of ${t.total} rounds` : "")))]);
      else if (t.epochs != null) rows.push(["Rounds", t.total ? `${t.epochs} of ${t.total}` : String(t.epochs)]);
      if (t.eta != null && (t.word === "running" || t.word === "overdue")) rows.push(["Expected done", [time(t.eta, now), ` (${t.eta >= now ? "in " + span(t.eta - now) : span(now - t.eta) + " ago"})`]]);
      if (t.since != null) rows.push(["Running since", [time(t.since, now), ` (${span(now - t.since)})`]]);
      if (t.last != null) rows.push(["Latest progress", [time(t.last, now), ` (${span(now - t.last)} ago)`]]);
      if (t.rank != null) rows.push(["Hub queue", `place ${t.rank} among unfinished tasks, nice ${t.nice}`]);
      else if (t.nice != null) rows.push(["Hub queue", `nice ${t.nice}`]);
      if (t.exp) rows.push(["Experiment", t.exp]);
      rows.push(["Step", t.step]);
      if (t.note) rows.push(["Note", t.note]);
      return h("dl", {class: "facts wide"}, rows.map(([k, v]) => h("div", null, h("dt", null, k), h("dd", null, v))));
    }

    return {
      root, need: () => ["task", {key}],
      paint(d) {
        document.title = "taskq · " + key.split("/").slice(-3).join("/");
        body.replaceChildren(d.task ? facts(d.task, d.now) : "",
          h("h2", null, "Why it is where it is"), h("pre", {class: "page"}, d.page),
          h("p", {class: "muted small"}, "What ", h("code", null, "taskq show"), " prints, read at ", time(d.now, d.now), "."));
      },
      refused(e) {
        if (e.kind !== "not_found") return false;
        document.title = "taskq · no such task";
        copy.hidden = true;
        body.replaceChildren(h("p", null, e.message + "."), h("p", null, h("a", {href: link("tasks", {word: "all"})}, "See every task")));
        return true;
      },
    };
  }

  // ---------------- data transfers (transfers) ----------------
  function size(b) {
    return b >= 1e12 ? (b / 1e12).toFixed(2) + " TB" : b >= 1e9 ? (b / 1e9).toFixed(1) + " GB" : Math.round(b / 1e6) + " MB";
  }
  const rate = r => (r / 1e6).toFixed(1) + " MB/s";

  function Transfers() {
    const root = h("div", {class: "transfers"});

    function card(x, now) {
      const facts = [["Speed now", x.speed != null ? rate(x.speed) : "not measured yet"]];
      if (x.average != null) facts.push(["Batch average", rate(x.average)]);
      facts.push(["Sent so far", `${size(x.sent)}${x.batches ? `, ${plural(x.batches, "batch", "batches")} done` : ""}`]);
      if (x.started != null) facts.push(["Running since", [time(x.started, now), ` (${span(now - x.started)})`]]);
      if (x.last != null) facts.push(["Latest reading", [time(x.last, now), ` (${span(now - x.last)} ago)`]]);
      return h("article", {class: "card"},
        h("h3", null, state("sending", x.label || x.name), x.to ? h("span", {class: "muted"}, label(x.to)) : null),
        x.total ? h("div", {class: "line"}, meter(x.moved / x.total), h("span", {class: "figure"}, `${size(x.moved)} of ${size(x.total)} in this batch`))
          : h("p", {class: "muted empty"}, "Getting ready to send"),
        h("dl", {class: "facts"}, facts.map(([k, v]) => h("div", null, h("dt", null, k), h("dd", null, v)))),
        h("p", {class: "muted small"}, h("code", null, `taskq jobs log ${x.id}`), " shows its log"));
    }

    return {
      root, need: () => ["transfers"],
      paint(d) {
        const n = d.transfers.length;
        document.title = "taskq · " + (n ? plural(n, "transfer") + " running" : "no transfers");
        root.replaceChildren(h("section", {class: "hero"},
          h("p", {class: "headline state " + (n ? "run" : "idle")}, n ? plural(n, "transfer") + " running" : "No transfers running"),
          h("p", {class: "muted"}, "Read at ", time(d.now, d.now), ". Speed now is over the last minute or so.")),
          n ? h("section", null, h("div", {class: "cards"}, d.transfers.map(x => card(x, d.now)))) : "");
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
    if (S.view.start) S.view.start();
    const had = S.docs[docId(S.view.need())];
    if (had) S.view.paint(had);
    view.setAttribute("aria-busy", had ? "false" : "true");
    if (!had && name !== "task") S.view.root.prepend(h("p", {class: "muted loading"}, "Reading the hub…"));
    window.scrollTo(0, had && S.scroll[location.hash] || 0);
    banner();
    refresh();
  }

  async function refresh() {
    clearTimeout(S.timer);
    S.timer = null;
    const view = S.view, need = view.need(), id = docId(need), seq = ++S.seq;
    let again = true;
    try {
      const d = await get(...need);
      if (seq !== S.seq) return;
      S.docs[id] = d;
      S.error = null;
      learn(d);
      view.root.querySelector(":scope > .loading")?.remove();
      view.paint(d);
    } catch (e) {
      if (seq !== S.seq) return;
      view.root.querySelector(":scope > .loading")?.remove();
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
    else refresh();
  }

  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && S.missed) {
      S.missed = false;
      refresh();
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
      act.onclick = refresh;
    }
    b.hidden = false;
  }

  document.addEventListener("keydown", e => {
    if (e.key === "/" && S.view && S.view.focus && !/^(input|textarea|select)$/i.test(document.activeElement.tagName)) {
      e.preventDefault();
      S.view.focus();
    }
  });

  window.addEventListener("hashchange", e => {
    S.scroll[new URL(e.oldURL).hash] = window.scrollY;
    go();
  });
  go();
})();
