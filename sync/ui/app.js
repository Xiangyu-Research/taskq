"use strict";
(() => {
  const API = "api/v10/", SPEAKS = 10, LIVE = 1500, EVERY = 5000, GPU_EVERY = 30000, REQUEST_MAX = 20000, PAGE = 200, NO_RETRY = new Set(["signed_out", "version", "not_found", "bad_request"]);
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
  function roughly(sec) {
    const s = Math.abs(sec);
    return s < 60 ? "不到 1 分钟" : s < 3600 ? Math.round(s / 60) + " 分钟" : s < 172800 ? Math.round(s / 3600) + " 小时" : Math.round(s / 86400) + " 天";
  }
  const relative = (t, now) => t == null ? "—" : clock(h("time", {title:full(t)}), now, at => roughly(t - at) + (t > at ? "后" : "前"));
  function span(sec) {
    const m = Math.round(Math.max(0, sec) / 60);
    if (sec < 60) return "不到 1 分钟";
    if (m < 60) return m + " 分钟";
    const hr = Math.floor(m / 60);
    return hr < 48 ? hr + " 小时" + (m % 60 ? " " + m % 60 + " 分钟" : "") :
      Math.floor(hr / 24) + " 天" + (hr % 24 ? " " + hr % 24 + " 小时" : "");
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
  const said = w => glossary[w] || legend.words[w] || w;
  const state = w => h("span", {class:"state", "data-state":w}, said(w));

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
    const error = new Refused("signed_out", text || "登录已失效");
    if (S.signedOut) return error;
    S.signedOut = true;
    S.seq++;
    clearTimeout(S.timer);
    S.timer = S.pending = S.detail = null;
    S.docs = {};
    S.scroll = {};
    S.noRetry = true;
    for (const {controller} of S.requests) controller.abort();
    S.requests.clear();
    clearCopyFeedback();
    Object.assign(legend, {words:{}, order:[], labels:{}, hub:null});
    S.view?.root.replaceChildren();
    S.view = null;
    $("view").replaceChildren(h("p", {class:"muted"}, "请登录后查看任务。"));
    $("view").setAttribute("aria-busy", "false");
    $("banner-act").disabled = false;
    history.replaceState(null, "", location.pathname + location.search);
    document.title = "登录已失效";
    S.error = error;
    banner();
    return error;
  }

  async function read(name, params, signal) {
    const q = params ? new URLSearchParams(params).toString() : "";
    const previous = S.docs[docId([name,params])], headers = {Accept:"application/json"};
    if (previous?.etag && !S.error) headers["If-None-Match"] = previous.etag;
    let r, o = null;
    try {
      r = await fetch(API + name + (q ? "?" + q : ""), {headers, cache:"no-store", credentials:"same-origin",
        redirect:"manual", signal});
    } catch (e) {
      throw S.signedOut ? new Refused("signed_out", "登录已失效") : new Refused("offline", "无法连接调度中心");
    }
    if (signal.aborted) throw new Refused("aborted", "已取消读取调度中心数据");
    if (r.type === "opaqueredirect" || r.status === 401 || r.status === 403) throw endSession();
    const etag = r.headers.get("ETag"), age = Number(r.headers.get("Age") ?? NaN);
    const valid = Number.isFinite(age) && age >= 0;
    const stamp = {etag,age:valid ? age : 0,stale:!valid || r.headers.get("X-Taskq-Stale") === "1",received:performance.now()};
    if (r.status === 304) {
      if (!etag || etag !== headers["If-None-Match"] || !valid)
        throw new Refused("document", "调度中心未确认当前数据版本");
      return {...previous,...stamp,[VALIDATED]:true};
    }
    if ((r.headers.get("Content-Type") || "").startsWith("application/json")) {
      try { o = await r.json(); } catch {}
    }
    if (signal.aborted) throw new Refused("aborted", "已取消读取调度中心数据");
    if (o?.error?.kind === "signed_out") throw endSession();
    if (o?.error) {
      const {kind,text} = o.error;
      const missing = {task:"未找到该任务",job:"作业记录已变更或已移除"};
      const errors = {not_found:missing[name] || "未找到记录", bad_request:"链接参数无效", timeout:"请求调度中心超时",
        not_allowed:"不支持此请求方式", version:"调度中心接口版本不匹配"};
      const failed = {summary:"无法读取队列概览",task:"无法读取任务详情",tasks:"无法读取任务列表",
        transfers:"无法读取传输记录",jobs:"无法读取作业列表",job:"无法读取作业记录",activity:"无法读取调度历史"};
      if (kind === "failed" && /^hub queue unavailable/i.test(text))
        throw new Refused(kind, "调度中心队列不可用，无法确认任务信息");
      throw new Refused(kind, errors[kind] || failed[name] || "调度中心暂时无法提供数据");
    }
    // The protected gateway answers with an empty 404, while document-level
    // not_found is a typed refusal. Hide cached content if identity cannot be verified.
    if (r.status === 404 && !o) throw endSession("调度中心无法验证当前会话");
    if (!r.ok) throw new Refused("failed", `调度中心返回状态码 ${r.status}`);
    if (!o || typeof o !== "object") throw new Refused("document", "无法读取调度中心的响应");
    const v = name ? o.version : o.api;
    if (v !== SPEAKS) throw new Refused("version", `调度中心接口版本为 ${v ?? "未知"}，页面接口版本为 ${SPEAKS}`);
    return {...o,...stamp};
  }

  async function get(name, params) {
    if (S.signedOut) throw new Refused("signed_out", "登录已失效");
    const controller = new AbortController();
    const request = {controller, view:S.view};
    S.requests.add(request);
    let timer;
    try {
      return await Promise.race([read(name, params, controller.signal), new Promise((resolve, reject) => {
        controller.signal.addEventListener("abort", () => reject(S.signedOut
          ? new Refused("signed_out", "登录已失效")
          : new Refused("aborted", "已取消读取调度中心数据")), {once:true});
        timer = setTimeout(() => {
          reject(new Refused("timeout", "请求调度中心超时"));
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
      legend.words = Object.fromEntries(d.words.map(([key,text]) => [key,glossary[text] || text]));
      legend.order = d.words.map(w => w[0]);
    }
    if (d.labels) legend.labels = d.labels;
    legend.hub = d.hub;
  }

  // Keep the console self-contained under the Hub's content security policy.
  const paths = {
    search: "M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 0 1 15 0ZM16 16l5 5",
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
  const fmt = n => n.toLocaleString("zh-CN");
  const count = n => h("span", {class:"muted"}, "(" + fmt(n) + ")");
  const jump = (href, text) => h("a", {class:"jump", href}, text);
  const active = ["running", "overdue"], underway = ["sending", ...active];
  const taskList = (words, extra) => link("tasks", {word:words.join(",") || "all", ...extra});
  function notice(text, action) {
    return h("div", {class:"notice"}, icon("alert"), h("div", null, text), action);
  }
  const stepTitle = value => value?.replace(/, step (\d+)\/(\d+)(?: \((.*)\))?$/, (_,i,n,name) =>
    ` · 第 ${i} 步，共 ${n} 步` + (name ? " · " + name : ""));
  const stepNames = {train:"训练", training:"训练", eval:"评估", evaluation:"评估", score:"评分", predict:"预测",
    test:"测试", validate:"验证", inference:"推理", preprocess:"预处理", postprocess:"后处理"};
  const stepName = value => Object.hasOwn(stepNames,value) ? stepNames[value] : value?.replace(/^Step (\d+)$/, "第 $1 步");
  // Workspace keys identify submissions in API calls and links, never display labels.
  const shortGroup = path => path?.split("/").filter(Boolean).at(-1);
  function taskName(t) {
    for (const name of [t.stage_title,stepTitle(t.title)]) {
      if (name && name !== t.key && !name.startsWith("/") && !name.includes("/jobs/")) return name;
    }
    return t.key && !/[\\/@]/.test(t.key) ? t.key : "—";
  }
  function taskText(text, task) {
    if (task?.key) text = text.replaceAll(task.key,() => taskName(task));
    return text.replace(/(?:[\w.+-]+\/){2,}[\w.+-]+@\d+/gu,"—");
  }
  function identity(t) {
    const name = taskName(t);
    const group = t.phase || t.group?.includes("/") ? null : t.group;
    const sub = [t.phase || (!t.title && !t.stage_title && stepName(shortGroup(t.step))), group]
      .filter(v => v && v !== name);
    return h("a", {class:"identity", href:taskLink(t.key), title:name, "aria-label":name},
      h("strong", null, keyText(name)), sub.length ? h("small", null, sub.join(" · ")) : null);
  }

  const progressValue = t => ["done","back"].includes(t.word) ? 1 : Number.isFinite(t.frac) ? t.frac : null;
  function progress(t, now) {
    const frac = progressValue(t);
    if (t.word === "done") return h("span",null,"100%");
    if (frac == null) return h("span", {class:"muted"}, t.since && active.includes(t.word) ? ["已运行 ",elapsed(t.since,now)] : "—");
    return h("div", {class:"line", title:t.total ? `${t.epochs} / ${t.total}` : null}, meter(frac), pct(frac));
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
      const attempt = {pending:true,label:"正在复制…",buttons:new Set([copy,...(previous?.buttons || [])])};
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
      attempt.timer = setTimeout(() => finish("复制失败"),REQUEST_MAX);
      try {
        await navigator.clipboard.writeText(value);
        finish("已复制");
      } catch {
        finish("复制失败");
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

  function metrics(d, n) {
    const sum = words => words.reduce((a,w) => a + (n[w] || 0), 0);
    const f = d.finish, left = n.all - (n.done || 0);
    const metric = (title, value, words, hint) => h(words ? "a" : "div", {class:"metric", title:hint, href:words ? taskList(words) : null},
      h("span", {class:"metric-name"}, title), h("strong", null, d.queue_ok ? value : "—"));
    const partial = f.unknown || f.stuck;
    const hint = "已估算 " + fmt(f.tasks || 0) + " 个任务，缺少估算 " + fmt(f.unknown || 0) + " 个，受阻 " + fmt(f.stuck || 0) + " 个";
    const duration = f.eta > d.now ? span(f.eta - d.now) + (partial ? "（部分）" : "") :
      f.tasks || f.unknown ? "未知" : f.stuck ? "受阻" : left ? "未知" : "已完成";
    return h("section", {class:"panel metrics", "aria-label":"队列统计"},
      metric("运行中", fmt(sum(active)), underway),
      metric("已就绪", fmt(n.ready || 0), ["ready"]),
      metric("未分配", fmt(n.pending || 0), ["pending"]),
      metric("预计剩余时间", duration, null, hint));
  }

  function alertText(text) {
    return (text || "").replace(/^Store results last checked: never$/, "尚未检查存储端结果")
      .replace(/^its bundle (.+) cannot read the spec \((.+)\); waits for its next bundle(?:, since (.+))?$/,
        (_,bundle,error,since) => `软件包 ${bundle} 无法读取配置（${error}），等待更新软件包${since ? "，开始于 " + since : ""}`)
      .replace(/^Store results last checked: (.+)$/, "上次检查存储端结果的时间为 $1")
      .replace(/^(.+) on (.+): no activity observed for (\d+) min\. Still running\.$/, "$1 在 $2 上仍在运行，已有 $3 分钟未检测到活动。")
      .replace(/^(.+) on (.+): past its estimated finish \((.+?)\)/, "$1 在 $2 上已超过预计完成时间 $3")
      .replace(/, last progress (.+)$/, "，上次进展时间为 $1")
      .replace(/^no news from (.+) for ([\d.]+) (min|h|days) \(last recorded (.+)\)$/, (_,name,n,unit,at) =>
        `${name} 已有 ${n} ${{min:"分钟",h:"小时",days:"天"}[unit]}未更新，上次记录于 ${at}`)
      .replace(/ \(\+(\d+) more with the same cause\)$/, "（另有 $1 个同类问题）")
      .replace(/^Cannot read the task queue on (.+), so its jobs are unknown$/, "无法读取 $1 的任务队列，作业状态未知")
      .replace(/^Cannot read the status of (.+) \((.+)\)\. Job status is unknown$/, "无法读取 $1 的状态（$2），作业状态未知")
      .replace(/^(.+) has only (.+) left; if the disk fills, jobs and backups fail$/, "$1 仅剩 $2，磁盘占满后作业和备份将失败")
      .replace(/^GPU usage logging on (.+) stopped \(does not affect jobs\)$/, "$1 已停止记录 GPU 使用情况，不影响作业")
      .replace(/^(.+): every eligible executor skipped it$/, "$1 已被所有候选机器跳过")
      .replace(/^(.+): no eligible executor has enough disk space$/, "$1 的所有候选机器都缺少磁盘空间");
  }

  function attention(d, n) {
    const blocked = [...problemWords,"unobserved"].filter(w => n[w]);
    const machineIssues = d.machines.filter(m => m.paused || m.stale || m.held.length);
    const issues = d.attention.map(a => {
      const key = /^(?:idle|overdue):(.+)$/.exec(a.id)?.[1];
      const text = taskText(alertText(a.text),key && (d.running.find(t => t.key === key) || {key}));
      return notice([key ? h("a", {href:taskLink(key)}, text) : text,
        a.since ? h("span", {class:"muted"}, " · 开始于 ", time(a.since, d.now)) : null]);
    });
    if (d.checked && d.now - d.checked > 900) issues.unshift(notice("距上次调度已过去 " + span(d.now - d.checked) + "，数据可能已过期。"));
    if (!d.queue_ok) issues.unshift(notice("调度中心队列不可用，任务统计可能不完整。"));
    if (blocked.length) {
      const facts = blocked.map(w => `${said(w)} ${n[w]} 个`);
      issues.push(notice(facts.join(" · ")));
    }
    if (!issues.length && machineIssues.length) issues.push(notice("请检查机器 · " + machineIssues.map(m => m.label).join(", ")));
    return issues;
  }

  function drains(m) {
    return (m.drains || []).map(x=>[x.target,x.scheduled ? "当前不在运行时段" :
      x.value==="soft" ? "完成当前任务后停止" : "停止接收新任务",x.until ? "至 "+full(x.until) : null].filter(Boolean).join(" · "));
  }

  // GPU use for the machine cards: each machine's resources, read in the background and kept for a while.
  const gpuRead = new Map();
  let gpuShown = [];
  function gpuFigures(name) {
    const read = gpuRead.get(name), r = read?.resources;
    const jobs = read?.stats?.filter(j => j.gpu_util != null || j.gpu_used != null);
    const gpus = r?.gpus?.length ? r.gpus : jobs?.length ? jobs.map(j => ({util:j.gpu_util, used:j.gpu_used, total:j.gpu_total})) : null;
    const util = gpus?.filter(g => g.util != null) || [], mem = gpus?.filter(g => g.used != null && g.total) || [];
    return {util:util.length ? Math.round(util.reduce((s,g) => s + g.util,0) / util.length) + "%" : "—",
      memory:mem.length ? gib(mem.reduce((s,g) => s + g.used,0)) + " / " + gib(mem.reduce((s,g) => s + g.total,0)) + " GiB" : "—"};
  }
  function gpuCell(name, text, tag) {
    const e = h(tag, {class:"gpu-use"}, text(name));
    gpuShown.push([name,e,text]);
    return e;
  }

  // A list as aligned columns: every row shares the column widths, spare room goes evenly between columns.
  function gridTable(kind, columns, headings, rows) {
    const table = h("div",{class:"grid-table " + kind},h("div",{class:"grid-row headings"},headings.map(x => h("span",null,x))),...rows);
    table.style.gridTemplateColumns = columns;
    return table;
  }
  function gridRow(title, cells, open) {
    const go = e => {
      if (e.type === "keydown" && e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      open();
    };
    return h("div",{class:"grid-row",role:"button",tabindex:0,"aria-label":title,onclick:go,onkeydown:go},
      cells.map(([name,body,kind]) => h("span",{class:"cell" + (kind ? " " + kind : "")},h("small",null,name),body)));
  }
  const bar = (done, all, text) => h("span",{class:"line"},meter(all > 0 ? Math.min(1,done / all) : 0),h("span",null,text));

  function machineTable(d) {
    gpuShown = [];
    readGpus(d);
    const rows = d.machines.map(m => {
      const known = d.queue_ok && !m.stale;
      const status = m.paused ? "已暂停" : m.stale ? "数据已过期" : !d.queue_ok ? "状态未知" : "正常";
      return gridRow(m.label,[["机器",h("strong",null,m.label),"lead"],["状态",status],
        ["运行中",known ? fmt(m.running.length) : "—"],
        ["已就绪",known ? fmt(m.count.ready || 0) : "—"],
        ["容量",m.scheduler === "slurm" ? (m.jobs && !m.stale ? `运行 ${m.jobs.running} · 排队 ${m.jobs.queued}` : "—") :
          m.free_slots == null ? "—" : `空闲 ${m.free_slots} / ${m.slots}`],
        ["GPU 利用率",gpuCell(m.name,n => gpuFigures(n).util,"span")],
        ["显存",gpuCell(m.name,n => gpuFigures(n).memory,"span")]],() => openMachine(m.name,d));
    });
    return rows.length ? gridTable("machine-table","repeat(7,max-content)",
      ["机器","状态","运行中","已就绪","容量","GPU 利用率","显存"],rows) : empty("尚未配置机器");
  }
  function readGpus(d) {
    const now = performance.now();
    for (const m of d.machines) {
      const was = gpuRead.get(m.name);
      if (m.paused || (was && (was.reading || now - was.at < GPU_EVERY))) continue;
      gpuRead.set(m.name,{...was, reading:true, at:now});
      get("summary",{machine:m.name}).then(read => {
        const r = read.machines?.find(x => x.name === m.name);
        gpuRead.set(m.name,{resources:r?.resources ?? null, stats:r?.worker_stats ?? null, at:performance.now()});
      }).catch(() => gpuRead.set(m.name,{...gpuRead.get(m.name), reading:false, at:performance.now()}))
        .finally(() => gpuShown.forEach(([name,e,text]) => {
          if (name === m.name) e.textContent = text(m.name);
        }));
    }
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

  function remember(changes) {
    history.replaceState({...history.state, ...changes}, "");
  }

  function backLink(fallback) {
    const previous = history.state?.from;
    const href = previous || fallback;
    const label = {tasks:"任务", machines:"机器", machine:"机器详情",task:"任务详情",
      activity:"事件",transfers:"传输"}[href.slice(1).split("?")[0]] || "概览";
    return h("a",{class:"jump back",href,onclick:e=>{
      if (previous && !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey) {
        e.preventDefault();
        history.back();
      }
    }},"← ",label);
  }

  // Keep one question open per entity. Re-read using exactly the scope requested.
  function disclosure(key, groups, links=[]) {
    const current = history.state?.entity === key && history.state?.panel;
    const tabs = h("div",{class:"tools"},Object.keys(groups).map(name =>
      h("button",{type:"button","aria-expanded":String(current===name),"aria-label":name,
        onclick:()=>{
          const id=docId(S.view.need()), cached=S.docs[id];
          remember({entity:key,panel:current===name ? null : name});
          if (id===docId(S.view.need()) && cached) {
            paint(S.view,{...cached,age:cached.age+(performance.now()-cached.received)/1000});
            return;
          }
          S.view.redraw=true;
          if (S.pending?.view !== S.view || S.pending.id !== docId(S.view.need())) reload();
        }},name)),links);
    return h("div",{class:"disclosure"},tabs,
      Object.hasOwn(groups,current) ? h("div",{class:"answer stack"},groups[current]()) : null);
  }

  // Events of one machine or task, read in place: the latest page first, earlier pages appended on request.
  function eventFeed(query, redraw) {
    const feed = {events:null, next:null, now:0, reading:false, failed:false};
    feed.read = async (more = false) => {
      if (feed.reading) return;
      feed.reading = true;
      try {
        const read = await get("activity",more && feed.next ? {...query,cursor:feed.next} : query);
        feed.now = read.now + read.age;
        const fresh = read.events || [];
        if (more) feed.events = [...(feed.events || []),...fresh];
        else {
          const known = new Set(fresh.map(e => e.id));
          const older = (feed.events || []).filter(e => !known.has(e.id) && fresh.length && e.at < fresh.at(-1).at);
          feed.events = [...fresh,...older];
        }
        if (more || feed.next === null) feed.next = read.next || null;
        feed.failed = false;
      } catch {
        feed.failed = feed.events === null;
      } finally {
        feed.reading = false;
      }
      redraw();
    };
    feed.view = title => section(title,feed.events === null ? empty(feed.failed ? "无法读取事件" : "正在读取事件…") :
      [feed.events.length ? eventList(feed.events,feed.now) : empty("暂无事件"),
        feed.next ? btn("more",feed.reading ? "正在读取…" : "更早的事件",() => feed.read(true)) : null]);
    return feed;
  }

  const shownMachine = {name:null, doc:null, timer:null,
    closed() { clearTimeout(this.timer); Object.assign(this,{name:null,doc:null,timer:null}); }};
  function drawMachine() {
    const d = shownMachine.doc, name = shownMachine.name, dialog = popupFor(shownMachine,"机器详情");
    const m = d?.machines.find(m => m.name === name);
    if (!m) return dialog.replaceChildren(closeBar("机器详情",dialog),empty(d ? "该机器已从配置中移除" : "正在读取机器详情…"));
    const cluster = m.scheduler === "slurm", detailed = m.workers != null;
    const warnings = (m.environments || []).filter(e=>!["ok","not spec-built","building"].includes(e.state));
    const scroll = dialog.scrollTop;
    dialog.replaceChildren(...[closeBar(m.label,dialog),
      ...[...drains(m), m.stale && (m.read ? ["数据已过期，上次读取 ",time(m.read,d.now)] : "暂无报告"),
        m.count.unobserved && "部分任务状态待确认",m.count.stopping && "有任务正在停止",
        ...warnings.map(e=>e.name+" · "+said(e.state))].filter(Boolean).map(t=>notice(t)),
      ...m.held.map(t=>notice(["暂缓执行 · ",taskRef(t)," · ",taskText(alertText(t.why),t)])),
      ...(cluster ? (detailed ? [section("我的作业",m.worker_stats ? clusterJobs(m.worker_stats,d.now) : slurmTable(m.squeue)),
        m.worker_stats ? section("资源占用",clusterUse(m.worker_stats)) : null,
        section("任务",runningTasks(m,d.now))] : [empty("正在读取机器详情…")]) :
        detailed ? [section("GPU 占用",gpuUse(m)),section("CPU 与内存",hostUse(m)),
          section("任务",d.queue_ok ? runningTasks(m,d.now) : empty("无法获取运行中的任务"))] : [empty("正在读取机器详情…")]),
      ].filter(x => x != null && x !== false));
    dialog.scrollTop = scroll;
  }
  async function readMachine() {
    const name = shownMachine.name;
    clearTimeout(shownMachine.timer);
    try {
      const read = await get("summary",{machine:name});
      if (shownMachine.name !== name) return;
      shownMachine.doc = {...read, now:read.now + read.age};
      const here = read.machines?.find(m => m.name === name);
      gpuRead.set(name,{resources:here?.resources ?? null, stats:here?.worker_stats ?? null, at:performance.now()});
    } catch {
      if (shownMachine.name !== name) return;
    }
    drawMachine();
    shownMachine.timer = setTimeout(readMachine,EVERY);
  }
  function openMachine(name, d) {
    const dialog = popupFor(shownMachine,"机器详情");
    Object.assign(shownMachine,{name, doc:d || null});
    drawMachine();
    openPopup(dialog);
    readMachine();
  }

  // A Slurm executor's worker jobs: allocations, where each runs and how long it has left.
  function clusterJobs(jobs, now) {
    const ordered = [...jobs].sort((a,b) => (a.state === "RUNNING" ? 0 : 1) - (b.state === "RUNNING" ? 0 : 1) ||
      (b.elapsed || 0) - (a.elapsed || 0) || compare(a.start_eta ?? Infinity,b.start_eta ?? Infinity));
    return resourceTable(["作业","状态","节点","已运行","剩余时限","预计开始"],ordered.map(j => {
      const running = j.state === "RUNNING";
      return [j.job,running ? "运行中" : j.state === "PENDING" ? "排队 · " + (slurmReasons[j.reason] || j.reason || "原因未知") : slurmState(j.state),j.node || "—",
        running ? durationText(j.elapsed) : "—",j.left != null ? durationText(j.left) : "—",
        running ? "—" : j.start_eta ? relative(j.start_eta,now) : "无法预测"];
    }));
  }
  function runningTasks(m, now) {
    const cluster = m.scheduler === "slurm";
    const job = new Map((m.worker_stats || []).flatMap(j => (j.tasks || []).map(k => [k,cluster ? j.job : j.gpu != null ? "GPU " + j.gpu : j.job])));
    const rows = [...m.running].sort((a,b) => compare(a.eta,b.eta));
    return rows.length ? resourceTable(["任务",cluster ? "作业" : "GPU","进度","开始","结束"],rows.map(t => {
      const frac = progressValue(t);
      return [taskRef(t),job.get(t.key) || "—",
        frac == null ? "—" : h("span",{class:"line"},meter(frac),h("span",null,pct(frac))),
        relative(t.since,now),t.eta ? h("span",{class:"muted"},relative(t.eta,now)) : "—"];
    })) : empty("暂无运行中的任务");
  }
  function gpuUse(m) {
    const gpus = m.resources?.gpus;
    return gpus?.length ? resourceTable(["GPU","型号","显存","利用率","温度"],gpus.map(g => ["GPU " + g.index,g.name,
      g.used != null ? [gib(g.used)," / ",gib(g.total)," GiB"] : "—",g.util != null ? g.util + "%" : "—",
      g.temperature != null ? g.temperature + " °C" : "—"])) : empty(gpus ? "这台机器没有 GPU" : "暂无 GPU 信息");
  }
  function hostUse(m) {
    const r = m.resources;
    if (!r) return empty("暂无 CPU 与内存信息");
    return resourceTable(["CPU 利用率","CPU 核数","1 分钟负载","内存","磁盘可用"],[[r.cpu != null ? r.cpu + "%" : "—",r.cpus ?? "—",
      r.load?.[0] != null ? r.load[0].toFixed(1) : "—",
      r.memory && r.available != null ? [gib((r.memory - r.available) / 2**20)," / ",gib(r.memory / 2**20)," GiB"] : "—",
      m.free != null ? size(m.free) : "—"]]);
  }
  function clusterUse(jobs) {
    const pair = (a, b, unit) => [a," / ",b ?? "—"," ",unit];
    const running = jobs.filter(j => j.state === "RUNNING").sort((a,b) => (b.elapsed || 0) - (a.elapsed || 0));
    return running.length ? resourceTable(["作业","CPU","内存","显存","GPU 利用率"],running.map(j => [j.job,
      j.cpu != null && j.cpus ? pair(fmt(Math.round(j.cpu * j.cpus / 10) / 10),fmt(j.cpus),"核") : "—",
      j.mem_used == null ? "—" : pair(gib(j.mem_used),gib(j.mem_limit),"GiB"),
      j.gpu_used == null ? "—" : pair(gib(j.gpu_used),gib(j.gpu_total),"GiB"),
      j.gpu_util != null ? j.gpu_util + "%" : "—"])) : empty("没有运行中的作业");
  }

  function resources(m, jobsShown = false) {
    const r = m.resources || {}, cluster = m.scheduler === "slurm";
    const info = [["可用磁盘空间",m.free != null ? size(m.free) : null]];
    if (cluster) {
      info.push(["Slurm 用户",r.user],["运行中的作业",m.jobs?.running],["排队中的作业",m.jobs?.queued]);
    } else {
      const ram = r.memory && r.available != null ? [gib((r.memory-r.available)/2**20)," / ",gib(r.memory/2**20)," GiB"] : null;
      info.push(["CPU 使用率",r.cpu != null ? r.cpu + "%" : null],["逻辑 CPU 数",r.cpus],["已用内存",ram],
        ["负载（1 / 5 / 15 分钟）",r.load?.map(x => x.toFixed(2)).join(" / ")],["工作进程槽位",m.slots]);
    }
    const panels = [];
    if (cluster) {
      if (!jobsShown) panels.push(section("我的作业", slurmTable(m.squeue)));
      if (r.nodes_restricted) {
        panels.push(section("我在各节点运行的作业", [
          empty("Slurm 限制了对集群全部节点详情的访问。"),
          r.allocations?.length ? resourceTable(["节点","作业","CPU 数量","最小内存","申请资源"],r.allocations) :
            empty(r.allocations ? "没有运行中的作业" : "无法获取资源分配信息"),
        ]));
      } else panels.push(section("节点资源分配",r.nodes?.length ?
        resourceTable(["节点","状态","GPU","CPU 数量","内存（GiB）","CPU 负载","分区","GPU 配置"],
          r.nodes.map(n => [n.name,slurmState(n.state),ratio(n.gpu_alloc,n.gpus),ratio(n.cpu_alloc,n.cpus),
            ratio(gib(n.mem_alloc),gib(n.memory)),n.load,n.partitions,n.gres])) : empty("暂无节点信息"),
));
    } else {
      panels.push(section("GPU", r.gpus?.length ?
        resourceTable(["设备","型号","使用率","显存占用（GiB）","温度"],r.gpus.map(g => [
          "GPU " + g.index,g.name,g.util != null ? [meter(g.util / 100),g.util + "%"] : null,
          ratio(gib(g.used),gib(g.total)),g.temperature != null ? g.temperature + " °C" : null])) :
        empty(r.gpus ? "未检测到 GPU" : "暂无 GPU 信息")));
    }
    return [facts(info),...panels];
  }

  const empty = text => h("p", {class:"empty muted"}, text);

  const decimal = x => x.toLocaleString("zh-CN",{maximumFractionDigits:2});
  const percent = x => x == null ? "—" : decimal(x)+"%";
  function linePlot(title, period, times, series, format, {percentScale=false, minimum=1, cumulative=false}={}) {
    const observed = series.flatMap(s=>s.values).filter(Number.isFinite);
    if (!observed.length) return empty("该时段暂无采样");
    const last = times.length-1;
    const high = Math.max(...observed), low = cumulative ? Math.min(...observed) : 0;
    const tick = Math.max(minimum, (high-low)/4);
    const base = 10 ** Math.floor(Math.log10(tick));
    const step = percentScale ? 50 : [1,2,5,10].find(v=>v*base>=tick)*base;
    const bottom = Math.max(0,Math.floor(low/step)-Number(low === high))*step;
    const lines = Math.max(2,Math.ceil((high-bottom)/step));
    const x = i => 100*i/last, y = v => 100*(1-(v-bottom)/(lines*step));
    const svg = document.createElementNS("http://www.w3.org/2000/svg","svg");
    svg.setAttribute("viewBox","0 0 100 100");
    svg.setAttribute("preserveAspectRatio","none");
    svg.setAttribute("aria-hidden","true");
    for (const {values,kind} of series) {
      let points = [];
      // Break the line at missing observations. Round caps also show isolated readings.
      for (const [i,v] of [...values,null].entries()) {
        if (Number.isFinite(v)) points.push(x(i)+","+y(v));
        else if (points.length) {
          const line = document.createElementNS(svg.namespaceURI,"polyline");
          line.setAttribute("points",(points.length === 1 ? [points[0],points[0]] : points).join(" "));
          line.setAttribute("class",kind || "");
          svg.append(line);
          points = [];
        }
      }
    }
    const grid = Array.from({length:lines+1},(_,i)=>{
      const rule = h("div",{class:"chart-rule"},h("span",null,format(bottom+i*step)));
      rule.style.bottom = 100*i/lines+"%";
      return rule;
    });
    const labels = Array.from({length:5},(_,j)=>{
      const i = Math.round(last*j/4), stamp = full(times[i]);
      const label = h("span",{class:"chart-date"},period === "year" ? stamp.slice(0,7) :
        ["week","month"].includes(period) ? stamp.slice(5,10) : stamp.slice(11));
      label.style.left = x(i)+"%";
      return label;
    });
    const markers = series.map(s=>h("div",{class:"chart-marker "+(s.kind || "")}));
    const tip = h("span",{class:"chart-tip"});
    const cursor = h("div",{class:"chart-cursor",role:"slider",tabindex:0,"aria-label":title,
      "aria-valuemin":0,"aria-valuemax":last},markers,tip);
    function select(i) {
      const desc = [full(times[i]),...series.map((s,j)=>{
        const v = s.values[i];
        markers[j].hidden = v == null;
        if (v != null) markers[j].style.top = y(v)+"%";
        return (s.label || "")+(v == null ? "—" : format(v))+(s.unit || "");
      })].join(" · ");
      cursor.setAttribute("aria-valuenow",i);
      cursor.setAttribute("aria-valuetext",desc);
      cursor.style.left = x(i)+"%";
      tip.textContent = desc;
      tip.style.transform = "translateX(-"+x(i)+"%)";
    }
    const area = h("div",{class:"chart-area"},grid,svg,labels,cursor);
    area.onpointermove = area.onpointerdown = e=>{
      const rect = area.getBoundingClientRect();
      select(Math.max(0,Math.min(last, Math.round((e.clientX-rect.left)/rect.width*last))));
    };
    area.onpointerleave = ()=>{ if (document.activeElement !== cursor) select(last); };
    cursor.onkeydown = e=>{
      const i = Number(cursor.getAttribute("aria-valuenow"));
      const target = {ArrowLeft:i-1,ArrowRight:i+1,ArrowDown:i-1,ArrowUp:i+1,Home:0,End:last}[e.key];
      if (target != null) { e.preventDefault(); select(Math.max(0,Math.min(last,target))); }
    };
    select(last);
    return h("div",{class:"plot"},area);
  }

  function usageCharts(period, times, machines, name) {
    return h("section",{class:"panel usage-charts"},h("h2",null,"机器利用率"),
      h("div",{class:"machine-plots"},machines.map(m=>h("div",null,
        h("div",{class:"chart-values"},h("strong",null,name(m.name)),
          h("span",{class:"cpu-key"},"CPU 平均 "+percent(m.cpu.mean)),
          h("span",{class:"gpu-key"},"GPU 平均 "+percent(m.gpu.mean))),
        linePlot(name(m.name)+" 利用率",period,times,[
          {label:"CPU ",values:m.cpu.values,kind:"cpu"},{label:"GPU ",values:m.gpu.values}
        ],percent,{percentScale:true})))));
  }

  function trafficChart(period, times, routes, name, since) {
    const seconds = times.at(-1)-times[0];
    const root = h("section",{class:"panel traffic-chart"},h("h2",null,"传输量"));
    if (!routes.length) {
      root.append(empty(since && since <= times[0] ? "该时段未记录到传输" : "该时段暂无传输记录"));
      return root;
    }
    const all = times.slice(1).map((_,i)=>routes.reduce((n,r)=>n+r.bytes[i],0));
    const totals = [{bytes:all},...routes].map(r=>({...r,total:r.bytes.reduce((n,b)=>n+b,0)}));
    const display = h("div");
    const buttons = totals.map((r,i)=>{
      const title = i ? name(r.source)+" → "+name(r.destination) : "全部方向";
      const b = btn("",[h("strong",null,title),h("span",null,size(r.total)),
        h("span",null,size(r.total/seconds)+"/s")],()=>{
          remember({direction:i ? [r.source,r.destination] : null});
          show(i);
        });
      b.setAttribute("aria-label",title);
      return b;
    });
    function show(i) {
      buttons.forEach((b,j)=>b.setAttribute("aria-pressed",String(i===j)));
      const r = totals[i];
      const values = r.bytes.map((v,j)=>since && times[j+1]<since && !v ? null : v);
      display.replaceChildren(linePlot(buttons[i].getAttribute("aria-label")+"传输量",period,times.slice(1),[{values}],size));
    }
    const [from,to] = history.state?.direction || [];
    show(Math.max(0,totals.findIndex(r=>r.source===from && r.destination===to)));
    root.append(display,h("div",{class:"traffic-list"},
      h("div",null,"方向",h("span",null,"总传输量"),h("span",{title:"已记录字节数除以所选时段总秒数"},"平均带宽")),buttons));
    return root;
  }

  function overviewHistory() {
    const ranges = [["hour","过去 1 小时 · 每分钟"],["day","过去 1 天 · 每小时"],
      ["week","过去 1 周 · 每天"],["month","过去 1 个月 · 每天"],["year","过去 1 年 · 每月"]];
    let period = history.state?.period || "day", field = history.state?.gpu ? 2 : 1;
    let data, fetching = false, next = 0;
    const status = h("small",null,"正在读取历史记录…"), charts = h("div",{class:"stack"});
    const modes = ["已完成任务","GPU 小时"].map((name,i) => btn("",name,()=>{
      field = i + 1;
      remember({gpu:field === 2});
      draw();
    }));
    const root = h("div",{class:"overview-history"},
      h("div",{class:"chart-controls"},
        h("div",{role:"group","aria-label":"累计指标"},modes),
        choice("时间范围",ranges,period,value=>{ period=value; remember({period}); draw(); })),
      status,charts);

    function draw() {
      modes.forEach((b,i)=>b.setAttribute("aria-pressed",String(i + 1 === field)));
      if (!data) return;
      const rows = data.series[period], gpu = field === 2;
      const times = rows.map(r=>r[0]), values = rows.map(r=>gpu ? r[field] / 3600 : r[field]);
      const high = values.at(-1), delta = high-values[0], unit = gpu ? " GPU 小时" : " 个任务";
      const rate = {hour:"每分钟",day:"每小时",week:"每天",month:"每天",year:"每月"}[period];
      const {machines,routes} = data.samples[period], name = n => data.labels[n] || n;
      const ref = charts.contains(document.activeElement) && focusTarget(document.activeElement);
      charts.replaceChildren(
        h("section",{class:"panel completions","aria-label":"累计完成情况"},
          h("div",{class:"chart-values"},h("strong",null,"本期 "+decimal(delta)+unit),
            h("span",{class:"gain"},rate+"平均 "+decimal(delta/(values.length-1))+unit),
            h("span",{class:"muted"},"累计 "+decimal(high)+unit)),
          linePlot("查看累计值",period,times,[{values,unit}],decimal,{minimum:gpu ? 0.01 : 1,cumulative:true}),
          gpu && data.incomplete ? h("small",null,fmt(data.incomplete)+" 个任务的运行记录不完整，仅累计可核实的 GPU 时间。") : null),
        usageCharts(period,times.slice(1),machines,name),
        trafficChart(period,times,routes,name,data.since));
      if (data.since && data.since>times[0]) charts.append(h("small",null,
        "机器和传输自 "+full(data.since)+" 开始采样。更早的传输仅包含保留的记录。"));
      if (ref) restoreFocus(charts,ref);
    }
    draw();
    async function refresh(view) {
      if (fetching || performance.now() < next) return;
      fetching = true;
      try {
        const read = await get("history");
        if (S.view !== view) return;
        if (!ranges.every(([key])=>Array.isArray(read.series?.[key]) && read.series[key].length > 1 &&
          read.series[key].every(r=>Array.isArray(r) && r.length === 3 && r.every(Number.isFinite)) &&
          Array.isArray(read.samples?.[key]?.machines) && Array.isArray(read.samples[key].routes))) throw new Error();
        data = read;
        draw();
        status.textContent = read.stale ? "历史记录刷新延迟" : "";
        next = performance.now() + 60000;
      } catch {
        if (S.view === view) status.textContent = data ? "历史记录刷新失败，显示上次读数" : "无法获取历史记录";
        next = performance.now() + EVERY;
      } finally {
        fetching = false;
      }
    }
    return {root,refresh};
  }

  function Overview() {
    const root = h("div", {class:"overview"}), charts = overviewHistory();
    const current = h("div");
    root.append(current,charts.root);
    return {
      root, need: () => ["summary"],
      paint(d) {
        const n = totals(d), issues = attention(d,n);
        document.title = d.queue_ok ? "概览 · " + ((n.running || 0) + (n.overdue || 0)) + " 个任务运行中" : "队列不可用";
        current.replaceChildren(...issues.slice(0, 2),
          issues.length > 2 ? h("details", {class:"alerts",open:current.querySelector(".alerts")?.open},
            h("summary",null,`另有 ${issues.length-2} 条提醒`), issues.slice(2)) : "",
          metrics(d,n));
      },
      secondary() { charts.refresh(this); },
    };
  }

  // ---------------- task browser ----------------
  const collator = new Intl.Collator("zh-CN", {numeric:true});
  const COLS = [
    ["key", "任务"], ["group", "组"], ["word", "状态"],
    ["finished","完成时间"], ["added","添加时间"], ["since","开始时间"], ["end","结束时间"], ["where", "机器"], ["frac", "进度"], ["eta", "阶段预计完成"], ["rank", "队列"], ["nice", "优先级"], ["note", "备注"],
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

  function moreFilters(filters) {
    return h("details",{class:"filter-options",open:history.state?.filters,
      ontoggle:e=>{if(e.target.isConnected) remember({filters:e.target.open});}},
      h("summary",null,"更多筛选"),filters);
  }

  function Tasks(params) {
    const f = Object.fromEntries(["sort","dir"].map(k => [k,params.get(k) || ""]));
    if (!COLS.some(([k]) => k === f.sort)) f.sort = "";
    let normalize = (f.sort && f.dir === "desc" ? "desc" : "") !== f.dir || [...params.keys()].some(k => !["word","sort","dir"].includes(k));
    if (normalize) f.dir = f.sort && f.dir === "desc" ? "desc" : "";
    const w = params.get("word");
    const words = new Set(w && w !== "all" ? w.split(",").filter(Boolean) : []);
    let doc, limit = history.state?.limit || PAGE;
    const presets = h("div",{class:"presets",role:"group","aria-label":"快捷视图"});
    const views = [
      ["全部",[]],["运行中",underway,"eta"],["已就绪",["ready"],"rank"],["待分配",["pending"],"rank"],
      ["已结束",["done",...problemWords],"end","desc"],
    ];
    const valid = states => states.filter(w => legend.order.includes(w));
    const matches = states => words.size === valid(states).length && valid(states).every(w => words.has(w));
    const place = t => t.where || t.last_site || null;
    const ends = t => t.finished ?? (active.includes(t.word) && t.eta ? t.eta : null);
    function preset(states,sort="",dir="") {
      words.clear();
      for (const w of states) if (legend.order.includes(w)) words.add(w);
      Object.assign(f,{sort,dir});
      change();
    }
    const body = h("div", {class:"results task-table"});
    const more = btn("more", "", () => { limit += PAGE; remember({limit}); draw(); });
    const warning = h("div");
    const root = h("div", {class:"tasks"},warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, presets), body, more));

    function change() {
      limit = PAGE;
      const hash = link("tasks", {...f, word:[...words].join(",") || "all"});
      history.replaceState({...history.state,limit}, "", hash);
      draw();
    }

    function sort(k) {
      if (k === f.sort) {
        f.dir = f.dir === "desc" ? "" : "desc";
      } else [f.sort,f.dir] = [k,["since","end"].includes(k) ? "desc" : ""];
      change();
    }

    function order(a,b) {
      const read = t => f.sort === "word" ? legend.order.indexOf(t.word) : f.sort === "where" ? label(place(t)) :
        f.sort === "frac" ? progressValue(t) : f.sort === "end" ? ends(t) : f.sort === "key" ? taskName(t) : t[f.sort];
      if (f.sort) {
        const diff = compareOrder(read(a),read(b),f.dir);
        if (diff) return diff;
      }
      return legend.order.indexOf(a.word) - legend.order.indexOf(b.word) || compare(a.nice,b.nice) || compare(a.rank,b.rank) || compare(a.key,b.key);
    }

    function draw() {
      if (!doc) return;
      const focus = document.activeElement;
      const refocus = root.contains(focus) && focus !== more ? focus.getAttribute("aria-label") : null;
      presets.replaceChildren(...views.map(([name,states,sort="",dir=""])=>
        h("button",{type:"button", "aria-pressed":String(matches(states)),"aria-label":name,
          onclick:()=>preset(states,sort,dir)},name)));
      const rows = doc.tasks.filter(t => !words.size || words.has(t.word)).sort(order);
      const heading = (k,text) => h("button", {type:"button", "aria-label":"按此列排序：" + text, onclick:() => sort(k)},
        text, k === f.sort ? f.dir ? " ↓" : " ↑" : null);
      const layout = "task-row";
      const headers = h("div", {class:layout+" headings"},heading("nice","优先级"),heading("word","状态"),heading("key","任务"),
        heading("where","机器"),heading("frac","进度"),heading("since","开始"),heading("end","结束"));
      const cell = (name, label, body, extra) => h("span",{class:"cell " + name,...extra},h("small",null,label),body);
      const bar = t => {
        const frac = progressValue(t);
        return frac == null ? "—" : h("span",{class:"line",title:t.total ? `${t.epochs} / ${t.total}` : null},meter(frac),h("span",null,pct(frac)));
      };
      const end = t => {
        const at = ends(t);
        return at == null ? "—" : h("span",{class:t.finished == null ? "muted" : null},relative(at,doc.now));
      };
      body.replaceChildren(headers,...rows.slice(0,limit).map(t=>h("div",{class:layout},
        cell("nice","优先级",t.nice ?? "—"),state(t.word),identity(t),cell("where","机器",place(t) ? label(place(t)) : "—"),
        cell("progress","进度",bar(t)),
        cell("since","开始",relative(t.since,doc.now)),cell("end","结束",end(t)))));
      if (!rows.length) body.replaceChildren(empty(!doc.queue_ok ? "调度中心队列不可用，无法确认任务。" :
        doc.tasks.length ? "没有匹配的任务，请尝试清除筛选条件。" : "队列为空。"));
      more.hidden = rows.length <= limit;
      more.textContent = `再显示 ${Math.min(PAGE,rows.length-limit)} 个任务`;
      if (refocus) Array.from(root.querySelectorAll("[aria-label]")).find(el => el.getAttribute("aria-label") === refocus)?.focus({preventScroll:true});
    }

    return {
      root, need: () => ["tasks"],
      paint(d) {
        doc = d;
        const known = cleanTaskWords(words, legend.order);
        if (words.size && !views.some(([,states]) => matches(states))) {
          words.clear();
          normalize = true;
        }
        if (known || normalize) {
          history.replaceState(history.state, "", link("tasks", {...f, word:[...words].join(",") || "all"}));
          normalize = false;
        }
        document.title = "任务";
        warning.replaceChildren(...(d.queue_ok ? [] : [notice("调度中心队列不可用，任务统计可能不完整。")]));
        draw();
      },
    };
  }

  // The shared API also serves the CLI. Only localize known scheduler messages.
  function placementReason(r) {
    if (!r) return "";
    switch (r.code) {
      case "no_spec": return "无法读取任务配置";
      case "no_executors": return "未配置执行机器";
      case "targets": return "无法解析配置中的目标机器";
      case "unknown_site": return "执行机器不存在";
      case "place": return "不在指定的执行位置中";
      case "no_worker": return `没有可用的 ${r.device} 工作进程`;
      case "time": return `预计运行 ${r.hours} 小时，计入启动时间后超过 ${label(r.site)} 的作业时限（${r.limit} 小时）`;
      case "limits": {
        const units = {cpus:"个 CPU",mem:"MB 内存",gpu_mem:"GB 显存"};
        return Object.entries(r.workers).flatMap(([worker,limits]) => limits.map(([res,need,have]) =>
          `${worker} 需要 ${need} ${units[res]}，仅有 ${have}`)).join("；");
      }
      case "managed_base": return `环境 ${r.env} 依赖托管基础环境 ${r.base}`;
      case "env_absent": return `未配置环境 ${r.env}`;
      case "env_not_ready": return `环境 ${r.env} 未就绪`;
      case "env_failed": return `环境 ${r.env} 构建失败（${said(r.state)}）`;
      case "env_state": return `环境 ${r.env}（${said(r.state)}）`;
      case "base_not_ready": return `环境 ${r.env} 依赖的基础环境 ${r.base} 尚未就绪`;
      case "env_start":
      case "env_building": return `正在构建环境 ${r.envs.join("、")}（taskq jobs）`;
      case "drained": return `匹配的 ${r.device} 工作进程已停止接收任务（${r.detail}）`;
      case "refused": return `执行端版本 ${r.bundle} 拒绝了任务配置（${r.detail}），等待版本更新`;
      case "full": return "槽位已满";
      case "staging": return "等待此磁盘上的输入传输完成后再预留空间";
      case "space": return `空间不足，输入占 ${r.input_gb.toFixed(0)} GB，输出占 ${r.out_gb.toFixed(0)} GB，剩余 ${r.left_gb.toFixed(0)} GB，需保留 ${r.keep_gb.toFixed(0)} GB`;
      case "moved": return `指定迁移目标 ${label(r.site)} 无法接收任务`;
      case "no_match": return `指定位置没有 ${r.device} 工作进程`;
      case "skipped": return "已跳过";
      case "inventory": return `无法读取工作区文件清单（${r.detail}）`;
      case "unavailable": return "本轮无法连接或已关闭";
      case "error": return r.detail;
      case "copy": return "等待上一份副本回传或移除";
      case "store_unknown": return "无法核实存储端的任务结果";
      case "store_progress": return "存储端已有任务进度";
      case "planned": return "计划分配至 " + label(r.site);
      case "workspace": return "等待释放工作区";
      case "mount": return "等待释放挂载目录";
      case "held": return `暂缓分发（${r.detail}）`;
      case "failed_step": return `等待 ${shortGroup(r.path)}，第 ${r.step} 步失败（已完成 ${r.done}/${r.total} 步）`;
      case "waiting": return `等待 ${shortGroup(r.path)}（已完成 ${r.done}/${r.total} 步）`;
      case "unqueued": return `等待 ${shortGroup(r.path)}（已完成 ${r.done}/${r.total} 步，尚无步骤入队）`;
      case "publishing": return `等待 ${shortGroup(r.path)}（已完成 ${r.done}/${r.total} 步，待发布结果或移除最后一份执行端副本）`;
      case "dependencies": return r.items.map(placementReason).join("；");
      case "sites": return r.by_site.map(([n,reason])=>label(n)+" · "+placementReason(reason)).join("；");
      case "progress": return `${r.sites.map(label).join("、")} 上已有进度，但不在允许的执行位置中`;
      case "all_skipped": return `所有候选机器（${r.sites.map(label).join("、")}）均已释放并跳过此任务`;
      default: return r.code;
    }
  }
  function guidance(action) {
    return ({
      resume:"任务已停止，可恢复。",
      wait_retry:"任务会自动重试。",
      retry:"修复问题后可重试。",
      check_inputs:"输入文件就绪后将自动启动。",
      switches:"调度中心已暂停分发任务。运行 taskq switches 查看维护开关。",
      check_skips:"所有候选机器都无法执行此任务。",
      space:"请在候选机器上释放磁盘空间。"
    })[action];
  }

  function scheduling(why, t) {
    const claim = why.claim || {}, p = why.placement, failure = why.fail_tail;
    const rows = [["调度中心队列",why.queued ? why.state==="claimed" ? "已分配" : why.state==="free" ? "待分配" : said(why.word || why.state) : "未入队"]];
    const machines = list => list.map(label).join(", ");
    if (why.queued) rows.push(["配置匹配的机器",machines(why.places || []) || placementReason(why.places_reason)]);
    if (claim.assigned || claim.host) rows.push(["领取机器",label(claim.assigned || claim.host)]);
    if (claim.worker && claim.worker !== claim.assigned) rows.push(["工作进程",claim.worker]);
    if (claim.since) rows.push(["领取时间",full(claim.since)]);
    if (claim.beat) rows.push(["上次心跳",full(claim.beat)]);
    if (why.note && why.note !== t?.note) rows.push(["队列备注",why.note]);
    if (why.stopped) rows.push(["停止请求",why.stopped]);
    if (why.input_since) rows.push(["开始等待输入的时间",full(why.input_since)]);
    if (why.skipped_by?.length) rows.push(["无法运行此任务的机器",machines(why.skipped_by)]);
    if (why.failures) rows.push(["失败次数",why.failures]);
    for (const [n,at] of Object.entries(why.retry_at || {})) rows.push(["自动重试 · " + label(n),full(at)]);
    for (const [n,reason] of Object.entries(why.in_use || {})) rows.push(["暂留于 " + label(n),reason]);
    for (const s of why.switches || []) rows.push([[said(s.name),s.target,said(s.value)].filter(Boolean).join(" · "),s.why]);
    for (const i of why.intents || []) rows.push(["进行中 · " + said(i.kind) + " #" + i.id,i.note ? taskText(i.note,t) : taskName(i.key===t?.key ? t : i)]);
    const parts = [section("调度详情",facts(rows))];
    if (t?.word === "pending") {
      const reasons = p?.by_site || [];
      const summary = p ? placementReason(p.why) : "本次提交尚无分配记录";
      parts.push(section("上次分配",[summary ? h("p",{class:"explanation"},summary) : null,
        ...reasons.map(([n,reason]) => h("p",{class:"explanation"},h("strong",null,label(n)), " · ",placementReason(reason)))],p?.time ? h("small",null,full(p.time)) : null));
    }
    if (failure) parts.push(section("上次失败",[facts([["时间",failure.time],["机器",label(failure.machine)],["原因",failure.why || said(why.failure_class)]]),
      failure.lines?.length ? h("pre",null,failure.lines.slice(-8).join("\n")) : null]));
    return parts;
  }

  function taskOutput(d) {
    const e=d.execution;
    if (!Object.keys(e?.logs || {}).length) return empty("暂无任务输出");
    return h("pre",null,Object.values(e.logs).map(lines => lines.join("\n")).join("\n"));
  }

  // One task's details over the page, everything open: summary, its output, scheduling, pipeline, record and setup.
  const shownTask = {key:null, doc:null, error:null, timer:null, feed:null,
    closed() { clearTimeout(this.timer); Object.assign(this,{key:null,doc:null,error:null,timer:null,feed:null}); }};
  function drawTask() {
    const dialog = popupFor(shownTask,"任务详情"), d = shownTask.doc, key = shownTask.key;
    const scroll = dialog.scrollTop;
    if (!d) {
      dialog.replaceChildren(closeBar("任务详情",dialog),empty(shownTask.error || "正在读取任务详情…"));
      return;
    }
    const t=d.task, why=d.why, planned=d.pipeline?.nodes.find(n=>n.key===key);
    const word=t?.word || why.word || planned?.word, name=taskName(t || planned || {key});
    const step=t?.phase || (t?.stage_title ? null : stepName(shortGroup(t?.step || planned?.step)));
    const machine=t?.where || t?.last_site || planned?.last_site;
    const frac=t ? progressValue(t) : null;
    const end=t?.finished ?? (active.includes(word) && t?.eta ? t.eta : null);
    const failure=why.fail_tail, pending=word==="pending", p=why.placement;
    const sites=!p?.why && p?.by_site?.length>1 ? p.by_site : [];
    const reason=p?.why?.code==="dependencies" && d.pipeline?.has_links ? "等待上游任务完成。" :
      p?.why ? placementReason(p.why) : sites.length ? "暂无可用机器。" :
      placementReason(p?.by_site?.[0]?.[1] || why.places_reason) || "本次提交尚无分配记录";
    const explanation=pending ? reason : word==="ready" ? "已就绪，等待工作进程领取。" :
      word==="unobserved" ? "暂时无法确认执行状态。" :
      problemWords.includes(word) ? why.stopped || failure?.why || said(why.failure_class) : null;
    const hint=guidance(why.action);
    dialog.replaceChildren(...[closeBar(keyText(name),dialog,step && step!==name ? h("span",{class:"task-name"},step) : null,state(word)),
      checkQueue(d),
      explanation ? h("p",{class:"explanation"},taskText(explanation,t)) : null,
      sites.map(([n,r]) => h("p",{class:"explanation"},h("strong",null,label(n))," · ",placementReason(r))),
      hint ? h("p",{class:"hint"},hint) : null,
      resourceTable(["优先级","机器","进度","开始","结束","最近进展","加入"],[[t?.nice ?? "—",machine ? machineLink(machine) : "—",
        frac == null ? "—" : h("span",{class:"line"},meter(frac),h("span",null,pct(frac))),
        relative(t?.since,d.now),end == null ? "—" : h("span",{class:t?.finished == null ? "muted" : null},relative(end,d.now)),
        relative(t?.last,d.now),relative(t?.added ?? d.execution?.added,d.now)]]),
      d.transfer ? section("传输",transferTable([transfer(d.transfer,{...d,transfers:[d.transfer]},"row")])) : null,
      contextPanel(d,key),
      d.jobs===null ? section("传输记录",empty("无法获取传输记录")) :
        d.jobs?.length ? section("传输记录",jobRows([...d.jobs].reverse(),d.now,drawTask)) : null,
      shownTask.feed?.view("事件"),
      t && !["ready","pending"].includes(word) ? section("日志",taskOutput(d)) : null].flat(Infinity).filter(x => x != null && x !== false && x !== ""));
    dialog.scrollTop = scroll;
  }
  async function readTask() {
    const key = shownTask.key;
    clearTimeout(shownTask.timer);
    try {
      const read = await get("task",{key,detail:1});
      if (shownTask.key !== key) return;
      shownTask.doc = {...read, now:read.now + read.age};
      shownTask.error = null;
      shownTask.feed?.read();
    } catch (e) {
      if (shownTask.key !== key) return;
      shownTask.error = e?.kind === "not_found" ? "未找到任务" : shownTask.doc ? null : "无法读取任务详情";
    }
    drawTask();
    shownTask.timer = setTimeout(readTask,EVERY);
  }
  function openTask(key) {
    const dialog = popupFor(shownTask,"任务详情");
    if (shownTask.key !== key) Object.assign(shownTask,{key, doc:null, error:null,
      feed:eventFeed({key},() => { if (shownTask.key === key && shownTask.doc) drawTask(); })});
    drawTask();
    openPopup(dialog);
    dialog.scrollTop = 0;
    readTask();
  }

  function size(b) {
    if (!Number.isFinite(b) || b < 0) return "—";
    const k = Math.min(4, Math.floor(Math.log10(Math.max(1,b)) / 3));
    return Number((b / 1000 ** k).toFixed(k ? 2 : 0)) + " " + ["B","KB","MB","GB","TB"][k];
  }

  function jobLog(id, log, active, record) {
    return h("div", {class:"job-log"},
      h("div", {class:"section-title"}, h("strong",null,"近期日志"), log ? copyButton(log,"复制日志","job-log:" + record) : null),
      log ? h("pre", {tabindex:0, "aria-label":"作业日志 #" + id}, log) :
        h("small",null,active ? "正在等待日志输出…" : "暂无日志输出"));
  }

  const durationText = seconds => seconds < 60 ? Math.ceil(Math.max(0,seconds)) + " 秒" : span(seconds);

  const jobTask = j => j.key || j.stage_title ? taskName(j) : null;

  const currentSample = (x, now) => x.clocked && Number.isFinite(x.last) && now - x.last <= 8 && x.last <= now + 2;

  const STALLED = 60;
  const ongoing = d => d.transfers.filter(x => x.phase !== "failed");

  function transfer(x, d, mini, detail) {
    const fraction = x.phase !== "finished" && x.total > 0 && Number.isFinite(x.moved) && x.moved >= 0
      ? Math.min(1,x.moved/x.total) : null;
    const copying = x.phase === "copying";
    const current = !d.stale && currentSample(x,d.now);
    const source = d.labels[x.source] || x.source || "源端";
    const destination = d.labels[x.destination] || x.destination || "目标端";
    const scanning = x.scanned != null && x.total == null && (x.phase === "scanning" || (copying && current && !x.speed && !x.sent));
    const recheck = x.step !== "backup" && x.phase === "checking" && x.sent > 0;
    const checked = x.checked == null ? "等待核对" : (recheck ? "已复核 " : "已核对 ") + fmt(x.checked) + " 项";
    const scanned = x.scanned == null ? "等待扫描" : "已扫描 " + fmt(x.scanned) + " 项";
    const phase = x.phase === "checking" ? (mini ? destination + " " + checked : recheck ? "复核中" : "核对中") :
      scanning ? (mini ? source + " " + scanned : "扫描中") :
      copying && current && x.total == null ? (!x.sent ? "准备传输" : mini ? "已传 " + size(x.sent) : "传输中") :
      copying ? (!current ? "等待进度更新" : x.round ? "第 " + x.round + " 次重试" : "") :
      ({preparing:"准备中",verifying:"正在校验",finished:"已校验",failed:"失败",waiting:"等待中"})[x.phase] || "正在等待进度";
    // The channel is known for a tunnel wait, but parallel jobs on the same
    // machine do not identify a holder of a different staging/priority lock.
    const wait = x.waiting === "staging" ? "正在等待输入文件就绪" :
      x.waiting === "foreground" ? "文件传输暂停，优先传输任务数据" : x.waiting === "transfer" ?
      "正在等待传输通道" + (x.channel ? " · " + (d.labels[x.channel] || x.channel) : "") : "";
    const rate = copying && current && !wait ? x.speed ?? x.average : null;
    const finish = fraction != null && rate > 0 && x.total > x.moved ? x.last + (x.total-x.moved)/rate : null;
    const name = jobTask(x) || jobType(x);

    const moving = Number.isFinite(x.moved) ? x.moved : x.sent;
    const twin = (title, done, all, text, unit, pace) => h("div",{class:"twin"},h("small",null,title),
      meter(all > 0 ? Math.min(1,done / all) : 0),h("small",null,h("span",null,text(done) + " / " + text(all) + unit),h("span",null,pace)));
    const checkedAll = x.check_total > 0 ? x.check_total : 0, checkedNow = x.checked > 0 ? x.checked : 0;
    const movedAll = x.total > 0 ? x.total : x.found > 0 ? x.found : 0;
    const movedNow = x.phase === "finished" && x.total > 0 ? x.total : moving > 0 ? moving : 0;
    const over = x.ended != null || x.phase === "failed";
    const took = over && x.started && (x.ended ?? x.last) > x.started ? (x.ended ?? x.last) - x.started : null;
    const checkRate = over ? (took ? checkedNow / took : 0) :
      current && !d.stale && !wait && Number.isFinite(x.check_speed) ? x.check_speed : 0;
    const moveRate = over ? (Number.isFinite(x.average) ? x.average : took ? movedNow / took : 0) : rate ?? 0;
    const stalled = !over && !wait && !d.stale && x.clocked && Number.isFinite(x.last) && d.now - x.last > STALLED;
    const trouble = over && x.state !== "done" ? h("small",{class:"caution"},x.state ? historyResult(x) : phase) :
      stalled ? h("small",{class:"caution"},"进度已停止更新") : null;
    const average = over ? "平均 " : "";
    const times = at => {
      const end = over ? x.ended ?? x.last : at;
      const left = over ? (x.state === "done" ? 0 : null) : finish > at ? finish - at : null;
      return "用时 " + (x.started && end >= x.started ? durationText(end - x.started) : "—") +
        " / 剩余 " + (left == null ? "—" : durationText(left));
    };
    if (mini === "row") {
      const end = over ? x.ended ?? x.last : null;
      const short = over ? (x.state ? historyResult(x) : phase) : stalled ? "进度已停止更新" : wait ? "等待中" :
        x.phase === "checking" ? (recheck ? "复核中" : "核对中") : scanning ? "扫描中" :
        copying ? "传输中" : ({preparing:"准备中",verifying:"校验中",finished:"已校验",waiting:"等待中"})[x.phase] || "等待中";
      return gridRow(source + " → " + destination,[
        ["状态",h("span",{class:over && x.state !== "done" || stalled ? "caution" : null},short)],
        ["路线",[source," → ",destination],"lead"],["任务",h("span",{title:name},name)],
        ["核对",bar(checkedNow,checkedAll,fmt(checkedNow) + " / " + fmt(checkedAll) + " 项")],
        ["传输",bar(movedNow,movedAll,size(movedNow) + " / " + size(movedAll))],
        ["速度",average + size(moveRate) + "/s"],
        ["用时",over ? (x.started && end >= x.started ? durationText(end - x.started) : "—") :
          clock(h("span"),d.now,at => x.started && at >= x.started ? durationText(at - x.started) : "—")],
        ["剩余",over ? (x.state === "done" ? "0 秒" : "—") : clock(h("span"),d.now,at => finish > at ? durationText(finish - at) : "—")]],
        () => openTransfer(x,d));
    }
    const body = [
      h("div",{class:"route"},h("h2",null,source," → ",destination,h("span",{class:"task-name",title:name},name)),
        trouble,over ? h("small",null,times()) : clock(h("small"),d.now,times)),
      twin("核对",checkedNow,checkedAll,fmt," 项",average + fmt(Math.round(checkRate)) + " 项/s"),
      twin("传输",movedNow,movedAll,size,"",average + size(moveRate) + "/s")];
    if (detail) {
      const left = x.check_total - x.checked, count = n => n == null ? "—" : fmt(n) + " 项", bytes = n => n == null ? "—" : size(n);
      const state = over ? (x.state ? historyResult(x) : phase) : stalled ? "进度已停止更新" : wait || phase || (copying ? "传输中" : "等待中");
      body[0] = h("div",{class:"route"},h("span",{class:"task-name",title:name},name),trouble,
        over ? h("small",null,times()) : clock(h("small"),d.now,times));
      return {title:source + " → " + destination, body:[...body,
        facts([["状态",state],["类型",jobType(x)],["任务",x.key ? taskRef(x) : "—"],
          ["开始时间",tinyTime(x.started)],[over ? "结束时间" : "上次更新",tinyTime(over ? x.ended ?? x.last : x.last)],
          ["重试",x.round ? "第 " + x.round + " 次" : "无"]]),
        h("div",{class:"x-ends"},
          h("div",null,h("h3",null,"源端 · ",source),facts([["已扫描",count(x.scanned)],["复用核对记录",count(x.reused)],
            ["已传出（含重试）",bytes(x.sent)]])),
          h("div",null,h("h3",null,"目标端 · ",destination),facts([[recheck ? "已复核" : "已核对",count(x.checked)],
            ["待核对",count(left > 0 ? left : 0)],["已接收并校验",bytes(x.confirmed)]])))]};
    }
    const open = e => {
      if (e.type === "keydown" && e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      openTransfer(x,d);
    };
    return h("div",{class:"transfer panel",role:"button",tabindex:0,onclick:open,onkeydown:open},...body);
  }

  // One transfer's details over the page: what its card shows, both ends and the job log, kept current while open.
  // One detail over the page at a time; its owner is told when it closes.
  const popup = {dialog:null, owner:null};
  function popupFor(owner, title) {
    if (!popup.dialog) {
      const dialog = h("dialog",{class:"detail-dialog",
        onclick:e => { if (e.target === dialog) dialog.close(); },
        onclose:() => {
          if (dialog.open) return;
          const was = popup.owner;
          popup.owner = null;
          was?.closed();
        }});
      document.body.append(dialog);
      popup.dialog = dialog;
    }
    if (popup.owner !== owner) popup.owner?.closed();
    popup.owner = owner;
    popup.dialog.setAttribute("aria-label",title);
    return popup.dialog;
  }
  // The close event comes later; a popup opened before it arrives must not be the one it closes.
  function closePopup() {
    const was = popup.owner;
    popup.owner = null;
    was?.closed();
    popup.dialog?.close();
  }
  const showing = owner => popup.owner === owner && popup.dialog?.open;
  const closeBar = (title, dialog, ...after) => h("div",{class:"dialog-bar"},
    h("div",{class:"dialog-title"},h("strong",null,title),...after),btn("icon-btn","×",() => dialog.close()));
  function openPopup(dialog) {
    if (!dialog.open) dialog.showModal?.();
  }

  const shownTransfer = {id:null, record:null,
    closed() { Object.assign(this,{id:null,record:null}); }};
  function drawTransfer(x, d) {
    const dialog = popupFor(shownTransfer,"传输详情"), {title, body} = transfer(x,d,false,true);
    dialog.replaceChildren(closeBar(title,dialog),...body);
  }
  function openTransfer(x, d) {
    Object.assign(shownTransfer,{id:x.id,record:x.record});
    drawTransfer(x,d);
    openPopup(popup.dialog);
  }
  function refreshTransfer(rows, d) {
    const x = showing(shownTransfer) && rows.find(y => y.id === shownTransfer.id && y.record === shownTransfer.record);
    if (x) drawTransfer(x,d);
  }

  const historyResult = x => x.state==="done" ? "已完成" : said(x.state) + (x.rc ? "（退出码 "+x.rc+"）" : "");

  const ENDED_SHOWN = 5, ENDED_EVERY = 10000;
  const transferTable = rows => gridTable("transfer-table",
    "max-content max-content minmax(0,max-content) 170px 190px max-content max-content max-content",
    ["状态","路线","任务","核对","传输","速度","用时","剩余"],rows);
  function Transfers() {
    const root=h("div",{class:"transfers"});
    let shown=null, past=null, fetching=false, next=0, seen=new Set();
    const title=(text,n)=>h("div",{class:"section-title"},h("h2",null,text),n == null ? null : count(n));
    function draw(d) {
      const open=history.state?.ended, rows=ongoing(d);
      const live=new Set(d.transfers.map(x=>x.id));
      const ended=past ? [...d.transfers.filter(x=>x.phase==="failed"),...past.filter(x=>!live.has(x.id))]
        .sort((a,b)=>(b.ended ?? b.last ?? 0)-(a.ended ?? a.last ?? 0) || b.id-a.id) : [];
      const all=[...(rows.length ? rows.map(x=>transfer(x,d,"row")) : [empty("暂无正在进行的传输")]),
        title("已结束",past ? ended.length : null),
        ...(!past ? [empty(past===null ? "正在读取已结束的传输…" : "无法获取已结束的传输")] :
          ended.length ? (open ? ended : ended.slice(0,ENDED_SHOWN)).map(x=>transfer(x,d,"row")) : [empty("暂无已结束的传输")]),
        ...(ended.length > ENDED_SHOWN ? [btn("more",open ? "收起" : `展开其余 ${ended.length-ENDED_SHOWN} 个`,()=>{
          remember({ended:!open});
          draw(d);
        })] : [])];
      const table=transferTable(all);
      table.prepend(title("正在传输",rows.length));
      root.replaceChildren(h("section",{class:"panel"},table));
    }
    return {root,need:()=>["transfers"],paint(d) {
      document.title="传输";
      shown=d;
      const ids=new Set(d.transfers.map(x=>x.id));
      if ([...seen].some(id=>!ids.has(id))) next=0;
      seen=ids;
      draw(d);
      refreshTransfer([...d.transfers,...(past || [])],d);
    },
    async secondary() {
      if (fetching || performance.now() < next) return;
      fetching=true;
      try {
        const read=await get("ended");
        if (this !== S.view) return;
        if (!Array.isArray(read.ended)) throw new Refused("document","传输数据无效");
        past=read.ended;
        next=performance.now()+ENDED_EVERY;
      } catch {
        if (this !== S.view) return;
        past=past || false;
        next=performance.now()+EVERY;
      } finally {
        fetching=false;
      }
      if (shown && this === S.view) draw(shown);
    }};
  }

  const heading = (title, subtitle, action) => h("div",{class:"page-heading"},
    h("div",null,h("h1",null,title),subtitle ? h("p",{class:"muted"},subtitle) : null),action);
  const machineLink = name => name ? name===legend.hub ? label(name) :
    h("a",{class:"jump",href:link("machine",{name}),onclick:e => {
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      e.preventDefault();
      openMachine(name);
    }},label(name)) : null;
  const jobTypes = {relay_stage:"输入文件分发",relay_fetch:"结果回传",env_build:"环境构建",
    backup:"备份"};
  const jobType = j => jobTypes[j.step] || j.step?.replaceAll("_"," ") || j.name;
  const problemWords = ["failed","bad","missing","stopped"];
  // Keep protocol values intact for URLs, filtering and sorting.
  const glossary = {
    overdue:"超出预计", running:"运行中", sending:"传输中", ready:"已就绪", back:"结果回传中",
    failed:"失败", missing:"缺少输入", stopping:"正在停止", stopped:"已停止", bad:"配置无法读取", pending:"待分配",
    done:"已完成", unobserved:"状态待确认", planned:"已计划", observed:"仅有观测记录",
    unknown:"未知", blocked:"受阻", waiting:"等待中", lost:"已失联", queued:"排队中", cancelled:"已取消",
    claimed:"已分配", free:"待分配", stale:"领取已过期", busy:"忙碌", input:"缺少输入",
    ok:"已就绪", "not spec-built":"外部环境", "invalid spec or lock":"环境定义或锁文件无效", "no space":"空间不足", "check failed":"检查失败",
    "not built":"未构建", "spec changed":"配置已变更", building:"构建中", "building (may have stopped)":"构建可能已停止",
    relay:"任务中转", health:"健康检查", notify:"通知", advance:"推进阶段", backup:"备份", taskq:"任务队列",
    switch:"调度开关", intent:"操作请求", note:"备注", push:"推送", submitted:"已提交", advanced:"已自动推进",
    retry:"重试", retry_clear:"重置重试次数", job_end:"作业结束", stall:"停滞", dry:"模拟运行",
    queue:"队列", pause:"暂停", drain:"停止接收新任务", on:"开启", off:"关闭", set:"已设置", cleared:"已清除",
    soft:"完成当前任务后停止", oom:"内存不足", killed:"进程被终止", error:"错误",
    expired:"已过期", move:"迁移", rm:"移除", remove:"移除", info:"提示", normal:"一般", urgent:"紧急",
  };
  const taskRef = t => h("a",{class:"ref",href:taskLink(t.key)},keyText(taskName(t)));
  const checkQueue = d => !d.queue_ok ? notice("调度中心队列不可用，阶段状态和统计可能不完整。") : null;
  const tinyTime = t => t ? full(t) + ":" + pad(new Date(t * 1000).getSeconds()) : "—";

  // Each machine a step ran on: from when it reached it until it left (or ended, or now).
  function stints(n, now) {
    const changes = n.changes || [], out = [];
    for (const c of changes) {
      const last = out.at(-1);
      if (last && last.end == null && c.site !== last.site) last.end = c.at;
      if (c.site !== out.at(-1)?.site && out.length && c.word !== "done") out.push({site:c.site || null, start:c.at, end:null});
      else if (c.site && c.word !== "done" && (!out.length || out.at(-1).end != null)) out.push({site:c.site, start:c.at, end:null});
      if (c.word === "done" && out.at(-1)?.end == null && out.length) out.at(-1).end = c.at;
    }
    if (out.at(-1)?.end == null && out.length) out.at(-1).end = n.word === "done" ? out.at(-1).start : now;
    return out;
  }
  function nodeLink(n, current=false) {
    const title = n.title || n.stage_title ? taskName(n) : stepName(shortGroup(n.step)) || "—";
    return n.known ? h("a",{class:"ref" + (current ? " current" : ""),href:taskLink(n.key),title},title) : title;
  }
  function contextPanel(d,key) {
    const steps = (d.pipeline?.nodes || []).filter(n => n.own || n.known);
    // Completed submissions can outlive their plan. Use only this submission's recorded history.
    if (!steps.length && d.task && d.execution?.changes?.length) {
      const changes = [...d.execution.changes].reverse().map(c => ({...c,site:c.site === d.hub ? null : c.site}));
      steps.push({...d.task,title:taskName(d.task),known:true,device:d.execution.device,changes});
    }
    const at = steps.findIndex(n => n.key === key);
    if (at < 0) return null;
    const rows = [];
    for (const n of steps) {
      const parts = stints(n,d.now), places = new Set(parts.filter(p => p.site).map(p => p.site)), begun = parts[0]?.start, ended = n.word === "done" ? (n.changes || []).findLast(c => c.word === "done")?.at : null;
      const took = begun != null ? (ended ?? d.now) - begun : null;
      rows.push(h("tr",{class:n.key === key ? "current" : null},h("td",null,nodeLink(n,n.key === key)),h("td",null,state(n.word)),
        h("td",null,n.device?.toUpperCase() || "—"),h("td",null,places.size > 1 ? places.size + " 台" : label(n.where || n.last_site || parts[0]?.site) || "—"),
        h("td",null,took == null ? "—" : (ended ? "" : "已用 ") + durationText(took))));
      if (places.size > 1) for (const p of parts) rows.push(h("tr",{class:"stint"},
        h("td",null,"↳ ",when(p.start,d.now)),h("td",null,p.site ? "" : "等待重新分配"),h("td"),h("td",null,p.site ? label(p.site) : "—"),
        h("td",null,durationText(p.end - p.start))));
    }
    return section("流水线", [
      h("div",{class:"table-scroll"},h("table",{class:"pipeline"},
        h("thead",null,h("tr",null,["步骤","状态","设备","机器","用时"].map(x => h("th",null,x)))),h("tbody",null,rows)))]);
  }

  // Jobs listed in place: one line each, a click opens its log right below (read when opened, kept current while it runs).
  const jobOpen = new Map();
  function readJobLog(j, redraw) {
    const o = jobOpen.get(j.record);
    if (!o || o.reading) return;
    o.reading = true;
    get("job",{job:String(j.id),record:j.record}).then(read => { o.log = read.log ?? null; },
      () => { o.log = o.log ?? null; }).finally(() => {
      o.reading = false;
      o.read = performance.now();
      if (jobOpen.get(j.record) === o) redraw();
    });
  }
  function jobRows(jobs, now, redraw) {
    return h("div",{class:"job-lines"},jobs.map(j => {
      const o = jobOpen.get(j.record), running = j.state === "running";
      const duration = j.ended && j.started ? j.ended-j.started : null;
      if (o && running && !o.reading && performance.now() - o.read > EVERY) readJobLog(j,redraw);
      return h("div",{class:"job-line"},
        h("button",{type:"button",class:"job-head","aria-expanded":String(!!o),onclick:() => {
          if (o) jobOpen.delete(j.record);
          else {
            jobOpen.set(j.record,{log:undefined,read:0,reading:false});
            readJobLog(j,redraw);
          }
          redraw();
        }},
          h("strong",null,jobType(j)),h("span",null,label(j.to) || "调度中心"),
          h("span",null,relative(j.started,now)),
          h("span",null,running ? elapsed(j.started,now) : duration != null ? durationText(duration) : "—"),
          h("span",{"data-state":j.state,class:"state"},running ? "运行中" : historyResult(j))),
        o ? o.log === undefined ? h("small",{class:"muted"},"正在读取日志…") : jobLog(j.id,o.log,running,j.record) : null);
    }));
  }

  // One environment on one machine: its builds, newest first, the latest with its log open.
  const shownEnv = {machine:null, env:null, jobs:null, error:null, timer:null,
    closed() { clearTimeout(this.timer); Object.assign(this,{machine:null,env:null,jobs:null,error:null,timer:null}); }};
  function drawEnv() {
    const dialog = popupFor(shownEnv,"环境构建"), e = shownEnv.env, scroll = dialog.scrollTop;
    dialog.replaceChildren(closeBar("环境构建",dialog),
      h("div",{class:"route"},h("h2",null,e.name,e.variant ? h("span",{class:"task-name"},e.variant) : null,
        h("span",{class:"task-name"},label(shownEnv.machine))),h("small",null,said(e.state) || "暂无数据")),
      shownEnv.jobs === null ? empty(shownEnv.error || "正在读取构建记录…") :
        shownEnv.jobs.length ? jobRows(shownEnv.jobs,shownEnv.now,drawEnv) : empty("暂无保留的构建记录"));
    dialog.scrollTop = scroll;
  }
  async function readEnv() {
    const machine = shownEnv.machine, name = shownEnv.env?.name;
    clearTimeout(shownEnv.timer);
    try {
      const read = await get("jobs");
      if (shownEnv.machine !== machine || shownEnv.env?.name !== name) return;
      const first = shownEnv.jobs === null;
      shownEnv.jobs = read.jobs.filter(j => j.step === "env_build" && j.to === machine && (!j.envs?.length || j.envs.includes(name)))
        .sort((a,b) => (b.started || 0) - (a.started || 0) || b.id - a.id);
      shownEnv.now = read.now + read.age;
      if (first && shownEnv.jobs.length) {
        jobOpen.set(shownEnv.jobs[0].record,{log:undefined,read:0,reading:false});
        readJobLog(shownEnv.jobs[0],drawEnv);
      }
    } catch {
      if (shownEnv.machine !== machine) return;
      shownEnv.error = "无法读取构建记录";
    }
    drawEnv();
    shownEnv.timer = setTimeout(readEnv,EVERY);
  }
  function openEnv(machine, env) {
    const dialog = popupFor(shownEnv,"环境构建");
    Object.assign(shownEnv,{machine, env, jobs:null, error:null});
    drawEnv();
    openPopup(dialog);
    readEnv();
  }
  const slurmStates = {
    PENDING:"排队中", RUNNING:"运行中", COMPLETING:"收尾中", COMPLETED:"已完成", CONFIGURING:"配置中",
    SUSPENDED:"已挂起", CANCELLED:"已取消", FAILED:"失败", TIMEOUT:"超时", PREEMPTED:"已被抢占",
    IDLE:"空闲", MIXED:"部分分配", ALLOCATED:"已分配", DOWN:"离线", DRAIN:"停止分配", DRAINING:"正在排空",
    DRAINED:"已排空", RESERVED:"已预留", MAINT:"维护中", NOT_RESPONDING:"无响应", UNKNOWN:"未知",
  };
  const slurmState = value => value?.split("+").map(k => slurmStates[k] || k).join(" · ");
  const slurmReasons = {"(Priority)":"优先级", "(QOSMaxJobsPerUserLimit)":"达到每人作业数上限", "(Resources)":"等待资源", "(Dependency)":"等待依赖",
    "(JobHeldUser)":"用户挂起", "(JobHeldAdmin)":"管理员挂起", "(ReqNodeNotAvail)":"所需节点不可用"};
  const slurmTable = rows => rows?.length ? resourceTable(["作业","名称","状态","已用时间","服务质量","节点或等待原因"],
    rows.map(([id,name,status,elapsed,qos,reason]) => [id,name,slurmState(status),elapsed,qos,slurmReasons[reason] || reason])) :
    empty(rows ? "当前账户没有作业" : "无法获取作业信息");
  function environments(m) {
    return m.environments?.length ? gridTable("env-table","max-content max-content max-content",["环境","版本","状态"],
      m.environments.map(e => gridRow(e.name,[["环境",h("strong",null,e.name),"lead"],["版本",e.variant || "—"],
        ["状态",h("span",{class:"state","data-state":e.state==="ok" ? "done" :
          ["no space","check failed","not built","spec changed","invalid spec or lock"].includes(e.state) ? "failed" : "unknown"},
          said(e.state) || "暂无数据")]],() => openEnv(m.name,e)))) :
      empty("暂无环境信息");
  }
  function Machines() {
    const root=h("div",{class:"stack"});
    return {root,need:()=>["summary"],paint(d){
      document.title="机器";
      root.replaceChildren(h("section",{class:"panel"},machineTable(d)));
    }};
  }

  function Activity(params) {
    const root=h("div",{class:"stack"});
    const query=Object.fromEntries([...params].filter(([k,v])=>["source","site","key","cursor"].includes(k) && v));
    const set = k => v => { location.hash=link("activity",{...query,cursor:null,[k]:v}); };
    return {root,need:()=>["activity",query],paint(d){
      document.title="事件";
      const issues=(d.problems||[]).map(p=>h("div",{class:"issue"},h("strong",null,taskText(p.id)),h("small",null,
        [p.active ? "未解决" : "已记录",said(p.level),p.since ? "开始于 "+full(p.since) : ""].filter(Boolean).join(" · ")),h("p",null,taskText(alertText(p.text)))));
      const ops=(d.intents||[]).map(i=>h("div",{class:"issue"},h("strong",null,said(i.kind)+" #"+i.id+" "),taskRef(i),
        h("p",null,taskText(i.note || "",i)),h("small",null,tinyTime(i.t)," · ",i.by,i.deadline ? " · 截止时间 "+full(i.deadline) : "")));
      const controls=(d.switches||[]).map(x=>h("div",{class:"issue"},h("strong",null,[said(x.name),x.target,said(x.value)].filter(Boolean).join(" · ")),
        h("p",null,x.why),h("small",null,"开始于 "+tinyTime(x.t),x.until ? " · 结束于 "+full(x.until) : " · 长期有效",x.by ? " · "+x.by : "")));
      const select=(k,text,opts)=>choice(text,[["",text],...opts],query[k] || "",set(k));
      const filters=h("div",{class:"selects"},select("source","全部来源",d.sources.map(x=>[x,said(x)])),
        select("site","全部机器",Object.keys(d.labels).map(k=>[k,label(k)])),Object.keys(query).length ? jump("#activity","清除筛选") : null);
      const scoped=query.key || query.site || query.source || query.cursor;
      const groups={};
      if(!scoped){
        groups["调度状态"]=()=>[h("p",null,"阶段自动调度 · ",d.automatic ? "开启" : "关闭"),controls,ops];
        if(issues.length)groups["问题记录"]=()=>issues;
      }
      const scope=[query.key && taskName(d.events.find(e=>e.key===query.key) || query), label(query.site),query.source && said(query.source)].filter(Boolean);
      root.replaceChildren(backLink("#"),heading("事件",scope.join(" · ") || (query.cursor ? "更早的事件" : "最近 10 条"),moreFilters(filters)),
        d.events.length ? eventList(d.events,d.now) : empty("没有匹配的事件"),
        disclosure("activity",groups,[d.next ? jump(link("activity",{...query,cursor:d.next}),"更早的事件 →") : null]));
    }};
  }
  function eventText({source,kind,message}) {
    if (source === "taskq" && kind === "advanced") return message.replace(/^(.+) queued by advance$/, "$1 已自动入队");
    if (source === "taskq" && kind === "submitted") return message.replace(/^(.+) queued by (.+)$/, "$2 已将 $1 加入队列");
    if (source === "advance") return message.replace(/^nothing to queue$/, "没有等待入队的任务")
      .replace(/^queued (.+) \(nice (.+)\): step (\d+)\/(\d+)/, "$1 已入队（优先级 $2），第 $3 步，共 $4 步")
      .replace(/^would queue (.+)$/, "预计将 $1 加入队列");
    if (source === "backup") return message.replace(/^started the backup of (.+) to (.+) \((.+) job (\d+)\)$/, "已开始将 $1 备份到 $2（$3 作业 #$4）");
    if (source !== "relay") return message;
    return (message || "").replace(/^(.+) claimed (.+) \(nice (-?\d+)\)$/, "$1 已领取 $2（优先级 $3）")
      .replace(/^started staging for (.+) to (.+) \((.+) job (\d+)\)$/, "已开始向 $2 分发 $1 的输入文件（$3 作业 #$4）")
      .replace(/^started restage of missing inputs for (.+) to (.+) \((.+) job (\d+)\)$/, "已开始向 $2 补发 $1 缺少的输入文件（$3 作业 #$4）")
      .replace(/^(.+) is done on (.+); started its fetch \((.+) job (\d+)\)$/, "$1 已在 $2 完成，开始回传结果（$3 作业 #$4）")
      .replace(/^syncing incomplete (.+) from (.+) \((.+) job (\d+)\)$/, "正在从 $2 同步未完成的 $1（$3 作业 #$4）")
      .replace(/^(.+) failed on (.+?) \((\w+)\)/, (_,key,site,reason) => `${key} 在 ${site} 上失败（${said(reason)}）`)
      .replace(/^(.+) retried on (.+): (.+)$/, "$1 已在 $2 上重试，原因是 $3")
      .replace(/^dropped the task and results for (.+) on (.+)$/, "已从 $2 移除任务 $1 及其结果");
  }
  function eventList(events,now) {
    return h("ol",{class:"timeline"},events.map(e=>{
      const text=eventText(e) || "";
      const title=taskName(e);
      const line=taskText(text,e);
      const id=e.id;
      const message=line.length>100 ? h("details",{open:id!=null && history.state?.event===id,
        ontoggle:ev=>{if(ev.target.isConnected && (ev.target.open || history.state?.event===id))
          remember({event:ev.target.open ? id : null});}},
        h("summary",null,line.slice(0,72)+"…"),h("p",null,line)) : h("p",null,line);
      return h("li",null,
        h("div",null,h("strong",null,[said(e.source),said(e.kind),label(e.site)].filter(Boolean).join(" · ")),
          e.at ? h("small",null,time(e.at,now)) : null),
        h("div",null,e.key ? h("a",{href:taskLink(e.key),title},title) : null,message));
    }));
  }

  // ---------------- views, refreshing, errors ----------------
  const VIEWS = {overview: Overview, tasks: Tasks, transfers: Transfers, activity:Activity, machines:Machines};

  function where() {
    const raw = location.hash.replace(/^#\/?/, ""), i = raw.indexOf("?");
    const path = i < 0 ? raw : raw.slice(0, i), params = new URLSearchParams(i < 0 ? "" : raw.slice(i + 1));
    if (["activity","machines"].includes(path)) return [path,params];
    if (path === "tasks") return ["tasks", params];
    if (path === "transfers") return ["transfers", params];
    return ["overview", params];
  }

  const docId = ([name, params]) => name + (params ? "?" + new URLSearchParams(params) : "");

  function paint(view, d) {
    const arrays = {
      overview: ["machines", "steps", "attention","running"],
      tasks: ["tasks"], transfers: ["transfers"], machines:["machines"], activity:["events"],
    };
    if (!Number.isFinite(d.now) || !(arrays[view.name] || []).every(k => Array.isArray(d[k]))) {
      throw new Refused("document", "无法显示调度中心的响应");
    }
    // Only advance the reading and global legend after a successful draw.
    const now = d.now + d.age, before = {...legend}, title = document.title;
    try {
      const focus=document.activeElement;
      const ref=view.root.contains?.(focus) && focusTarget(focus);
      learn(d);
      view.paint({...d, now});
      if (ref && !focus.isConnected) restoreFocus(view.root,ref);
      if (view.returning) {
        window.scrollTo(0,S.scroll[location.hash]||0);
        if (history.state?.focus) restoreFocus(view.root,history.state.focus);
        view.returning=false;
      }
    } catch (e) {
      Object.assign(legend, before);
      document.title = title;
      const err = new Refused("document", "无法显示调度中心的响应");
      err.partial = true;
      throw err;
    }
    view.minute = Math.floor(now / 60);
  }

  function focusTarget(el) {
    if(!el) return null;
    return el.getAttribute("href") || el.getAttribute("aria-label") || el.textContent;
  }

  function restoreFocus(root,target) {
    Array.from(root.querySelectorAll("a,button,select,summary,pre,[role=slider]")).find(el=>focusTarget(el)===target)?.focus({preventScroll:true});
  }

  function go() {
    if (S.signedOut) return;
    for (const {controller,view} of S.requests) if (view === S.view) controller.abort();
    clearCopyFeedback();
    closePopup();
    const raw = location.hash.replace(/^#\/?/, ""), q = new URLSearchParams(raw.split("?")[1] || "");
    const opening = raw.startsWith("task?") && q.get("key") ? () => openTask(q.get("key")) :
      raw.startsWith("machine?") && q.get("name") ? () => openMachine(q.get("name")) : null;
    if (opening) history.replaceState(history.state,"",raw.startsWith("task?") ? "#tasks" : "#machines");
    const [name, params] = where();
    S.view = VIEWS[name](params);
    S.view.name = name;
    S.view.returning=Boolean(history.state?.focus || S.scroll[location.hash]);
    S.error = null;
    S.noRetry = false;
    for (const a of document.querySelectorAll(".tabs a")) {
      const on = a.dataset.view === ({activity:"overview"}[name] || name);
      on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
    }
    const view = $("view");
    view.replaceChildren(S.view.root);

    const id = docId(S.view.need());
    let had = S.docs[id];
    document.title = {overview:"概览",tasks:"任务",machines:"机器",transfers:"传输",activity:"事件"}[name];
    view.setAttribute("aria-label", document.title);
    if (had) {
      try {
        paint(S.view, {...had,stale:true,age:had.age + (performance.now() - had.received) / 1000});
      } catch {
        delete S.docs[id];
        S.view.root.replaceChildren();
        had = null;
      }
    }
    view.setAttribute("aria-busy", had ? "false" : "true");
    if (!had) S.view.root.prepend(h("p", {class: "muted loading"}, "正在读取调度中心数据…"));
    window.scrollTo(0, had && S.scroll[location.hash] || 0);
    banner();
    reload();
    opening?.();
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
    if (S.error) $("banner-act").disabled = true;
    let again = true;
    try {
      view.secondary?.();
      const d = await get(...need);
      if (seq !== S.seq) return;
      const now = d.now + d.age;
      const changed = view.redraw || !d[VALIDATED] || view.stale !== d.stale ||
        (view.name === "transfers" && !d.stale && d.transfers.some(x =>
          x.phase === "copying" && currentSample(x,now) !== currentSample(x,d.now + S.docs[id].age)));
      view.redraw = false;
      delete d[VALIDATED];
      if (changed || (view.name === "overview" && view.minute !== Math.floor(now / 60))) paint(view, d);
      else {
        view.advance?.(now);
        for (const el of view.root.querySelectorAll("[data-clock]")) {
          if (el.isConnected) clocks.get(el)?.(now);
        }
      }
      if (["task","job","activity"].includes(view.name) && S.detail && S.detail !== id) delete S.docs[S.detail];
      if (["task","job","activity"].includes(view.name)) S.detail = id;
      S.docs[id] = d;
      view.stale = d.stale;
      S.error = null;
    } catch (e) {
      if (seq !== S.seq) return;
      if (e.kind === "not_found") delete S.docs[id];
      if (e.partial || (view.name === "transfers" && S.docs[id])) {
        const previous = S.docs[id];
        try {
          if (previous) paint(view,{...previous,stale:true});
          else view.root.replaceChildren(empty("暂无可读取的数据"));
        } catch {
          delete S.docs[id];
          view.root.replaceChildren(empty("无法恢复之前的数据"));
        }
      }
      S.error = view.refused && view.refused(e) ? null : e;
      again = !NO_RETRY.has(e.kind);
    }
    S.pending = null;
    S.noRetry = !again;
    view.root.querySelector(":scope > .loading")?.remove();
    $("banner-act").disabled = false;
    $("view").setAttribute("aria-busy", "false");
    banner();
    const live = view.name === "transfers" && S.docs.transfers?.transfers?.length;
    const delay = S.error ? EVERY : live ? LIVE : ["overview", "tasks"].includes(view.name) ? 2000 : EVERY;
    if (again && !document.hidden) S.timer = setTimeout(tick, delay);
  }

  function tick() {
    S.timer = null;
    if (!document.hidden) reload();
  }

  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && !S.pending && !S.noRetry) reload();
  });

  function banner() {
    const e = S.error, b = $("banner"), act = $("banner-act");
    const had = S.view && S.docs[docId(S.view.need())];
    b.hidden = !e && !had?.stale;
    if (b.hidden) return;
    act.hidden = !e;
    if (!e) {
      $("banner-text").textContent = "刷新延迟，当前显示的是 " + full(had.now) + " 的数据。";
    } else if (e.kind === "signed_out") {
      $("banner-text").textContent = "登录已失效，页面无法继续刷新。";
      act.textContent = "重新登录";
      act.onclick = () => location.reload();
    } else if (e.kind === "version") {
      $("banner-text").textContent = `页面版本已过期。${e.message}。`;
      act.textContent = "重新加载";
      act.onclick = () => location.reload();
    } else if (e.kind === "bad_request") {
      $("banner-text").textContent = "链接无效，请返回任务列表选择任务。";
      act.textContent = "打开任务列表";
      act.onclick = () => { location.hash = "#tasks"; };
    } else {
      $("banner-text").textContent = had ? `刷新失败，${e.message}。当前显示的是 ${full(had.now)} 的数据。` : `读取失败，${e.message}。`;
      act.textContent = "重试";
      act.onclick = reload;
    }
  }

  document.querySelector(".skip").onclick = e => { e.preventDefault(); $("view").focus(); };
  document.addEventListener("keydown", e => {
    if (S.view?.focus && e.key === "/" && !e.ctrlKey && !e.altKey && !e.metaKey && !/^(input|textarea|select)$/i.test(document.activeElement.tagName)) {
      e.preventDefault();
      S.view.focus();
    }
  });

  history.scrollRestoration = "manual";
  document.addEventListener("click",e=>{
    const a=e.target.closest("a[href^='#']");
    if(!a || e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey || e.shiftKey || S.signedOut) return;
    const [path, query] = a.getAttribute("href").slice(1).split("?"), params = new URLSearchParams(query);
    if (path === "task" && params.get("key")) {
      e.preventDefault();
      return openTask(params.get("key"));
    }
    if (path === "machine" && params.get("name")) {
      e.preventDefault();
      return openMachine(params.get("name"));
    }
    remember({focus:a.getAttribute("href")});
  });
  window.addEventListener("hashchange", e => {
    if (S.signedOut) return;
    const old = new URL(e.oldURL).hash;
    S.scroll[old] = window.scrollY;
    if (!history.state) remember({from:old||"#"});
    go();
  });
  go();
})();
