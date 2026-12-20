"use strict";
(() => {
  const API = "api/v10/", SPEAKS = 10, LIVE = 1500, EVERY = 5000, REQUEST_MAX = 20000, PAGE = 200, NO_RETRY = new Set(["signed_out", "version", "not_found", "bad_request"]);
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
    $("reading").textContent = "";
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
      const missing = {task:"未找到该任务",job:"作业记录已变更或已移除，请刷新作业列表"};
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
  const active = ["running", "overdue"], waiting = ["ready", "pending", "sending"];
  const taskList = (words, extra) => link("tasks", {word:words.join(",") || "all", ...extra});
  function notice(text, action) {
    return h("div", {class:"notice"}, icon("alert"), h("div", null, text), action);
  }
  const stepTitle = value => value?.replace(/, step (\d+)\/(\d+)(?: \((.*)\))?$/, (_,i,n,name) =>
    ` · 第 ${i} 步，共 ${n} 步` + (name ? " · " + name : ""));
  const stepNames = {train:"训练", training:"训练", eval:"评估", evaluation:"评估", score:"评分", predict:"预测",
    test:"测试", validate:"验证", inference:"推理", preprocess:"预处理", postprocess:"后处理"};
  const stepName = value => Object.hasOwn(stepNames,value) ? stepNames[value] : value?.replace(/^Step (\d+)$/, "第 $1 步");
  function taskName(t) {
    return t.stage_title || stepTitle(t.title) || t.key;
  }
  function identity(t) {
    const name = taskName(t);
    const sub = [t.phase || (!t.title && !t.stage_title && stepName(t.step)), !t.stage_title && t.group]
      .filter(v => v && v !== name);
    return h("a", {class:"identity", href:taskLink(t.key), title:t.key, "aria-label":name},
      h("strong", null, keyText(name)), sub.length ? h("small", null, sub.join(" · ")) : null);
  }

  const progressValue = t => t.word === "done" ? 1 : Number.isFinite(t.frac) ? t.frac : null;
  function progress(t, now) {
    const frac = progressValue(t);
    if (t.word === "done") return h("span",null,"100%");
    if (frac == null) return h("span", {class:"muted"}, t.since && active.includes(t.word) ? ["已运行 ",elapsed(t.since,now)] : "—");
    return h("div", {class:"line", title:t.total ? `${t.epochs} / ${t.total}` : null}, meter(frac), pct(frac));
  }
  function eta(t, now) {
    if (t.word === "overdue") return state(t.word);
    if (!t.eta || t.eta <= now) return h("span", {class:"muted"}, "—");
    return clock(h("span", {class:"estimate"}), now, at => t.eta > at
      ? [time(t.eta, at), h("small", null, span(t.eta - at) + "后")] : "—");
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

  function metrics(d, n, running) {
    const sum = words => words.reduce((a,w) => a + (n[w] || 0), 0);
    const f = d.finish, left = n.all - (n.done || 0);
    const outstanding = legend.order.filter(w => w !== "done");
    const metric = (title, value, text, words) => h("a", {class:"metric", href:taskList(words || outstanding)},
      h("span", {class:"metric-name"}, title), h("strong", null, d.queue_ok ? value : "—"), d.queue_ok ? h("small", null, text) : null);
    const eta = f.eta > d.now;
    const duration = eta ? span(f.eta - d.now) :
      f.tasks || f.unknown ? "未知" : f.stuck ? "受阻" : left ? "未知" : "已完成";
    const blocked = sum(problemWords);
    const busy = new Set(running.map(t => t.where || d.hub)).size;
    const forecast = f.tasks + (f.unknown || 0) + (f.stuck || 0);
    const coverage = f.tasks < forecast ? ` · 已估算 ${fmt(f.tasks)} / ${fmt(forecast)} 个阶段` : "";
    return h("section", {class:"panel metrics", "aria-label":"队列统计"},
      metric("运行中", fmt(sum(active)), n.overdue ? fmt(n.overdue) + " 个已超时" : "分布在 " + fmt(busy) + " 台机器上", active),
      metric("等待中", fmt(sum(waiting)), fmt(n.ready || 0) + " 个已就绪", waiting),
      metric("未完成", fmt(left), fmt(blocked) + " 个受阻", outstanding),
      metric("预计剩余时间", duration, eta ? ["预计完成时间 ", time(f.eta,d.now),coverage] :
        f.unknown ? fmt(f.unknown) + " 个尚未估算" : f.stuck ? fmt(f.stuck) + " 个受阻" : "", null));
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
      const text = alertText(a.text);
      return notice([key ? h("a", {href:taskLink(key)}, text) : text,
        a.since ? h("span", {class:"muted"}, " · 开始于 ", time(a.since, d.now)) : null]);
    });
    if (d.checked && d.now - d.checked > 900) issues.unshift(notice("距上次调度已过去 " + span(d.now - d.checked) + "，数据可能已过期。"));
    if (!d.queue_ok) issues.unshift(notice("调度中心队列不可用，任务统计可能不完整。"));
    if (blocked.length) {
      const facts = blocked.map(w => `${said(w)} ${n[w]} 个`);
      issues.push(notice(facts.join(" · "), jump(taskList(blocked), "查看任务")));
    }
    if (!issues.length && machineIssues.length) issues.push(notice("请检查机器 · " + machineIssues.map(m => m.label).join(", ")));
    return issues;
  }

  function drains(m) {
    return (m.drains || []).map(x=>[x.target,x.scheduled ? "当前不在运行时段" :
      x.value==="soft" ? "完成当前任务后停止" : "停止接收新任务",
      x.scheduled ? null : x.why,x.until ? "至 "+full(x.until) : null].filter(Boolean).join(" · "));
  }

  function capacity(m) {
    if (m.scheduler === "slurm") return m.jobs && !m.stale ?
      `我的 Slurm 作业 · ${m.jobs.running} 个运行，${m.jobs.queued} 个排队` : "无法获取作业信息";
    return m.free_slots == null ? "空闲槽位未知" : `空闲槽位 ${m.free_slots} / ${m.slots}`;
  }

  function machines(d, directory=false) {
    return h("section", {class:"panel machines"},
      directory ? null : h("div", {class:"section-title"}, h("h2", null, "机器"), count(d.machines.length), jump("#machines","查看全部")),
      d.machines.length ? d.machines.map(m => {
        const run = m.running.length, known = d.queue_ok && !m.stale && !m.count.unobserved && !m.count.stopping;
        const status = m.paused ? "已暂停" : m.stale ? "数据已过期" : !known ? "运行状态未知" : run ? run + " 个运行中" : "暂无运行任务";
        const detail = capacity(m);
        const extras = d.queue_ok && !m.stale ? ["ready","sending","back","stopping","unobserved"].filter(w => m.count[w]).map(w => `${m.count[w]} 个${said(w)}`) : [];
        return h("article", {class:"machine"},
          h("a", {href:link("machine",{name:m.name}), title:m.read ? "上次读取时间 " + full(m.read) : "暂无报告"},
            h("div", null, h("strong", null, m.label), h("small", null, detail)),
            h("span", {class:"activity"}, h("span", {class:"signal"}, status),
              h("small", null, extras.join(" · ")))),
          m.paused ? h("p", {class:"caution"}, m.paused) : null,
          drains(m).map(text=>h("p",{class:"caution"},text)),
          m.stale ? h("p", {class:"caution"}, m.read ? ["上次在线时间 ", time(m.read, d.now)] : "暂无报告") : null,
          m.held.map(t => h("p", {class:"caution"}, "暂缓执行 · ", h("a", {href:taskLink(t.key)}, t.key), " · ", alertText(t.why))));
      }) : empty("尚未配置机器"));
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
      jobs:"作业",job:"作业详情",activity:"事件",transfers:"传输"}[href.slice(1).split("?")[0]] || "概览";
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

  function Machine(params) {
    const name = params.get("name"), root = h("div",{class:"machine-detail stack narrow"});
    const back = backLink("#machines");
    return {
      root, need:() => ["资源与排队","设备资源","工作进程"].includes(history.state?.panel) ?
        ["summary",{machine:name}] : ["summary"],
      paint(d) {
        const m = d.machines.find(m => m.name === name);
        document.title = "机器 · " + (m?.label || name);
        if (!m) return root.replaceChildren(back,empty("该机器已从配置中移除"));
        const cluster=m.scheduler==="slurm";
        const groups = {
          [cluster ? "资源与排队" : "设备资源"]: () => resources(m),
          "运行环境": () => [environments(m),jump(link("jobs",{type:"env_build",machine:name}),"构建历史 →")],
          "工作进程": () => workerPanel(m)
        };
        const warnings = (m.environments || []).filter(e=>!["ok","not spec-built","building"].includes(e.state));
        root.replaceChildren(back,heading(m.label,capacity(m),
          m.paused ? "已暂停" : m.stale ? "数据已过期" : !d.queue_ok ? "状态未知" : m.read ? ["上次读取 ",time(m.read,d.now)] : "暂无报告"),
          ...[m.paused,...drains(m), m.stale && "机器数据可能已过期，以下为上次读数。",
            m.count.unobserved && "部分任务状态待确认",m.count.stopping && "有任务正在停止",
            ...warnings.map(e=>e.name+" · "+said(e.state))].filter(Boolean).map(t=>notice(t)),
          ...m.held.map(t=>notice(["暂缓执行 · ",taskRef(t.key)," · ",alertText(t.why)])),
          d.queue_ok ? runningList(m.running,d.now,taskList([],{machine:name})) : notice("无法获取运行中的任务"),
          disclosure(name,groups,[jump(link("jobs",{machine:name}),"相关作业"),jump(link("activity",{site:name}),"机器事件")]));
      },
    };
  }

  function resources(m) {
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
      panels.push(section("我的作业", slurmTable(m.squeue)));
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
        h("small",null,"已分配 / 总量")));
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
  function runningList(tasks, now, href) {
    const rows = [...tasks].sort((a,b) => compare(a.eta,b.eta));
    return h("section", {class:"panel running"},
      h("div", {class:"section-title"}, h("h2", null, "运行中的任务"), count(rows.length),jump(href,"查看机器全部任务")),
      rows.length ? h("div", {class:"run-list"},
        h("div", {class:"run-row headings"}, ["任务","进度","阶段预计完成 ↓"].map(text => h("span", null,text))),
        rows.slice(0,12).map(t => h("div", {class:"run-row"}, identity(t),
          progress(t, now), eta(t, now))),
        rows.length > 12 ? jump(href, "全部运行中的任务") : null) : empty("暂无运行中的任务"));
  }

  const recentLink = hours => taskList(["done"],{sort:"finished",dir:"desc",period:hours});
  function activityWindow(d, n) {
    const bins = d.completions || [], peak = Math.max(1,...bins);
    const hours = Math.round(d.window/3600);
    const step = d.window / (bins.length || 12);
    const bars = bins.map((value,i) => {
      const start = d.now - d.age - (bins.length-i)*step;
      const text = when(start,d.now)+" – "+when(start+step,d.now)+" · "+value+" 个已完成";
      const bar=h("i");
      bar.style.height=(value/peak*100)+"%";
      return h("div",{title:text,"aria-label":text},h("b",null,value),h("span",null,bar));
    });
    return section("最近 "+hours+" 小时",[
      h("div",{class:"trend"},bars),
      bins.length ? h("div",{class:"axis"},time(d.now-d.age-d.window,d.now),h("span",null,"每 "+step/3600+" 小时"),time(d.now-d.age,d.now)) : null,
      d.failed ? h("p",{class:"failure-history muted"},`最近 ${hours} 小时有 ${d.failed} 个任务失败`,
        n.failed ? null : " · 当前无失败任务") : null,
      (d.recent || []).slice(0,4).map(t=>h("div",{class:"digest"},identity(t),time(t.finished,d.now)))],
      jump(recentLink(hours),fmt(d.done || 0)+" 个已完成 →"));
  }

  function upNext(d) {
    const soon = d.soon.filter(t=>t.eta>d.now);
    return h("section",{class:"panel detail running"},
      h("div",{class:"section-title"},h("h2",null,"即将完成"),jump(taskList(active,{sort:"eta"}),"全部运行中任务 →")),
      soon.length ? soon.slice(0,3).map(t=>h("div",{class:"digest"},identity(t),eta(t,d.now))) :
      empty(d.running.length ? "未来 24 小时暂无预计完成的任务" : "暂无运行中的任务"));
  }

  function queueMix(d) {
    const mix = d.steps.map(s=>({step:s.step,n:sumWords(s.count,waiting)})).filter(s=>s.n).sort((a,b)=>b.n-a.n);
    const total=mix.reduce((n,x)=>n+x.n,0);
    if (!total) return null;
    return section("各阶段等待中的任务",mix.slice(0,5).map(x=>h("a",{class:"mix",href:taskList(waiting,{stage:x.step})},
      h("span",null,stepName(x.step)),meter(x.n/total),fmt(x.n))),jump(taskList(waiting),"全部等待中任务 →"));
  }

  function Overview() {
    const root = h("div", {class:"overview"});
    const transfers = h("section", {class:"panel mini-transfers"},empty("正在读取传输信息…"));
    let fetching = false, next = 0;
    return {
      root, need: () => ["summary"],
      paint(d) {
        const n = totals(d), issues = attention(d,n), running = d.running;
        document.title = d.queue_ok ? "概览 · " + ((n.running || 0) + (n.overdue || 0)) + " 个任务运行中" : "队列不可用";
        const pulse = d.queue_ok ? [upNext(d)] : [empty("无法获取运行中的任务")];
        root.replaceChildren(...issues.slice(0, 2),
          issues.length > 2 ? h("details", {class:"alerts",open:root.querySelector(".alerts")?.open},
            h("summary",null,`另有 ${issues.length-2} 条提醒`), issues.slice(2)) : "",
          metrics(d,n,running),
          h("div", {class:"columns dashboard"},
            h("div", {class:"stack"},pulse,transfers),
            h("div", {class:"stack"},machines(d))),
          disclosure("overview",d.queue_ok ? {"完成趋势":()=>activityWindow(d,n),
            ...(sumWords(n,waiting) ? {"等待分布":()=>queueMix(d)} : {})} : {},
            [jump("#jobs","查作业"),jump("#activity","看事件")]));
      },
      async secondary() {
        if (fetching || performance.now() < next) return;
        fetching = true;
        try {
          const read = await get("transfers");
          if (this !== S.view) return;
          if (!Array.isArray(read.transfers) || !Number.isFinite(read.now)) throw new Refused("document", "传输数据无效");
          const d = {...read, now:read.now + read.age};
          transfers.replaceChildren(h("div", {class:"section-title"}, h("h2", null, "传输"), count(d.transfers.length), jump("#transfers","查看全部")),
            d.stale ? notice("传输状态刷新延迟，显示上次读数") : "",
            ...(d.transfers.length ? d.transfers.slice(0,3).map(x => transfer(x, d, true)) : [empty("暂无正在进行的传输")]));
          S.docs.transfers = read;
          next = d.transfers.length ? 0 : performance.now() + EVERY;
        } catch {
          if (this === S.view) {
            next = performance.now() + EVERY;
            transfers.replaceChildren(h("h2", null, "传输"), empty("无法获取传输状态"));
          }
        } finally {
          fetching = false;
        }
      },
    };
  }

  // ---------------- task browser ----------------
  const collator = new Intl.Collator("zh-CN", {numeric:true});
  const COLS = [
    ["key", "任务"], ["group", "组"], ["word", "状态"],
    ["finished","完成时间"], ["added","添加时间"], ["since","开始时间"], ["where", "机器"], ["frac", "进度"], ["eta", "阶段预计完成"], ["rank", "队列"], ["nice", "优先级"], ["note", "备注"],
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
    const f = Object.fromEntries(["q","machine","stage","sort","dir","period"].map(k => [k,params.get(k) || ""]));
    f.q ||= params.get("step") || "";
    if (!["24","168","720"].includes(f.period)) f.period="";
    if (!COLS.some(([k]) => k === f.sort)) f.sort = "";
    let normalize = (f.sort && f.dir === "desc" ? "desc" : "") !== f.dir;
    if (normalize) f.dir = "";
    const w = params.get("word");
    const words = new Set(w && w !== "all" ? w.split(",").filter(Boolean) : []);
    let doc, limit = history.state?.limit || PAGE;
    const search = h("input", {type:"search", id:"search", placeholder:"搜索任务、组或阶段…", "aria-label":"筛选任务",
      autocomplete:"off", spellcheck:"false", value:f.q, oninput:() => { f.q = search.value; change(); }});
    const filters = h("div", {class:"filters"});
    const presets = h("div",{class:"presets",role:"group","aria-label":"快捷视图"});
    const views = [
      ["全部",[]],["运行中",active,"eta"],["等待中",waiting,"rank"],
      ["最近完成",["done"],"finished","desc"],["最近添加",[],"added","desc"],
      ["需关注",[...problemWords,"overdue","unobserved"]],
    ];
    const place = t => t.where || (t.word==="done" ? t.last_site : null);
    function preset(states,sort="",dir="") {
      words.clear();
      for (const w of states) if (legend.order.includes(w)) words.add(w);
      Object.assign(f,{sort,dir,period:""});
      change();
    }
    const total = h("span", {class:"muted", "aria-live":"polite"});
    const body = h("div", {class:"results"});
    const more = btn("more", "", () => { limit += PAGE; remember({limit}); draw(); });
    const warning = h("div");
    const reset = btn("jump", "清除筛选", () => {
      f.q = f.machine = f.stage = f.period = f.sort = f.dir = search.value = "";
      words.clear();
      change();
    });
    const root = h("div", {class:"tasks"},warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, presets,h("div", {class:"toolbar"}, h("label", {class:"search"}, icon("search"), search), moreFilters(filters)),
        h("div", {class:"matches"},total,reset)), body, more));

    function change() {
      limit = PAGE;
      if (!["added","finished","since"].includes(f.sort)) f.period="";
      const hash = link("tasks", {...f, word:[...words].join(",") || "all"});
      history.replaceState({...history.state,limit}, "", hash);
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
        .map(v => [v, k === "machine" ? label(v) : stepName(v)])], f[k], value => { f[k] = value; change(); });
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
      filters.replaceChildren(select("machine","全部机器",doc.tasks.map(place)),
        select("stage","全部阶段",doc.tasks.map(t=>t.step)),
        ...(timeline ? [choice("时间范围",[["","不限时间"],["24","最近 24 小时"],["168","最近 7 天"],["720","最近 30 天"]],
          f.period,k=>{ f.period=k; change(); })] : []),
        choice("排序方式", [["","默认排序"], ...sorts], f.sort, k => { f.sort=k; f.dir=["added","finished","since"].includes(k) ? "desc" : ""; change(); }),
        btn("icon-btn", icon("sort"), () => { f.sort ||= "word"; f.dir = f.dir ? "" : "desc"; change(); }));
      filters.lastChild.setAttribute("aria-label","反转排序顺序");
      const terms = f.q.toLowerCase().split(/\s+/).filter(Boolean);
      const rows = doc.tasks.filter(t => {
        if (words.size && !words.has(t.word)) return false;
        if ((f.machine && place(t) !== f.machine) || (f.stage && t.step !== f.stage)) return false;
        if (timeline && f.period && !(t[dateField] >= doc.now-Number(f.period)*3600)) return false;
        if (terms.length) {
          const hay = [t.key,t.title,t.stage_title,t.step,t.group,t.phase].join(" ").toLowerCase();
          if (!terms.every(q => hay.includes(q))) return false;
        }
        return true;
      }).sort(order);
      total.textContent = doc.queue_ok ? `匹配 ${fmt(rows.length)} / ${fmt(doc.tasks.length)} 个任务` :
        rows.length ? `已知 ${fmt(rows.length)} 个任务` : "无法获取队列总数";
      reset.hidden = !(words.size || f.q || f.machine || f.sort || f.stage);
      const heading = (k,text) => h("button", {type:"button", "aria-label":"按此列排序：" + text, onclick:() => sort(k)},
        text, k === f.sort ? f.dir ? " ↓" : " ↑" : null);
      const layout = "task-row"+(dateField ? " dated" : "");
      const dateCell = t => h("span",{class:"task-time"},h("small",null,dateName),
        t[dateField] ? h("time",{title:tinyTime(t[dateField])},full(t[dateField])) : "—");
      const headers = h("div", {class:layout+" headings"},heading("key","任务"),heading("word","状态"),heading("where","机器"),
        dateField ? heading(dateField,dateName) : heading("frac","进度"));
      const update = t => {
        if (dateField) return dateCell(t);
        if (active.includes(t.word)) return [progress(t,doc.now),t.eta>doc.now ? eta(t,doc.now) : null];
        if (t.finished) return time(t.finished,doc.now);
        if (t.rank) return "排队第 "+fmt(t.rank)+" 位";
        return t.frac!=null ? progress(t,doc.now) : t.note || "";
      };
      body.replaceChildren(headers,...rows.slice(0,limit).map(t=>h("div",{class:layout},
        identity(t),state(t.word),h("span",{class:"where"},label(place(t))),
        h("div",{class:"update"},update(t)))));
      if (!rows.length) body.replaceChildren(empty(!doc.queue_ok ? "调度中心队列不可用，无法确认任务。" :
        doc.tasks.length ? "没有匹配的任务，请尝试清除筛选条件。" : "队列为空。"));
      more.hidden = rows.length <= limit;
      more.textContent = `再显示 ${Math.min(PAGE,rows.length-limit)} 个任务`;
      if (refocus) Array.from(root.querySelectorAll("[aria-label]")).find(el => el.getAttribute("aria-label") === refocus)?.focus({preventScroll:true});
    }

    return {
      root, need: () => ["tasks"], focus: () => search.focus(),
      advance(now) { doc.now = now; if (f.period) draw(); },
      paint(d) {
        doc = d;
        if (cleanTaskWords(words, legend.order) || normalize) {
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
      case "workspace": return `等待 ${r.owner} 释放工作区 ${r.path}`;
      case "mount": return `等待 ${r.owner} 释放挂载目录 ${r.path}`;
      case "held": return `暂缓分发（${r.detail}）`;
      case "failed_step": return `等待 ${r.path}，第 ${r.step} 步失败（已完成 ${r.done}/${r.total} 步，taskq show ${r.key}）`;
      case "waiting": return `等待 ${r.path}（已完成 ${r.done}/${r.total} 步）`;
      case "unqueued": return `等待 ${r.path}（已完成 ${r.done}/${r.total} 步，尚无步骤入队）`;
      case "publishing": return `等待 ${r.path}（已完成 ${r.done}/${r.total} 步，待发布结果或移除最后一份执行端副本）`;
      case "dependencies": return r.items.map(placementReason).join("；");
      case "sites": return r.by_site.map(([n,reason])=>label(n)+" · "+placementReason(reason)).join("；");
      case "progress": return `${r.sites.map(label).join("、")} 上已有进度，但不在允许的执行位置中`;
      case "all_skipped": return `所有候选机器（${r.sites.map(label).join("、")}）均已释放并跳过此任务`;
      default: return r.code;
    }
  }
  function guidance(action,key) {
    return ({
      resume:`运行 taskq resume ${key} 恢复任务。`,
      wait_retry:"任务会自动重试。",
      retry:`修复问题后运行 taskq retry ${key}。`,
      check_inputs:`输入文件就绪后将自动启动。运行 taskq show ${key} --spec 查看所需文件。`,
      switches:"调度中心已暂停分发任务。运行 taskq switches 查看维护开关。",
      check_skips:`所有候选机器都无法执行此任务。运行 taskq show ${key} --spec 查看原因，修复后运行 taskq retry ${key}。`,
      nice:`运行 taskq nice <N> ${key}，调低 N 可提高任务优先级。`,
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
    for (const i of why.intents || []) rows.push(["进行中 · " + said(i.kind) + " #" + i.id,i.note || i.key]);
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

  function taskRecord(d,key) {
    const changes=d.execution?.changes, events=d.why.timeline;
    return [changes?.length ? resourceTable(["记录时间","状态","机器"],
      changes.map(x=>[tinyTime(x.at),said(x.word),machineLink(x.site) || "—"])) : null,
      events?.length ? eventList([...events].reverse(),d.now) : null,
      d.jobs===null ? empty("无法获取相关作业记录") :
        d.jobs?.length ? section("相关作业",[...d.jobs].reverse().map(j=>jobCard(j,d))) : null,
      jump(link("activity",{key}),"查看全部事件 →")];
  }

  function taskOutput(d) {
    const e=d.execution;
    if (!Object.keys(e?.logs || {}).length) return empty("暂无工作进程输出");
    return [e.clipped ? h("small",null,"仅显示部分内容") : null,
      Object.entries(e.logs).map(([name,lines])=>h("div",null,h("small",null,name),h("pre",null,lines.join("\n"))))];
  }

  function Task(params) {
    const key = params.get("key"), root = h("div", {class:"task stack narrow"}), back=backLink("#tasks");
    return {
      root, need:() => ["task",history.state?.panel ? {key,detail:1} : {key}],
      paint(d) {
        const t=d.task, why=d.why, planned=d.pipeline?.nodes.find(n=>n.key===key);
        const word=t?.word || why.word || planned?.word;
        const name=taskName(t || planned || {key}), entity=JSON.stringify([key,t?.added]);
        if (history.state?.panel && history.state.entity!==entity) {
          remember({entity,panel:null});
          clearCopyFeedback();
        }
        document.title = "任务 · " + name;
        const machine=t?.where || t?.last_site || planned?.last_site;
        const rows=[];
        if (machine) rows.push([t?.where ? "机器" : "上次执行机器",machineLink(machine)]);
        if (t && active.includes(word)) {
          if (t.frac!=null) rows.push(["进度",progress(t,d.now)]);
          if (t.eta>d.now) rows.push(["阶段预计完成时间",clock(h("span"),d.now,at=>t.eta>at?full(t.eta):"—")]);
          if (t.since) rows.push(["开始运行时间",[time(t.since,d.now)," · ",elapsed(t.since,d.now)]]);
          if (t.last) rows.push(["最近进展",[time(t.last,d.now)," · ",elapsed(t.last,d.now,"前")]]);
        }
        if (word==="done" && t?.finished) rows.push(["完成时间",tinyTime(t.finished)]);
        if (waiting.includes(word) && t?.rank) rows.push(["排队位置","#"+fmt(t.rank)]);
        const failure=why.fail_tail;
        const pending=word==="pending", p=why.placement;
        const reason=p?.why?.code==="dependencies" && d.pipeline?.has_links ? "等待上游任务完成，查看流水线了解进度。" :
          p?.why ? placementReason(p.why) : p?.by_site?.length>1 ? "暂无可用机器，查看调度原因了解各机器的限制。" :
          placementReason(p?.by_site?.[0]?.[1] || why.places_reason) || "本次提交尚无分配记录";
        const explanation=pending ? reason : word==="ready" ? "已就绪，等待工作进程领取。" :
          word==="unobserved" ? "暂时无法确认执行状态。" :
          problemWords.includes(word) ? why.stopped || failure?.why || said(why.failure_class) : null;
        const hint=guidance(why.action,/^[\w./-]+$/.test(key) ? key : "'"+key.replaceAll("'","'\\''")+"'");
        const step=t?.phase || (t?.stage_title ? null : stepTitle(t?.title) || stepName(t?.step || planned?.step));
        const groups={};
        if (pending || problemWords.includes(word)) groups["调度原因"]=()=>scheduling(why,t);
        if (t && !["ready","pending"].includes(word)) groups["查看日志"]=()=>taskOutput(d);
        if (d.pipeline?.nodes.length>1 || d.pipeline?.has_links) groups["流水线"]=()=>contextPanel(d,key);
        groups["任务记录"]=()=>taskRecord(d,key);
        groups["执行配置"]=()=>[executionPanels(d,key),why.ws ? section("工作区",[facts([["工作区",why.ws.path]]),
          ...why.ws.cmds.map(cmd=>h("pre",null,cmd))]) : null];
        if (!pending && !problemWords.includes(word) && word!=="done") groups["调度详情"]=()=>scheduling(why,t);
        root.replaceChildren(back,heading(name,step!==name ? step : "",state(word)),
          h("div",{class:"detail"},checkQueue(d),
            rows.length ? facts(rows) : null,
            d.transfer ? transfer(d.transfer,{...d,transfers:[d.transfer]},true) : null,
            explanation ? h("p",{class:"explanation"},explanation) : null,
            t?.note ? h("p",{class:"muted"},t.note) : null,
            hint ? h("p",{class:"hint"},hint) : null),
          disclosure(entity,groups,[copyButton(key,"复制标识")]));
      },
      refused(e) {
        if (e.kind !== "not_found") return false;
        document.title = "未找到任务";
        root.replaceChildren(back, empty(e.message));
        return true;
      },
    };
  }

  function size(b) {
    if (!Number.isFinite(b) || b < 0) return "—";
    const k = Math.min(4, Math.floor(Math.log10(Math.max(1,b)) / 3));
    return Number((b / 1000 ** k).toFixed(k ? 2 : 0)) + " " + ["B","KB","MB","GB","TB"][k];
  }

  function backupStatus(d) {
    return (d?.backups || []).map(b => h("p", {class:"backup-status"},
      h("strong", null, (d.labels[b.machine] || b.machine) + " 备份 · " + said(b.state)),
      h("small", null, b.success ? "上次成功时间 " + full(b.success) : "近期没有成功记录",
        b.state !== "running" && b.next > d.now ? clock(h("span"),d.now,at => b.next > at ? [" · 下次最早运行时间 ",time(b.next,at)] : "") : null)));
  }

  function jobLog(id, log, active, record) {
    return h("div", {class:"job-log"},
      h("div", {class:"section-title"}, h("strong",null,"近期日志"), log ? copyButton(log,"复制日志","job-log:" + record) : null),
      log ? h("pre", {tabindex:0, "aria-label":"作业日志 #" + id}, log) :
        h("small",null,active ? "正在等待日志输出…" : "暂无日志输出"));
  }

  const transferColumns = ["来源 → 目标","任务","传输进度","预计剩余"];
  const durationText = seconds => seconds < 60 ? Math.ceil(Math.max(0,seconds)) + " 秒" : span(seconds);

  const jobTask = j => j.stage_title || j.key?.split("/").slice(-2).join("/");

  function transferSummary(x,d,{wait,fraction,finish,phase}) {
    const name = jobTask(x) || jobType(x);
    const comparing = !wait && fraction == null && x.scanned != null && x.checked != null && ["checking","scanning"].includes(x.phase);
    const progress = comparing ? h("span",{class:"x-counts"},
      h(x.phase==="scanning" ? "strong" : "small",null,label(x.source)," 扫描 ",fmt(x.scanned)," 项"),
      h(x.phase==="checking" ? "strong" : "small",null,label(x.destination),x.step !== "backup" && x.sent > 0 ? " 复核 " : " 核对 ",fmt(x.checked)," 项")) : phase;
    const cells=[
      h("strong",null,label(x.source)," → ",label(x.destination)),
      h("span",{class:"x-task",title:name},name),
      wait || (fraction!=null ? [pct(fraction),meter(fraction)] : progress),
      finish ? clock(h("span"),d.now,at=>finish>at ? durationText(finish-at) : "等待更新") :
        wait ? "" : fraction!=null ? phase || "测速中…" : (["copying","scanning","checking"].includes(x.phase)) && x.total==null ? "总量待定" : ""
    ];
    return h("summary",{class:"x-grid"},
      cells.map(value=>h("span",{class:"x-cell"},value)),
      h("span",{class:"x-toggle","aria-hidden":"true"}));
  }

  const currentSample = (x, now) => x.clocked && Number.isFinite(x.last) && now - x.last <= 8 && x.last <= now + 2;

  function transfer(x, d, mini) {
    const fraction = x.phase !== "finished" && x.total > 0 && Number.isFinite(x.moved) && x.moved >= 0
      ? Math.min(1,x.moved/x.total) : null;
    const copying = x.phase === "copying";
    const current = !d.stale && currentSample(x,d.now);
    const source = d.labels[x.source] || x.source || "源端";
    const destination = d.labels[x.destination] || x.destination || "目标端";
    const scanning = x.scanned != null && x.total == null && (x.phase === "scanning" || (copying && current && !x.speed && !x.sent));
    const recheck = x.step !== "backup" && x.phase === "checking" && x.sent > 0;
    const checked = x.checked == null ? "等待核对" : (recheck ? "已复核 " : "已核对 ") + fmt(x.checked) + " 项";
    const phase = x.phase === "checking" ? destination + " " + checked :
      scanning ? source + " 已扫描 " + fmt(x.scanned) + " 项" :
      copying && current && x.total == null ? (x.sent > 0 ? "已传 " + size(x.sent) : "准备传输") :
      copying ? (!current ? "等待进度更新" : x.round ? "第 " + x.round + " 次重试" : "") :
      ({preparing:"准备中",verifying:"正在校验",finished:"已校验",failed:"失败",waiting:"等待中"})[x.phase] || "正在等待进度";
    const queued = d.transfers.filter(y => y.id !== x.id && y.channel && y.channel === x.channel && y.waiting === "transfer").length;
    // The channel is known for a tunnel wait, but parallel jobs on the same
    // machine do not identify a holder of a different staging/priority lock.
    const wait = x.waiting === "staging" ? "正在等待输入文件就绪" :
      x.waiting === "foreground" ? "文件传输暂停，优先传输任务数据" : x.waiting === "transfer" ?
      "正在等待传输通道" + (x.channel ? " · " + (d.labels[x.channel] || x.channel) : "") : "";
    const rate = copying && current && !wait ? x.speed ?? x.average : null;
    const speed = rate != null ? size(rate) + "/s" : copying && current ? "测速中…" : "—";
    const finish = fraction != null && rate > 0 && x.total > x.moved ? x.last + (x.total-x.moved)/rate : null;
    const transferEta = at => {
      const left = finish - at;
      if (!finish || left <= 0) return phase || (x.moved >= x.total ? "等待校验" : "无法估算完成时间");
      return ["预计完成时间 ", time(finish,at), " · 剩余 " + durationText(left)];
    };
    const reading = [
      wait ? h("p",{class:"hint"},wait) : fraction != null ? [h("div", {class:"volume"}, "传输进度", h("span",null,size(x.moved) + " / " + size(x.total)),
        h("b",null,pct(fraction))), meter(fraction)] : null,
      !wait && fraction != null ? h("small",{class:"transfer-eta"},clock(h("span"),d.now,transferEta), queued ? " · " + queued + " 个等待中" : "") : null,
    ];
    if (mini) return h("a",{class:"transfer mini",href:"#transfers"},
      h("div",{class:"route"},h("strong",null,jobTask(x) || jobType(x)),h("small",null,d.labels[x.source] || x.source," → ",d.labels[x.destination] || x.destination)),
      wait || (fraction==null ? phase : [
        h("div",{class:"line"},meter(fraction),pct(fraction)),clock(h("small"),d.now,transferEta)]));

    const endpoint = (name,role,count,bytes,extra) => h("div",null,
      h("small",null,role," · ",name),h("strong",null,count),bytes ? h("span",null,bytes) : null,
      extra ? h("small",null,extra) : null);
    const remaining = x.check_total - x.checked;
    const ends = h("div",{class:"x-ends"},
      endpoint(source,"源端", x.scanned == null ? "等待扫描" : "已扫描 " + fmt(x.scanned) + " 项",
        x.sent != null ? "已传出 " + size(x.sent) : null, x.reused > 0 ? "复用核对记录 " + fmt(x.reused) + " 项" : null),
      endpoint(destination,"目标端",checked, x.confirmed != null ? "已接收并校验 " + size(x.confirmed) : null,
        remaining > 0 ? (recheck ? "待复核 " : "当前待核对 ") + fmt(remaining) + " 项" : null));
    const details = [["当前速度",speed],["作业开始时间",x.started ? time(x.started,d.now) : "—"],
      ["上次更新",x.last ? x.clocked ? time(x.last,d.now) : "源端时间未验证" : "—"]];
    return h("details",{class:"transfer panel","data-job":x.id,"data-generation":x.record},
      transferSummary(x,d,{wait,fraction,finish,phase}),
      h("div",{class:"x-detail"},h("strong",null,jobLabel(x)),reading,ends,facts(details),
        h("div",{class:"tools"},x.key ? h("a",{class:"jump",href:taskLink(x.key),title:x.key},"查看任务") : null,
          jump(jobLink(x,1),"作业 #"+x.id+" 日志"))));
  }

  const historyResult = x => x.state==="done" ? "已完成" : said(x.state) + (x.rc ? "（退出码 "+x.rc+"）" : "");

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
    const live=h("div"), backups=h("details",{class:"x-backups"});
    const root=h("div",{class:"transfers narrow"},live,backups,
      h("div",{class:"tools"},jump("#jobs?scope=transfers","传输历史")));
    return {root,need:()=>["transfers"],paint(d){
      document.title="传输";
      const heading=h("div",{class:"x-grid x-head","aria-hidden":"true"},transferColumns.map(name=>h("span",null,name)));
      // The API keeps jobs in creation order, even when the channel changes hands.
      const rows=d.transfers.map(x=>transfer(x,d,false));
      live.replaceChildren(...(rows.length ? [heading,...rows] : [empty("暂无正在进行的传输")]));
      backups.hidden=!d.backups?.length;
      backups.replaceChildren(h("summary",null,"备份计划"),...backupStatus(d));
    }};
  }


  const heading = (title, subtitle, action) => h("div",{class:"page-heading"},
    h("div",null,h("h1",null,title),subtitle ? h("p",{class:"muted"},subtitle) : null),action);
  const machineLink = name => name ? name===legend.hub ? label(name) : jump(link("machine",{name}),label(name)) : null;
  const jobLink = (j,log) => link("job",{job:j.id,record:j.record,log});
  const jobTypes = {relay_stage:"输入文件分发",relay_fetch:"结果回传",env_build:"环境构建",
    backup:"备份"};
  function jobLabel(j) {
    if (!j.label) return j.stage_title || j.name;
    const text = j.stage_title && j.key ? j.label.replace(j.key, () => j.stage_title) : j.label;
    return text.replace(/^fetch of (.+) from (.+)$/, "从 $2 回传 $1")
      .replace(/^fetch of (.+)$/, "回传 $1")
      .replace(/^staging for (.+) to (.+)$/, "向 $2 分发 $1 的输入文件")
      .replace(/^restage of missing inputs for (.+) to (.+)$/, "向 $2 补发 $1 缺少的输入文件")
      .replace(/^backup of (.+) to (.+)$/, "将 $1 备份到 $2")
      .replace(/^build of the envs not ready on (.+)$/, "在 $1 构建尚未就绪的环境")
      .replace(/^build of (.+) on (.+)$/, "在 $2 构建 $1");
  }
  const jobType = j => jobTypes[j.step] || j.step?.replaceAll("_"," ") || j.name;
  const problemWords = ["failed","bad","missing","stopped"];
  const sumWords = (counts, words) => words.reduce((sum,w) => sum + (counts[w] || 0),0);
  // Keep protocol values intact for URLs, filtering and sorting.
  const glossary = {
    overdue:"已超时", running:"运行中", sending:"发送中", ready:"就绪", back:"结果回传中",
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
  const sourceLabel = x => x.origin === "advanced" ? "自动调度" :
    x.origin === "submitted" ? x.actor : null;
  const taskRef = k => h("a",{class:"ref",href:taskLink(k)},keyText(k));
  const checkQueue = d => !d.queue_ok ? notice("调度中心队列不可用，阶段状态和统计可能不完整。") : null;
  const tinyTime = t => t ? full(t) + ":" + pad(new Date(t * 1000).getSeconds()) : "—";

  function Jobs(params) {
    const scope=params.get("scope")==="transfers" ? "transfers" : "";
    const title=scope ? "传输历史" : "调度中心作业";
    const values=Object.fromEntries(["q","type","state","machine"].map(k=>[k,params.get(k)||""]));
    let doc,limit=history.state?.limit || 10;
    const search=h("input",{type:"search",placeholder:"搜索作业编号、名称或任务…","aria-label":"筛选作业",
      autocomplete:"off",value:values.q,oninput:()=>change("q",search.value)});
    const selects=h("div",{class:"selects"});
    const reset=btn("jump","清除筛选",()=>{
      values.type=values.machine=values.state=search.value="";
      change("q","");
    });
    const rows=h("div");
    const more=btn("more","加载更多",()=>{limit+=20; remember({limit}); draw();});
    const root=h("div",{class:"stack narrow collection"},backLink(scope ? "#transfers" : "#"),heading(title),
      h("div",{class:"toolbar"},h("label",{class:"search"},icon("search"),search),moreFilters(selects),reset),rows,more);
    function change(key,value) {
      values[key]=value;
      limit=10;
      history.replaceState({...history.state,limit},"",link("jobs",{scope,...values}));
      draw();
    }
    function draw() {
      const list=scope ? doc.jobs.filter(j=>j.step!=="env_build" && j.state!=="running")
        .sort((a,b)=>(b.ended||b.started)-(a.ended||a.started)||b.id-a.id) : doc.jobs;
      const terms=values.q.toLowerCase().trim().split(/\s+/);
      const selected=list.filter(j=>(!values.state || j.state===values.state) && (!values.type || j.step===values.type) &&
        (!values.machine || j.to===values.machine) &&
        includesAll(terms,"#"+j.id,j.name,j.label,j.key,j.stage_title,j.envs,j.step,jobType(j),j.state,said(j.state),label(j.to)));
      const focused=selects.contains(document.activeElement) && document.activeElement.getAttribute("aria-label");
      selects.replaceChildren(...[["type","全部类型",j=>j.step,k=>jobType({step:k})],
        ["state","全部状态",j=>j.state,said],["machine","全部机器",j=>j.to,label]].map(([k,text,field,display])=>{
        const opts=optionsFor(list,field,display);
        if (values[k] && !opts.some(([id])=>values[k]===id)) opts.push([values[k],values[k]]);
        return choice(text,[["",text],...opts],values[k],v=>change(k,v));
      }));
      if(focused) Array.from(selects.children).find(y=>y.getAttribute("aria-label")===focused)?.focus({preventScroll:true});
      reset.hidden=!Object.values(values).some(Boolean);
      const historyOnly=scope || !reset.hidden;
      const current=historyOnly ? [] : selected.filter(j=>j.current);
      const past=historyOnly ? selected : selected.filter(j=>!j.current);
      const cards=js=>js.map(j=>jobCard(j,doc));
      const open=historyOnly || history.state?.past;
      rows.replaceChildren(...(historyOnly ? [] : current.length ? cards(current) : [empty("暂无进行中或异常的作业")]),
        ...(!historyOnly && past.length ? [btn("jump",open?"收起历史":"查看历史 ("+past.length+")",()=>{remember({past:!open});draw();})] : []),
        ...(open ? past.length ? cards(past.slice(0,limit)) : [empty("暂无符合条件的记录")] : []));
      more.hidden=!open || past.length<=limit;
    }
    return {root,need:()=>["jobs"],focus:()=>search.focus(),paint(d){doc=d;document.title=title;draw();}};
  }
  const optionsFor = (items,field,display = v => v) =>
    [...new Set(items.map(field).filter(Boolean))].sort(compare).map(v => [v,display(v)]);
  const includesAll = (terms, ...values) => {
    const text = values.join(" ").toLowerCase();
    return terms.every(t => text.includes(t));
  };
  function nodeLink(n, current=false) {
    const title = n.title || stepName(n.step) || n.key;
    const props = {class:"node" + (current ? " selected" : ""),"data-state":n.word,
      href:n.known ? taskLink(n.key) : null,title:n.key,"aria-current":current ? "step" : null};
    return h(n.known ? "a" : "span",props,
      h("strong",null,title),state(n.word),
      h("small",null,[n.device?.toUpperCase(),label(n.where || n.last_site),n.frac != null ? pct(n.frac) : ""].filter(Boolean).join(" · ")),
      !n.title ? h("small",{class:"node-key"},keyText(n.key)) : null);
  }
  function contextPanel(d,key) {
    const nodes = d.pipeline.nodes;
    const steps = nodes.filter(n => n.own);
    const at = steps.findIndex(n => n.key === key);
    if (at < 0) return null;
    const adjacent = (title,items) => items.length ?
      h("div",null,h("h3",null,title),h("div",{class:"lane"},items.map(n => nodeLink(n)))) : null;
    const origin = sourceLabel(steps[at]);
    return section("流水线", [
      h("p",{class:"muted"}, `第 ${at+1} 步，共 ${steps.length} 步`, origin ? " · " + origin : ""),
      adjacent("上游",nodes.filter(n => !n.own && steps[0].deps.includes(n.key))),
      h("div",{class:"lane"},steps.map(n => nodeLink(n,n.key===key))),
      adjacent("下游",nodes.filter(n => !n.own && n.deps.includes(steps.at(-1).key)))
    ]);
  }

  const resourceNames = {cpus:"CPU 数量",mem:"内存",gpu_mem:"显存（GB）"};
  function executionPanels(d,key) {
    const e=d.execution;
    if (!e) return facts([["任务标识",keyText(key)]]);
    const info=[["入队时间",tinyTime(e.added)],["设备",e.device?.toUpperCase()],["工作进程",e.worker],
      ["运行环境",e.environments?.join(", ") || "未指定"],["只读挂载",e.mounts?.ro?.length],["读写挂载",e.mounts?.rw?.length],
      ["资源",Object.entries(e.resources || {}).map(([k,v])=>(resourceNames[k] || k)+" "+v).join(" · ") || "默认"]];
    return [facts([["任务标识",keyText(key)],...info,["优先级",d.task?.nice]]),
      h("div",{class:"paths"},["ro","rw"].flatMap(mode=>(e.mounts?.[mode] || []).map(m=>
        h("code",null,mode+"  "+m.source+" → "+m.target))),
        h("small",null,"只回传读写挂载中的改动。工作区内其他文件为临时文件。"),
        e.done?.length ? h("small",null,"完成标记 · "+[e.done].flat().join(", ")) : null)];
  }

  function jobCard(j,d) {
    const duration = j.ended && j.started ? j.ended-j.started : null;
    return h("a",{href:jobLink(j),class:"catalog-row job-row"},
      h("div",null,h("strong",null,"#"+j.id+" · "+jobType(j)),
        h("small",{title:j.key},keyText(jobTask(j) || j.envs?.join(", ") || jobLabel(j)))),
      h("span",null,label(j.to) || "调度中心"),h("span",{"data-state":j.state,class:"state"},j.state==="running" ? "运行中" : historyResult(j)),
      h("div",null,time(j.started,d.now),h("small",null,j.state==="running" ? ["已运行 ",elapsed(j.started,d.now)] :
        duration != null ? durationText(duration) : "")));
  }
  function workerTable(rows) {
    return rows?.length ? resourceTable(["作业","工作进程","状态","开始时间","结束时间","退出码"],[...rows].reverse().map(j=>
      ["#"+j.id,j.name,state(j.state),tinyTime(j.started),tinyTime(j.ended),j.rc])) :
      empty(rows ? "暂无工作进程作业记录" : "无法获取工作进程作业信息");
  }
  const slurmStates = {
    PENDING:"排队中", RUNNING:"运行中", COMPLETING:"收尾中", COMPLETED:"已完成", CONFIGURING:"配置中",
    SUSPENDED:"已挂起", CANCELLED:"已取消", FAILED:"失败", TIMEOUT:"超时", PREEMPTED:"已被抢占",
    IDLE:"空闲", MIXED:"部分分配", ALLOCATED:"已分配", DOWN:"离线", DRAIN:"停止分配", DRAINING:"正在排空",
    DRAINED:"已排空", RESERVED:"已预留", MAINT:"维护中", NOT_RESPONDING:"无响应", UNKNOWN:"未知",
  };
  const slurmState = value => value?.split("+").map(k => slurmStates[k] || k).join(" · ");
  const slurmReasons = {"(Priority)":"优先级", "(Resources)":"等待资源", "(Dependency)":"等待依赖",
    "(JobHeldUser)":"用户挂起", "(JobHeldAdmin)":"管理员挂起", "(ReqNodeNotAvail)":"所需节点不可用"};
  const slurmTable = rows => rows?.length ? resourceTable(["作业","名称","状态","已用时间","服务质量","节点或等待原因"],
    rows.map(([id,name,status,elapsed,qos,reason]) => [id,name,slurmState(status),elapsed,qos,slurmReasons[reason] || reason])) :
    empty(rows ? "当前账户没有作业" : "无法获取作业信息");
  function Job(params) {
    const root=h("div",{class:"stack narrow"}),job=params.get("job"),record=params.get("record");
    const back=backLink("#jobs");
    if (params.get("log")==="1" && history.state?.entity!==record) remember({entity:record,panel:"查看日志"});
    return {root,need:()=>["job",{job,record}],paint(d){
      const j=d.job;
      document.title="作业 #"+j.id;
      if (String(j.id)!==job || j.record!==record) throw new Refused("not_found","作业已更换");
      const was=root.querySelector("pre");
      let position;
      if (was && was.scrollTop+was.clientHeight<was.scrollHeight-1) {
        const lines=was.textContent.split("\n");
        let i=0;
        while(i+1<lines.length && lineTop(was,lines,i+1)<=was.scrollTop) i++;
        position={anchor:scrollAnchor(lines,i),offset:was.scrollTop-lineTop(was,lines,i)};
      }
      const rows=[["机器",machineLink(j.to)],["开始时间",tinyTime(j.started)]];
      if(j.ended) rows.push(["结束时间",tinyTime(j.ended)]);
      if(j.key) rows.push(["任务",h("a",{class:"ref",href:taskLink(j.key),title:j.key},keyText(taskName(j)))]);
      if(j.step==="env_build") rows.push(["构建请求",j.envs.join(", ")||"所有待构建的环境"]);
      root.replaceChildren(back,heading("作业 #"+j.id+" · "+jobType(j),jobLabel(j),historyResult(j)),
        facts(rows),disclosure(record,{"查看日志":()=>jobLog(j.id,d.log,j.state==="running" && d.log!==null,record)}));
      const log=root.querySelector("pre");
      if (log && position) {
        const lines=log.textContent.split("\n"), index=locateAnchor(lines,position.anchor);
        log.scrollTop=index<0 ? 0 : lineTop(log,lines,index)+position.offset;
        if(index<0)log.closest(".job-log").prepend(h("small",{class:"muted"},"较早的日志已超出预览范围。"));
      } else if(log) log.scrollTop=log.scrollHeight;
    },refused(e){
      if (e.kind!=="not_found") return false;
      root.replaceChildren(back,empty(e.message));
      return true;
    }};
  }

  function environments(m) {
    return m.environments?.length ? h("div",{class:"env-list"},m.environments.map(e =>
      h("a",{href:link("jobs",{type:"env_build",machine:m.name}),class:"env",title:"查看保留的构建作业"},
        h("strong",null,e.name,e.variant ? h("small",null," · "+e.variant) : null),h("span",{class:"state","data-state":e.state==="ok" ? "done" :
          ["no space","check failed","not built","spec changed","invalid spec or lock"].includes(e.state) ? "failed" : "unknown"},
          said(e.state) || "暂无数据")))) :
      empty("暂无环境信息");
  }
  function workerPanel(m) {
    return section("工作进程",[
      m.workers?.length ? resourceTable(["工作进程","设备","GPU","CPU 数量","槽位"],m.workers.map(w=>
        [w.id,w.kind?.toUpperCase(),w.gpu,w.cpus,w.slots])) : empty("尚未配置工作进程"),
      m.bundle ? h("small",null,"已安装的软件包 · "+m.bundle) : null,
      m.scheduler==="resident" ? [h("h3",null,"工作进程作业"),workerTable(m.worker_jobs)] : null]);
  }
  function Machines() {
    const root=h("div",{class:"stack"});
    return {root,need:()=>["summary"],paint(d){
      document.title="机器";
      root.replaceChildren(machines(d,true));
    }};
  }

  function Activity(params) {
    const root=h("div",{class:"stack"});
    const query=Object.fromEntries([...params].filter(([k,v])=>["source","site","key","cursor"].includes(k) && v));
    const set = k => v => { location.hash=link("activity",{...query,cursor:null,[k]:v}); };
    return {root,need:()=>["activity",query],paint(d){
      document.title="事件";
      const issues=(d.problems||[]).map(p=>h("div",{class:"issue"},h("strong",null,p.id),h("small",null,
        [p.active ? "未解决" : "已记录",said(p.level),p.since ? "开始于 "+full(p.since) : ""].filter(Boolean).join(" · ")),h("p",null,alertText(p.text))));
      const ops=(d.intents||[]).map(i=>h("div",{class:"issue"},h("strong",null,said(i.kind)+" #"+i.id+" "),taskRef(i.key),
        h("p",null,i.note),h("small",null,tinyTime(i.t)," · ",i.by,i.deadline ? " · 截止时间 "+full(i.deadline) : "")));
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
      const scope=[query.key?.split("/").slice(-2).join("/"), label(query.site),query.source && said(query.source)].filter(Boolean);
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
      const title=e.key?.split("/").slice(-2).join("/");
      const line=e.key ? text.replaceAll(e.key,title) : text;
      const id=e.id;
      const message=line.length>100 ? h("details",{open:id!=null && history.state?.event===id,
        ontoggle:ev=>{if(ev.target.isConnected && (ev.target.open || history.state?.event===id))
          remember({event:ev.target.open ? id : null});}},
        h("summary",null,line.slice(0,72)+"…"),h("p",null,text)) : h("p",null,line);
      return h("li",null,
        h("div",null,h("strong",null,[said(e.source),said(e.kind),label(e.site)].filter(Boolean).join(" · ")),
          e.at ? h("small",null,time(e.at,now)) : null),
        h("div",null,e.key ? h("a",{href:taskLink(e.key),title:e.key},title) : null,message));
    }));
  }

  // ---------------- views, refreshing, errors ----------------
  const VIEWS = {overview: Overview, machine: Machine, tasks: Tasks, task: Task, transfers: Transfers,
    activity:Activity, jobs:Jobs, job:Job, machines:Machines};

  function where() {
    const raw = location.hash.replace(/^#\/?/, ""), i = raw.indexOf("?");
    const path = i < 0 ? raw : raw.slice(0, i), params = new URLSearchParams(i < 0 ? "" : raw.slice(i + 1));
    if (path === "machine" && params.get("name")) return ["machine", params];
    if (["activity","jobs","machines"].includes(path)) return [path,params];
    if (path === "job" && params.get("job") && params.get("record")) return [path,params];
    if (path === "tasks") return ["tasks", params];
    if (path === "transfers") return ["transfers", params];
    if (path === "task" && params.get("key")) return ["task", params];
    return ["overview", params];
  }

  const docId = ([name, params]) => name + (params ? "?" + new URLSearchParams(params) : "");

  function paint(view, d) {
    const arrays = {
      overview: ["machines", "steps", "attention","running","soon"], machine: ["machines"],
      tasks: ["tasks"], transfers: ["transfers"], machines:["machines"],
      jobs:["jobs"], activity:["events"],
    };
    if (!Number.isFinite(d.now) || !(arrays[view.name] || []).every(k => Array.isArray(d[k]))
        || (view.name === "task" && !(d.task?.key || (d.task === null && d.why && typeof d.why === "object")))) {
      throw new Refused("document", "无法显示调度中心的响应");
    }
    // Only advance the reading and global legend after a successful draw.
    const now = d.now + d.age, before = {...legend}, title = document.title;
    try {
      const focus=document.activeElement;
      const ref=view.root.contains?.(focus) && focusTarget(focus);
      const opened=view.root.querySelectorAll("details.transfer[open]");
      const generations=new Set(Array.from(opened,x=>x.dataset.generation));
      learn(d);
      view.paint({...d, now});
      for (const row of view.root.querySelectorAll("details.transfer")) {
        if (generations.has(row.dataset.generation) || view.returning && history.state?.transfers?.includes(row.dataset.generation)) row.open=true;
      }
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
    return el.getAttribute("href") || el.getAttribute("aria-label") ||
      el.closest(".transfer")?.dataset.generation || el.textContent;
  }

  function restoreFocus(root,target) {
    Array.from(root.querySelectorAll("a,button,select,summary,pre")).find(el=>focusTarget(el)===target)?.focus({preventScroll:true});
  }

  function go() {
    if (S.signedOut) return;
    for (const {controller,view} of S.requests) if (view === S.view) controller.abort();
    clearCopyFeedback();
    const [name, params] = where();
    S.view = VIEWS[name](params);
    S.view.name = name;
    S.view.returning=Boolean(history.state?.focus || S.scroll[location.hash]);
    S.error = null;
    S.noRetry = false;
    for (const a of document.querySelectorAll(".tabs a")) {
      const on = a.dataset.view === ({machine:"machines",task:"tasks",job:"overview",jobs:"overview",activity:"overview"}[name] || name);
      on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
    }
    const view = $("view");
    view.replaceChildren(S.view.root);

    const id = docId(S.view.need());
    let had = S.docs[id];
    document.title = {overview:"概览",tasks:"任务",task:"任务详情",jobs:"作业",job:"作业详情",
      machines:"机器",machine:"机器详情",transfers:"传输",activity:"事件"}[name];
    view.setAttribute("aria-label", document.title);
    $("reading").textContent = "";
    if (had) {
      try {
        paint(S.view, {...had,stale:true,age:had.age + (performance.now() - had.received) / 1000});
        $("reading").textContent = "正在核对上次读数…";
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
      const stamp = new Date(d.now * 1000);
      $("reading").textContent = (d.stale ? "刷新延迟 · 上次数据 " : "数据时间 ") +
        [stamp.getHours(), stamp.getMinutes(), stamp.getSeconds()].map(pad).join(":") + " · " + durationText(d.age) + "前";
      S.error = null;
    } catch (e) {
      if (seq !== S.seq) return;
      $("reading").textContent = "";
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
    const live = ["overview", "transfers"].includes(view.name) && S.docs.transfers?.transfers?.length;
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
    if (!e) {
      b.hidden = true;
      return;
    }
    const had = S.view && S.docs[docId(S.view.need())];
    if (e.kind === "signed_out") {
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
    b.hidden = false;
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
    remember({focus:a.getAttribute("href"),
      transfers:Array.from(document.querySelectorAll("details.transfer[open]"),row=>row.dataset.generation)});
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
