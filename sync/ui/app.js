"use strict";
(() => {
  const API = "api/v10/", SPEAKS = 10, LIVE = 1500, EVERY = 5000, REQUEST_MAX = 20000, PAGE = 200, NO_RETRY = new Set(["signed_out", "version", "not_found", "bad_request"]);
  const $ = id => document.getElementById(id);
  const legend = {words: {}, order: [], labels: {}, mains: [], mainOf: {}, blocked: []};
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
  const pct = f => Math.floor(f * 100 + 1e-8) + "%";
  const percent = x => Number.isFinite(x) ? Math.round(x) + "%" : "—";
  const blank = why => why && why !== "—" ? h("span",{title:why},"—") : "—";
  const label = m => m == null ? "" : legend.labels[m] || m;
  const known = w => legend.order.includes(w) || Object.hasOwn(legend.mainOf,w);
  const said = w => known(w) ? taskText1({word:w}) : glossary[w] || legend.words[w] || w;
  const badge = (word, text, why) => h("span", {class:"state", "data-state":word, title:why || null}, text);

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
    Object.assign(legend, {words:{}, order:[], labels:{}, hub:null, mains:[], mainOf:{}, blocked:[]});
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
    if (d.states) Object.assign(legend, {mains:d.states.mains.map(m => m[0]), blocked:d.states.blocked,
      mainOf:Object.fromEntries(d.states.mains.flatMap(([m,,words]) => words.map(w => [w,m])))});
    if (d.labels) legend.labels = d.labels;
    legend.hub = d.hub;
  }

  // Keep the console self-contained under the Hub's content security policy.
  const paths = {
    search: "M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 0 1 15 0ZM16 16l5 5",
    alert: "M12 3 2 21h20ZM12 9v5m0 3v.2",
    close: "M6 6l12 12M18 6 6 18",
    undo: "M4 10h10a6 6 0 0 1 0 12h-3M9 5l-5 5 5 5",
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
  function actionButton(name, label, onclick, {text, title=label, focus}={}) {
    return h("button",{type:"button",class:text ? "text-action" : "icon-btn",
      "aria-label":label,"data-focus":focus,title,onclick},icon(name),text);
  }
  const fmt = n => n.toLocaleString("zh-CN");
  const count = n => h("span", {class:"muted"}, "(" + fmt(n) + ")");
  const jump = (href, text) => h("a", {class:"jump", href}, text);
  // The backend derives each task's main state, control and transfer (states in every document); only their text lives here.
  const mainText = {waiting:"等待中", transferring:"传输中", running:"运行中", stopped:"已停止", failed:"已失败", done:"已完成",
    cancelled:"已取消", blocked:"受阻", unobserved:"待确认"};
  const controlText = {stopping:"停止中", cancelling:"取消中", moving:"移动中"};
  const wordText = {pending:"待分配", dependencies:"等待依赖", sending:"已分配待接收", ready:"已就绪待领取", back:"等待回收",
    overdue:"超出预计", missing:"缺少输入", bad:"配置无法读取"};
  const transferText = {send:"输入传输中", fetch:"结果回传中"}, backText = {partial:"保存部分进度", results:"结果回传"};
  const mainOf = t => t.main !== undefined ? t.main : legend.mainOf[t.word] ?? null;
  const groupOf = t => legend.blocked.includes(t.word) ? "blocked" : mainOf(t) || "unobserved";
  const groups = () => legend.mains.flatMap(m => m === "failed" ? ["blocked",m] : m === "waiting" ? [m,"unobserved"] : [m]);
  const isRunning = t => mainOf(t) === "running";
  const unassigned = ["pending", "dependencies"];
  const taskMachine = t => unassigned.includes(t.word) ? t.target || null : t.where || t.last_site || null;
  const mainRank = t => (i => i < 0 ? groups().length : i)(groups().indexOf(groupOf(t)));
  const taskWhy = t => t.transfer ? transferText[t.transfer] : t.word === "back" ? backText[t.cause] || wordText.back : wordText[t.word];
  function taskText1(t) {
    if (t.main === undefined && !known(t.word)) return said(t.word);
    const g = groupOf(t), c = controlText[t.control];
    return g === "unobserved" && c ? c : [mainText[g], c || taskWhy(t)].filter(Boolean).join(" · ");
  }
  const taskState = t => badge(groupOf(t) === "unobserved" && t.control ? "stopping" : groupOf(t), taskText1(t));
  function notice(text, action) {
    const id = action?.getAttribute("data-focus");
    if (id) action.setAttribute("aria-describedby",id);
    return h("div", {class:"notice"}, icon("alert"), h("div", {id}, text), action);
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
  function identity(t, {current = false, linked = true, stage = null} = {}) {
    const named = taskName(t), name = named !== "—" ? named : stepName(shortGroup(t.step)) || "—";
    const group = t.phase || t.group?.includes("/") ? null : t.group;
    const sub = [stage, t.phase || (!t.title && !t.stage_title && stepName(shortGroup(t.step))), group]
      .filter(v => v && v !== name);
    return h(linked && t.key ? "a" : "span", {class:"identity" + (current ? " current" : ""), href:linked && t.key ? taskLink(t.key) : null,
      title:name, "aria-label":name}, h("strong", null, keyText(name)), sub.length ? h("small", null, sub.join(" · ")) : null);
  }

  const progressValue = t => t.word === "done" ? 1 : Number.isFinite(t.frac) ? t.frac : null;
  function taskProgress(t) {
    if (!t) return "—";
    const frac = progressValue(t);
    if (frac == null) return isRunning(t) ? blank(t.epochs > 0 ? "已完成 " + fmt(t.epochs) + " 项" : "未上报") : "—";
    return h("span",{class:"line",title:t.total ? fmt(t.epochs) + " / " + fmt(t.total) + " 项" : null},
      meter(frac),h("span",null,pct(frac)));
  }

  const taskEta = t => t.finished == null && isRunning(t) ? t.eta : null;
  function taskRemaining(t, now) {
    if (!t || t.finished != null || !isRunning(t)) return "—";
    if (!t.eta) return blank(t.frac === 1 ? "阶段完成" : t.frac != null ? "等待测速" : t.epochs > 0 ? "总量未知" : "暂无估算");
    const source = {history:"按同类任务历史耗时估算"}[t.eta_source] || "按当前阶段进度估算";
    const title = source + " · 预计 " + full(t.eta);
    return clock(h("time",{title}),now,at => t.eta <= at ? blank("超出预计") : span(t.eta - at));
  }
  // The stages of one task, first to last, read as one: it stands at its first unfinished stage, or at the last.
  const settled = t => ["done","failed","stopped","cancelled"].includes(mainOf(t));
  function chains(tasks) {
    const found = new Map();
    for (const t of tasks) {
      const id = t.chain ?? t.key;
      if (found.has(id)) found.get(id).push(t);
      else found.set(id,[t]);
    }
    return [...found.values()].map(list => {
      list.sort((a,b) => compare(a.stage,b.stage));
      return {...(list.find(t => t.word !== "done") || list.at(-1)),list};
    });
  }
  const stageText = (i, n) => n > 1 ? `第 ${i}/${n} 阶段` : null;
  function secondsAt(t, field, at) {
    const since = t[field+"_since"];
    return t[field] + (since != null ? Math.max(0,at-since) : 0);
  }
  function usedAt(list, at) {
    const known = list.filter(t=>t.ran != null);
    return known.length ? known.reduce((sum,t)=>sum+secondsAt(t,"ran",at),0) : null;
  }
  const durationSum = seconds => seconds === 0 ? "0 分钟" : span(seconds);
  const usedTime = (list, now) => usedAt(list,now) == null ? "—" : clock(h("span",{title:"累计运行时间，不含等待和传输"}),now,at => durationSum(usedAt(list,at)));
  // Seconds of running still ahead; partial when a stage has no estimate or is past it.
  function aheadAt(list, stages, at) {
    const open = list.filter(t => t.word !== "done");
    if (!open.length || open.some(t => settled(t) || legend.blocked.includes(t.word))) return null;
    const parts = open.map(t => isRunning(t) ? t.eta > at ? t.eta - at : null : t.left ?? null), known = parts.filter(x => x != null);
    return known.length ? {seconds:known.reduce((a,b) => a + b,0), partial:known.length < Math.max(open.length,(stages || 1) - list.length + open.length)} : null;
  }
  function chainRemaining(list, stages, now) {
    const open = list.filter(t => t.word !== "done");
    if (open.length === 1 && isRunning(open[0]) && !((stages || 1) > list.length)) return taskRemaining(open[0],now);
    if (!aheadAt(list,stages,now)) return open.length && isRunning(open[0]) ? taskRemaining(open[0],now) : "—";
    return clock(h("time",{title:"各阶段预计运行时间之和，不含等待和传输"}),now,at => {
      const x = aheadAt(list,stages,at);
      return x ? (x.partial ? "≥ " : "") + span(x.seconds) : blank("超出预计");
    });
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

  // Keep task names and diagnostic text out of browser storage. Ignore elapsed
  // counters when identifying an ongoing warning, but retain its start time.
  function noticeKey(identity) {
    const value = JSON.stringify(identity);
    let id = 5381;
    for (let i=0; i<value.length; i++) id = Math.imul(id,33) ^ value.charCodeAt(i);
    return (id >>> 0).toString(36);
  }

  function attention(d, n) {
    const issue = (identity,body) => ({id:noticeKey(identity),body});
    const blocked = [...problemWords,"unobserved"].filter(w => n[w]);
    const machineIssues = d.machines.filter(m => m.needs_check);
    const issues = d.attention.map(a => {
      const key = /^(?:idle|overdue):(.+)$/.exec(a.id)?.[1];
      const text = taskText(alertText(a.text),key && (d.running.find(t => t.key === key) || {key}));
      const message = (a.text || "").replace(/no activity observed for \d+ min/,"idle")
        .replace(/ for [\d.]+ (min|h|days) \(last recorded /," (last recorded ");
      return issue([a.id,a.since,a.more,message],[key ? h("a", {href:taskLink(key)}, text) : text,
        a.since ? h("span", {class:"muted"}, " · 开始于 ", time(a.since, d.now)) : null]);
    });
    if (d.schedule?.blocked) issues.unshift(issue(["schedule",d.schedule.blocked],"调度状态 · " + d.schedule.blocked));
    else if (!d.schedule && d.checked && d.now - d.checked > 900)
      issues.unshift(issue(["late",d.checked],"距上次调度已过去 " + span(d.now - d.checked) + "，数据可能已过期。"));
    if (!d.queue_ok) issues.unshift(issue("queue","调度中心队列不可用，任务统计可能不完整。"));
    if (blocked.length) {
      const facts = blocked.map(w => `${taskText1({word:w})} ${n[w]} 个`);
      issues.push(issue(["tasks",facts],facts.join(" · ")));
    }
    if (!issues.length && machineIssues.length) issues.push(issue(["machines",machineIssues.map(m=>m.name)],
      "请检查机器 · " + machineIssues.map(m => m.label).join(", ")));
    return issues;
  }

  // A dismissal is a local display preference. When storage is unavailable the
  // in-memory set still survives refreshes and navigation within the console.
  const preferences = new Map();
  function localSelection(name) {
    const key = "taskq.ui:"+location.pathname+":"+name;
    if (preferences.has(key)) return preferences.get(key);
    let selected = new Set();
    try {
      const saved = JSON.parse(localStorage.getItem(key));
      if (Array.isArray(saved)) selected = new Set(saved);
    } catch {}
    function save() {
      try {
        if (selected.size) localStorage.setItem(key,JSON.stringify([...selected]));
        else localStorage.removeItem(key);
      } catch {}
    }
    const selection = {selected,save};
    preferences.set(key,selection);
    return selection;
  }

  function overviewNotices() {
    const root = h("div",{class:"notices"}), actions = h("div",{class:"notice-actions"});
    function paint(d) {
      const issues = attention(d,totals(d));
      const {selected,save} = localSelection("dismissed:"+(d.hub || ""));
      const active = new Set(issues.map(a=>a.id));
      if (!d.stale && [...selected].some(id=>!active.has(id))) {
        for (const id of selected) if (!active.has(id)) selected.delete(id);
        save();
      }
      function draw() {
        const visible = issues.filter(a=>!selected.has(a.id));
        const hidden = issues.length-visible.length;
        const rows = visible.map(({id,body},i)=>notice(body,actionButton("close","关闭提醒",()=>{
          selected.add(id);
          save();
          draw();
          const buttons = root.querySelectorAll(".notice button");
          (buttons[i] || buttons[i-1] || actions.firstElementChild)?.focus({preventScroll:true});
        },{title:"在此浏览器隐藏这条提醒",focus:"dismiss-"+id})));
        root.replaceChildren(...rows.slice(0,2),...(rows.length > 2 ?
          [h("details",{class:"alerts",open:root.querySelector(".alerts")?.open},
            h("summary",null,`另有 ${rows.length-2} 条提醒`),rows.slice(2))] : []));
        actions.replaceChildren();
        if (hidden) actions.append(actionButton("undo","恢复已隐藏的提醒",()=>{
          selected.clear();
          save();
          draw();
          root.querySelector(".notice button")?.focus({preventScroll:true});
        },{text:"恢复提醒 ("+hidden+")"}));
      }
      draw();
    }
    return {root,actions,paint};
  }

  function drains(m) {
    return (m.drains || []).map(x=>[x.target,x.scheduled ? "当前不在运行时段" :
      x.value==="soft" ? "完成当前任务后停止" : "停止接收新任务",x.until ? "至 "+full(x.until) : null].filter(Boolean).join(" · "));
  }

  function pauseBadge(m) {
    return {pausing: badge("lost","暂停中"), paused: badge("stopped","已暂停")}[m.pause]
      || badge("unknown","暂停状态无法确认");
  }

  function pauseNote(m) {
    return {pausing: "暂停中：不再开新任务，正在停掉作业并逐个收回任务", paused: "已暂停：任务已全部收回，调度中心不再联系它"}[m.pause]
      || "无法确认调度中心的开关（" + m.paused + "）：这里不开新任务，进度未知";
  }

  function machineStatus(m) {
    if (m.state === "paused") return pauseBadge(m);
    if (m.state === "refusing") return badge("stopped","停止接单",m.refusing && placementReason(m.refusing));
    const [word,text] = {stale:["lost","数据已过期"], drained:["stopped","停止接单"], partial:["stopped","部分停用"],
      unobserved:["unobserved","待确认"], ok:["ok","正常"]}[m.state] || ["unknown","状态未知"];
    return badge(word,text);
  }

  function capacity(c) {
    if (!c) return "—";
    if (c.queued != null) return `运行 ${c.running} · 排队 ${c.queued}`;
    const free = c.free != null ? "空闲 " + c.free : null;
    if (c.open !== c.slots) return [`开放 ${c.open} / ${c.slots}`,free].filter(Boolean).join(" · ");
    return free ? free + " / " + c.open : "—";
  }

  // A list as aligned columns: every row shares the column widths, spare room goes evenly between columns.
  function gridTable(kind, columns, headings, rows) {
    const table = h("div",{class:"grid-table " + kind},h("div",{class:"grid-row headings"},headings.map(x => h("span",null,x))),...rows);
    table.style.gridTemplateColumns = columns;
    return table;
  }
  function gridRow(title, cells, open) {
    const go = e => {
      if (e.target.closest?.("a")) return;
      if (e.type === "keydown" && e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      open();
    };
    return h("div",{class:"grid-row",role:"button",tabindex:0,"aria-label":title,onclick:go,onkeydown:go},
      cells.map(([name,body,kind]) => h("span",{class:"cell" + (kind ? " " + kind : "") + (body === "—" ? " none" : "")},h("small",null,name),body)));
  }
  const bar = (done, all, text) => all > 0 ? h("span",{class:"line",title:text},meter(Math.min(1,done / all)),h("span",null,pct(Math.min(1,done / all)))) : blank(text);

  function machineTable(d) {
    const rows = d.machines.map(m => {
      const status = machineStatus(m), gpu = m.gpu;
      const util = percent(gpu?.util);
      return gridRow(m.label,[["机器",machineLink(m.name,m.label),"lead"],["状态",status],
        ["运行中",m.running_count != null ? (m.running_partial ? "≥" : "") + fmt(m.running_count) : "—"],
        ["已就绪",m.ready_count != null ? fmt(m.ready_count) : "—"],
        ["容量",capacity(m.capacity)],
        ["GPU 利用率",util],
        ["显存",gpu?.used != null && gpu.total ? gib(gpu.used) + " / " + gib(gpu.total) + " GiB" : "—"]],() => openMachine(m.name,d));
    });
    return rows.length ? gridTable("machine-table","repeat(7,max-content)",
      ["机器","状态","运行中","已就绪","容量","GPU 利用率","显存"],rows) : empty("尚未配置机器");
  }
  function facts(rows) {
    return h("dl", {class:"facts"}, rows.map(([k,v]) => h("div", null, h("dt",null,k), h("dd",null,v ?? "—"))));
  }

  const section = (title, body, action) => h("section", {class:"panel detail"},
    h("div", {class:"section-title"}, h("h2", null, title), action), body);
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
      ...[m.paused && pauseNote(m), ...drains(m), m.stale && (m.read ? ["数据已过期，上次读取 ",time(m.read,d.now)] : "暂无报告"),
        m.count.unobserved && "部分任务状态待确认",m.count.stopping && "有任务正在停止",
        ...warnings.map(e=>e.name+" · "+said(e.state))].filter(Boolean).map(t=>notice(t)),
      ...m.held.map(t=>notice(["暂缓执行 · ",taskRef(t)," · ",taskText(alertText(t.why),t)])),
      ...(cluster ? (detailed ? [section("我的作业",m.worker_stats ? clusterJobs(m.worker_stats,d.now) : slurmTable(m.squeue)),
        m.worker_stats ? section("资源占用",clusterUse(m.worker_stats)) : null,
        m.worker_stats ? section("领取",workerClaims(m.worker_stats,d.now)) : null,
        section("任务",runningTasks(m,d.now))] : [empty("正在读取机器详情…")]) :
        detailed ? [section("GPU 占用",gpuUse(m)),section("CPU 与内存",hostUse(m)),
          m.worker_stats ? section("领取",workerClaims(m.worker_stats,d.now)) : null,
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
    return resourceTable(["作业","状态","节点","用时","剩余时限","预计开始"],ordered.map(j => {
      const running = j.state === "RUNNING";
      return [j.job,j.state === "PENDING" ? badge("queued","排队 · " + (slurmReasons[j.reason] || j.reason || "原因未知")) : slurmBadge(j.state),j.node || "—",
        running ? durationText(j.elapsed) : "—",j.left != null ? durationText(j.left) : "—",
        running ? "—" : j.start_eta ? relative(j.start_eta,now) : blank("无法预测")];
    }));
  }
  function runningTasks(m, now) {
    const cluster = m.scheduler === "slurm";
    const job = new Map((m.worker_stats || []).flatMap(j => (j.tasks || []).map(k => [k,cluster ? j.job : j.gpu != null ? "GPU " + j.gpu : j.job])));
    const rows = [...m.running].sort((a,b) => compare(a.eta,b.eta));
    return rows.length ? resourceTable(["任务",cluster ? "作业" : "GPU","进度","开始","预计剩余"],rows.map(t =>
      [identity(t),job.get(t.key) || "—",taskProgress(t),relative(t.since,now),taskRemaining(t,now)])) : empty("暂无运行中的任务");
  }
  function gpuUse(m) {
    const gpus = m.resources?.gpus;
    return gpus?.length ? resourceTable(["GPU","调度","型号","显存","GPU 利用率","温度"],gpus.map(g => ["GPU " + g.index,
      g.state === "paused" ? pauseBadge(m) : {stale:badge("unknown","未知"), ok:badge("ok","开放"), drained:badge("stopped","未开放")}[g.state] || "—",g.name,
      g.used != null ? [gib(g.used)," / ",gib(g.total)," GiB"] : "—",percent(g.util),
      g.temperature != null ? g.temperature + " °C" : "—"])) : empty(gpus ? "这台机器没有 GPU" : "暂无 GPU 信息");
  }
  function hostUse(m) {
    const r = m.resources;
    if (!r) return empty("暂无 CPU 与内存信息");
    return resourceTable(["CPU 利用率","CPU 核数","1 分钟负载","内存","磁盘可用"],[[percent(r.cpu),r.cpus ?? "—",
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
      percent(j.gpu_util)])) : empty("没有运行中的作业");
  }

  const empty = text => h("p", {class:"empty muted"}, text);
  const misfit = {limits:"资源超过单份上限", unproven:"资源无法确认", env:"缺少环境", env_version:"环境版本未就绪", time:"剩余时限不足"};
  function workerClaims(jobs, now) {
    const shown = jobs.filter(j => j.state === "RUNNING");
    return shown.length ? resourceTable(["作业","空闲","最常见的拒领"],shown.map(j => [j.job,
      j.idle_state === "cleaning" ? "清理中 · " + (j.cleaning || []).join(" ") : j.idle_state === "idle" ? relative(j.idle_since,now) :
        j.idle_state === "busy" ? "—" : blank("未知"),
      j.claiming === false ? h("span", {title:j.claiming_why}, "暂不领取") : j.refused == null ? "未知" : j.refused.code ? (misfit[j.refused.code] || j.refused.code) + " · " + j.refused.n + " 个任务" : "无"]))
      : empty("没有运行中的作业");
  }

  const decimal = x => x.toLocaleString("zh-CN",{maximumFractionDigits:2});
  function linePlot(title, period, times, series, format, {percentScale=false, minimum=1, cumulative=false, gain=null}={}) {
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
    const delta = gain == null ? null : h("strong",{class:"gain"},"+"+format(gain));
    if (delta) delta.style.top = y(series[0].values[last])+"%";
    const area = h("div",{class:"chart-area"},grid,svg,labels,delta,cursor);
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

  function usageCharts(period, times, {machines, utilization}) {
    // Older hubs report per-machine percentages only. Missing samples have no weight.
    function average(values) {
      const seen = values.filter(Number.isFinite);
      return seen.length ? seen.reduce((a,b)=>a+b,0)/seen.length : null;
    }
    function plot(key) {
      const title = key.toUpperCase();
      const values = utilization?.[key]?.values ?? times.map((_,i)=>average(machines.map(m=>m[key].values[i])));
      const mean = utilization?.[key]?.mean ?? average(values);
      return h("div",null,
        h("div",{class:"chart-values"},h("strong",null,title),
          h("span",{class:key+"-key"},"平均 "+percent(mean))),
        linePlot(title+" 平均利用率",period,times,[{label:title+" ",values,kind:key}],percent,{percentScale:true}));
    }
    return h("section",{class:"panel usage-charts"},h("h2",null,"机器利用率"),
      h("div",{class:"machine-plots"},plot("gpu"),plot("cpu")));
  }

  function trafficChart(period, times, routes, name, since) {
    const seconds = times.at(-1)-times[0];
    const root = h("section",{class:"panel traffic-chart"},h("h2",null,"累计传输量"));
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
      let total = 0;
      const values = times.map((t,j)=>{
        if (j) total += r.bytes[j-1];
        return since && t < since && !total ? null : total;
      });
      display.replaceChildren(linePlot(buttons[i].getAttribute("aria-label")+"累计传输量",period,times,[{values}],size));
    }
    const [from,to] = history.state?.direction || [];
    show(Math.max(0,totals.findIndex(r=>r.source===from && r.destination===to)));
    root.append(display,h("div",{class:"traffic-list"},
      h("div",null,"方向",h("span",null,"总传输量"),h("span",{title:"已记录字节数除以所选时段总秒数"},"平均带宽")),buttons));
    return root;
  }

  function overviewHistory(actions) {
    const ranges = [["hour","1 小时"],["day","1 天"],["week","1 周"],["month","1 月"],["year","1 年"]];
    let period = history.state?.period || "day", field = history.state?.gpu ? 2 : 1;
    let data, fetching = false, next = 0;
    const status = h("small",null,"正在读取历史记录…"), charts = h("div",{class:"stack"});
    const modes = ["已完成任务","GPU 小时"].map((name,i) => btn("",name,()=>{
      field = i + 1;
      remember({gpu:field === 2});
      draw();
    }));
    const spans = ranges.map(([key,name]) => btn("",name,()=>{
      period = key;
      remember({period});
      draw();
    }));
    const root = h("div",{class:"overview-history"},
      h("div",{class:"chart-controls"},
        h("div",{role:"group","aria-label":"累计指标"},modes),actions,
        h("div",{role:"group","aria-label":"时间范围"},spans)),
      status,charts);

    function draw() {
      modes.forEach((b,i)=>b.setAttribute("aria-pressed",String(i + 1 === field)));
      spans.forEach((b,i)=>b.setAttribute("aria-pressed",String(ranges[i][0] === period)));
      if (!data) return;
      const rows = data.series[period], gpu = field === 2;
      const times = rows.map(r=>r[0]), values = rows.map(r=>gpu ? r[field] / 3600 : r[field]);
      const delta = values.at(-1)-values[0], unit = gpu ? " GPU 小时" : " 个任务";
      const samples = data.samples[period], name = n => data.labels[n] || n;
      const ref = charts.contains(document.activeElement) && focusTarget(document.activeElement);
      charts.replaceChildren(
        h("section",{class:"panel completions","aria-label":"累计完成情况"},
          linePlot("查看累计值",period,times,[{values,unit}],decimal,{minimum:gpu ? 0.01 : 1,cumulative:true,gain:delta}),
          gpu && data.incomplete ? h("small",null,fmt(data.incomplete)+" 个任务的运行记录不完整，仅累计可核实的 GPU 时间。") : null),
        usageCharts(period,times.slice(1),samples),
        trafficChart(period,times,samples.routes,name,data.since));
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
    const notices = overviewNotices(), charts = overviewHistory(notices.actions);
    return {
      root:h("div",{class:"overview"},notices.root,charts.root), need: () => ["summary"],
      paint(d) {
        notices.paint(d);
        document.title = d.queue_ok ? "概览 · " + (d.mains?.running || 0) + " 个任务运行中" : "队列不可用";
      },
      secondary() { charts.refresh(this); },
    };
  }

  // ---------------- task browser ----------------
  const collator = new Intl.Collator("zh-CN", {numeric:true});
  const COLS = [
    ["key", "任务"], ["group", "组"], ["word", "状态"],
    ["finished","完成时间"], ["added","添加时间"], ["since","开始时间"], ["end","结束时间"], ["where", "机器"], ["frac", "进度"], ["used", "用时"], ["eta", "预计剩余"], ["rank", "队列"], ["nice", "优先级"], ["note", "备注"],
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
    let normalize = (f.sort && f.dir === "desc" ? "desc" : "") !== f.dir || [...params.keys()].some(k => !["word","main","sort","dir"].includes(k));
    if (normalize) f.dir = f.sort && f.dir === "desc" ? "desc" : "";
    const listed = k => (v => new Set(v && v !== "all" ? v.split(",").filter(Boolean) : []))(params.get(k));
    const words = listed("word"), mains = listed("main");
    let doc, limit = history.state?.limit || PAGE;
    const presets = h("div",{class:"presets",role:"group","aria-label":"快捷视图"});
    const views = () => [
      ["全部",{}],["运行",{main:["running"]},"eta"],["传输",{main:["transferring"]}],["等待",{main:["waiting"]},"rank"],
      ["受阻",{word:legend.blocked},"rank"],["已结束",{main:["done","failed","stopped","cancelled"]},"end","desc"],
      ["已就绪",{word:["ready"]},"rank"],["待分配",{word:["pending"]},"rank"],["等待依赖",{word:["dependencies"]},"rank"],
    ];
    const valid = ({word = [], main = []}) => [word.filter(w => legend.order.includes(w)), main.filter(m => groups().includes(m))];
    const same = (set, list) => set.size === list.length && list.every(x => set.has(x));
    const matches = filter => (([w,m]) => same(words,w) && same(mains,m))(valid(filter));
    function preset(filter,sort="",dir="") {
      const [w,m] = valid(filter);
      words.clear(); mains.clear();
      for (const x of w) words.add(x);
      for (const x of m) mains.add(x);
      Object.assign(f,{sort,dir});
      change();
    }
    const here = () => link("tasks", {...f, word:[...words].join(",") || "all", main:[...mains].join(",")});
    const body = h("div", {class:"results task-table"});
    const more = btn("more", "", () => { limit += PAGE; remember({limit}); draw(); });
    const warning = h("div");
    const root = h("div", {class:"tasks"},warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, presets), body, more));

    function change() {
      limit = PAGE;
      history.replaceState({...history.state,limit}, "", here());
      draw();
    }

    function sort(k) {
      if (k === f.sort) {
        f.dir = f.dir === "desc" ? "" : "desc";
      } else [f.sort,f.dir] = [k,["since","end"].includes(k) ? "desc" : ""];
      change();
    }

    function order(a,b) {
      const read = t => f.sort === "word" ? mainRank(t) * 100 + legend.order.indexOf(t.word) : f.sort === "where" ? label(taskMachine(t)) :
        f.sort === "frac" ? progressValue(t) : f.sort === "eta" ? aheadAt(t.list,t.stages,doc.now)?.seconds : f.sort === "used" ? usedAt(t.list,doc.now) :
        f.sort === "end" ? t.finished ?? taskEta(t) : f.sort === "key" ? taskName(t) : t[f.sort];
      if (f.sort) {
        const diff = compareOrder(read(a),read(b),f.dir);
        if (diff) return diff;
      }
      return mainRank(a) - mainRank(b) || legend.order.indexOf(a.word) - legend.order.indexOf(b.word) || compare(a.nice,b.nice) || compare(a.rank,b.rank) || compare(a.key,b.key);
    }

    function draw() {
      if (!doc) return;
      const focus = document.activeElement;
      const refocus = root.contains(focus) && focus !== more ? focus.getAttribute("aria-label") : null;
      presets.replaceChildren(...views().filter(([,filter])=>!Object.keys(filter).length || valid(filter).flat().length).map(([name,filter,sort="",dir=""])=>
        h("button",{type:"button", "aria-pressed":String(matches(filter)),"aria-label":name,
          onclick:()=>preset(filter,sort,dir)},name)));
      const rows = chains(doc.tasks).filter(t => (!words.size || words.has(t.word)) && (!mains.size || mains.has(groupOf(t)))).sort(order);
      const heading = (k,text) => h("button", {type:"button", "aria-label":"按此列排序：" + text, onclick:() => sort(k)},
        text, k === f.sort ? f.dir ? " ↓" : " ↑" : null);
      const layout = "task-row";
      const headers = h("div", {class:layout+" headings"},heading("nice","优先级"),heading("word","状态"),heading("key","任务"),
        heading("where","机器"),heading("frac","进度"),heading("used","用时"),heading("eta","预计剩余"));
      const cell = (name, label, body) => h("span",{class:"cell " + name + (body === "—" ? " none" : "")},h("small",null,label),body);
      body.replaceChildren(headers,...rows.slice(0,limit).map(t=>h("div",{class:layout},
        cell("nice","优先级",t.nice ?? "—"),taskState(t),identity(t,{stage:stageText(t.stage,t.stages)}),cell("where","机器",machineLink(taskMachine(t)) || "—"),
        cell("progress","进度",taskProgress(t)),
        cell("used","用时",usedTime(t.list,doc.now)),
        cell("eta","预计剩余",chainRemaining(t.list,t.stages,doc.now)))));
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
        const known = cleanTaskWords(words, legend.order) | cleanTaskWords(mains, groups());
        if (known || normalize) {
          history.replaceState(history.state, "", here());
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
      case "no_device": return "任务没有指定设备（gpu 或 cpu）";
      case "no_worker": return `没有可用的 ${r.device} 工作进程`;
      case "limits": {
        const units = {mem:"MB 内存",gpu_mem:"GB 显存"};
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
      case "claims_refused": return "执行端队列拒绝领取任务（磁盘格式与代码不符，需在该机器上运行 taskq self migrate）";
      case "unreadable_rows": return `执行端队列有 ${r.rows} 行无法读取`;
      case "full": return r.limit == null ? "槽位已满" : `已满 ${r.occupied}/${r.limit}`;
      case "full_all": {
        const same = new Set(r.sites.map(([,used,limit]) => used + "/" + limit));
        const where = same.size === 1 ? (r.sites.length === 1 ? "唯一站点为 " : `${chineseCount(r.sites.length)}个站点均为 `) + [...same][0] :
          r.sites.map(([n,used,limit]) => `${label(n)} ${used}/${limit}`).join("，");
        return `等待 ${r.device.toUpperCase()} 预备位，${where}。已有任务被领取后再分配。`;
      }
      case "not_taken": return `上一轮选择了 ${label(r.site)}，但尚未在那里开始，下一轮重新决定`;
      case "planned": return "计划分配至 " + label(r.site);
      case "wait_site": return `已有副本等待 ${label(r.site)} 恢复接单（${placementReason(r.reason) || "暂不接单"}），系统会自动继续。`;
      case "stale_plan": return r.at ? `没有当前的分配决定（上一次在 ${full(r.at)}）` : "没有当前的分配决定";
      case "staging": return "等待此磁盘上的输入传输完成后再预留空间";
      case "space": return `空间不足，输入占 ${r.input_gb.toFixed(0)} GB，输出占 ${r.out_gb.toFixed(0)} GB，剩余 ${r.left_gb.toFixed(0)} GB，需保留 ${r.keep_gb.toFixed(0)} GB`;
      case "moved": return `指定迁移目标 ${label(r.site)} 无法接收任务`;
      case "no_match": return `没有执行机器有 ${r.device} 工作进程`;
      case "skipped": return "已跳过";
      case "inventory": return `无法读取工作区文件清单（${r.detail}）`;
      case "unavailable": return "本轮无法连接或已关闭";
      case "error": return r.detail;
      case "copy": return "等待上一份副本回传或移除";
      case "store_unknown": return "无法核实存储端的任务结果";
      case "store_progress": return "存储端已有任务进度";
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
  function pendingReason(why, links) {
    const p=why.placement, sites=!why.brief && !p?.why && p?.by_site?.length>1 ? p.by_site : [];
    if (why.brief?.code === "stale_plan") return placementReason(why.brief);
    return p?.why?.code==="dependencies" && links ? "等待上游任务完成。" :
      why.brief ? placementReason(why.brief) : p?.why ? placementReason(p.why) : sites.length ? "暂无可用机器。" :
      placementReason(p?.by_site?.[0]?.[1] || why.places_reason) || "本次提交尚无分配记录";
  }
  function chineseCount(n) { return "零一二三四五六七八九十"[n] || String(n); }
  function guidance(action, brief) {
    if (action === "nice") return brief?.yields != null ? `把优先级数值调到 ${brief.yields} 以下，可占用较不紧急副本的预备位。` :
      `调低优先级数值，可排到前面 ${brief?.ahead ?? 0} 个等待任务之前。`;
    return ({
      resume:"任务已停止，可恢复。",
      wait_site:"已有副本等待执行端恢复接单，调度中心会自动继续。",
      wait_retry:"任务会自动重试。",
      wait_resend:"执行端无法读取任务定义，调度中心会收回并重新发送。",
      resubmit:"调度中心的任务定义缺失或无效，重试无法运行，请修正后重新提交。",
      retry:"修复问题后可重试。",
      check_inputs:"输入文件就绪后将自动启动。",
      switches:"调度中心已暂停分发任务。运行 taskq switches 查看维护开关。",
      check_skips:"所有候选机器都无法执行此任务。",
      space:"请在候选机器上释放磁盘空间。"
    })[action];
  }

  function scheduling(why, t) {
    const claim = why.claim || {}, p = why.placement, failure = why.fail_tail;
    const rows = [["调度中心队列",why.queued ? why.state==="claimed" ? "已分配" : (t?.word ? taskText1(t) : said(why.word || why.state)) : "未入队"]];
    if (why.queued === false && why.added) rows.push(["上次提交",({cancelled:"已取消",done:"已完成后移出队列"}[why.word] || "已移出队列，没有结束记录")
      + " · 提交于 " + full(why.added) + (why.ended ? " · 结束于 " + full(why.ended) : "")]);
    const machines = list => list.map(label).join(", ");
    if (why.queued) rows.push(["配置匹配的机器",machines(why.places || []) || placementReason(why.places_reason)]);
    if (claim.assigned || claim.host) rows.push(["领取机器",machineLink(claim.assigned || claim.host)]);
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
    if (unassigned.includes(t?.word) || why.action==="wait_site") {
      const stale = why.brief?.code === "stale_plan", reasons = stale ? [] : p?.by_site || [];
      const summary = stale ? placementReason(why.brief) : p ? placementReason(p.why) : "本次提交尚无分配记录";
      parts.push(section("上次分配",[summary ? h("p",{class:"explanation"},summary) : null,
        ...reasons.map(([n,reason]) => h("p",{class:"explanation"},h("strong",null,label(n)), " · ",placementReason(reason)))],p?.time ? h("small",null,full(p.time)) : null));
    }
    if (failure) parts.push(section("上次失败",[facts([["时间",failure.time],["机器",machineLink(failure.machine)],["原因",failure.why || said(why.failure_class)]]),
      failure.lines?.length ? h("pre",null,failure.lines.slice(-8).join("\n")) : null]));
    return parts;
  }

  function taskOutput(d) {
    const e=d.execution;
    if (!Object.keys(e?.logs || {}).length) return empty("暂无任务输出");
    return h("pre",null,Object.values(e.logs).map(lines => lines.join("\n")).join("\n"));
  }

  // One task's details over the page, everything open: summary, its output, scheduling, pipeline, record and setup.
  const shownTask = {key:null, doc:null, error:null, timer:null, schedules:new Set(),
    closed() { clearTimeout(this.timer); this.schedules.clear(); Object.assign(this,{key:null,doc:null,error:null,timer:null}); }};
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
    const machine=taskMachine(t || planned || {word});
    const failure=why.fail_tail, pending=unassigned.includes(word), p=why.placement, shown=t || {word};
    const sites=!why.brief && !p?.why && p?.by_site?.length>1 ? p.by_site : [];
    const reason=pendingReason(why, d.pipeline?.has_links);
    const explanation=pending ? reason : word==="ready" ? "已就绪，等待工作进程领取。" :
      causes[t?.cause] ? causes[t.cause] + (t.observed ? "最近一次观测于 " + full(t.observed) + "。" : "") :
      word==="unobserved" ? "暂时无法确认执行状态。" :
      problemWords.includes(word) ? why.stopped || failure?.why || said(why.failure_class) : null;
    const steps=pipelineSteps(d), own=steps.filter(n=>n.own);
    const logs=Object.keys(d.execution?.logs || {}).length > 0;
    const pre=dialog.querySelector(".task-log pre"), held=pre && pre.scrollHeight-pre.scrollTop-pre.clientHeight > 4 ? pre.scrollTop : null;
    const hint=why.brief?.code === "wait_site" ? null : guidance(why.action, why.brief);
    dialog.replaceChildren(...[closeBar(keyText(name),dialog,step && step!==name ? h("span",{class:"task-name"},step) : null,taskState(shown)),
      checkQueue(d),
      explanation ? h("p",{class:"explanation"},taskText(explanation,t)) : null,
      sites.map(([n,r]) => h("p",{class:"explanation"},h("strong",null,label(n))," · ",placementReason(r))),
      hint ? h("p",{class:"hint"},hint) : null,
      taskSummary(own,key,machine,d.now),
      d.transfer ? section("传输",transferTable([transferRow(d.transfer,d)])) : null,
      pipelinePanel(steps,key,d.now),
      d.jobs===null ? section("传输记录",empty("无法获取传输记录")) :
        d.jobs?.length ? section("传输记录",jobRows([...d.jobs].reverse(),d.now,drawTask)) : null,
      logs || isRunning(shown) ? h("div",{class:"task-log"},section("日志",taskOutput(d),
        t?.last ? h("small",null,"最近更新 ",relative(t.last,d.now)) : null)) : null].flat(Infinity).filter(x => x != null && x !== false && x !== ""));
    const log=dialog.querySelector(".task-log pre");
    if (log) log.scrollTop = held ?? log.scrollHeight;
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
    } catch (e) {
      if (shownTask.key !== key) return;
      shownTask.error = e?.kind === "not_found" ? "未找到任务" : shownTask.doc ? null : "无法读取任务详情";
    }
    drawTask();
    shownTask.timer = setTimeout(readTask,EVERY);
  }
  function openTask(key) {
    const dialog = popupFor(shownTask,"任务详情");
    if (shownTask.key !== key) Object.assign(shownTask,{key,doc:null,error:null,schedules:new Set()});
    drawTask();
    openPopup(dialog);
    dialog.scrollTop = 0;
    readTask();
  }

  function size(b) {
    if (!Number.isFinite(b) || b < 0) return "—";
    const k = Math.min(4, Math.floor(Math.log2(Math.max(1,b)) / 10));
    return fmt(Math.round(b / 1024 ** k * 10) / 10) + " " + ["B","KiB","MiB","GiB","TiB"][k];
  }

  function jobLog(id, log, active, record) {
    return h("div", {class:"job-log"},
      h("div", {class:"section-title"}, h("strong",null,"近期日志"), log ? copyButton(log,"复制日志","job-log:" + record) : null),
      log ? h("pre", {tabindex:0, "aria-label":"作业日志 #" + id}, log) :
        h("small",null,active ? "正在等待日志输出…" : "暂无日志输出"));
  }

  const durationText = span;

  const jobTask = j => j.key || j.stage_title ? taskName(j) : null;

  const FRESH = 8, SKEW = 2, LATE = 60;
  const fresh = (at, now) => Number.isFinite(at) && now - at <= FRESH && at <= now + SKEW;
  const fixed = (n, total) => Number.isFinite(n) && Number.isFinite(total) && n >= 0 && total > 0 && n <= total;
  const outcomes = {published:"已发布",delivered:"已交付",deferred:"暂缓",cancelled:"已取消",refused:"被拒",partial:"部分回收",checked:"仅检查"};
  const waits = {allocation:"排队中，等待 Slurm 分配传输节点",staging:"正在等待输入文件就绪",transfer:"正在等待传输通道"};
  const historyResult = x => x.state==="done" ? "已完成" : said(x.state) + (x.rc ? "（退出码 "+x.rc+"）" : "");
  const endedResult = x => x.state === "done" ? outcomes[x.progress?.outcome] || "正常结束" : historyResult(x);
  const endedWord = x => x.state === "done" ? "done" : x.state === "stopped" ? "stopped" : "failed";
  const ago = s => s < 120 ? Math.round(s) + " 秒前" : span(s) + "前";
  const bodies = {none:"无需传输",links:"仅更新链接",empty:"仅写入空文件",shared:"共享盘复制（未采样）"};
  function traffic(p) {
    const sent = p?.sent, confirmed = p?.confirmed;
    if (!(sent > 0)) return null;
    if (p.lanes > 1) return "累计流量 " + size(sent) + "（" + p.lanes + " 个方向）";
    if (confirmed > 0) return "已确认 " + size(confirmed) + (sent > confirmed ? " · 累计流量 " + size(sent) : "");
    return "累计流量 " + size(sent);
  }

  // One reading of a transfer for its row, its history line and its details: texts, and at most one bar.
  function reading(x, d, mode) {
    const ended = mode !== "live", past = mode === "ended" || mode === "unavailable";
    const p = x.progress, f = p?.files, b = p?.bytes, unknown = p ? null : past ? "未记录" : "等待上报";
    const hold = !ended && p?.state === "waiting" ? waits[p.wait?.why] || "等待中" : null;
    const quiet = past ? "—" : hold ? "待开始" : "等待上报";
    const op = f?.op;
    const done = f && fixed(f.n,f.total);
    const files = unknown || !f ? unknown || quiet :
      op === "scan" ? "已扫描 " + fmt(f.n) + " 项" :
      f.total === 0 ? "无需核对" :
      done ? ({recheck:"复核 ",verify:"最终校验 "}[op] || "核对 ") + fmt(f.n) + " / " + fmt(f.total) + " 项" :
      "已" + ({recheck:"复核",verify:"校验"}[op] || "核对") + " " + fmt(f.n) + " 项";
    const sized = b && b.total > 0 && fixed(b.moved,b.total);
    const stream = b && (sized ? size(b.moved) + " / " + size(b.total) : "已传 " + size(b.moved));
    const exempt = !unknown && bodies[p.exempt];
    const bytes = unknown || exempt || (past ? traffic(p) || stream || "无字节记录" : stream || traffic(p) || quiet);
    const live = !ended && !d.stale;
    const meterOn = live && b && !b.closed && sized && b.moved < b.total ? "bytes" : live && done && f.n < f.total ? "files" : null;
    const last = Math.max(f?.at ?? -Infinity, b?.at ?? -Infinity);
    return {p, f, b, files, bytes, hold, meterOn, last: Number.isFinite(last) ? last : null,
      fileFrac: done ? f.n / f.total : null, byteFrac: sized ? b.moved / b.total : null,
      ended, live};
  }
  function speedAt(r, at) {
    const b = r.b;
    if (!r.live || r.hold || !b || b.closed || !fresh(b.at,at)) return "—";
    return b.speed == null ? "—" : size(b.speed) + "/s";
  }
  function lateAt(r, at) {
    return r.live && !r.hold && r.last != null && at - r.last > LATE ? "上次更新 " + ago(at - r.last) : null;
  }
  const wall = (x, at) => x.started == null ? "—" : x.ended != null ? span(x.ended - x.started) :
    x.state === "lost" ? "未知" : x.state && x.state !== "running" ? "—" : span(at - x.started);
  function finishAt(r, at) {
    const b = r.b, f = r.f;
    if (!r.live || r.hold) return null;
    if (r.meterOn === "bytes" && !b.round && fresh(b.at,at) && b.speed > 0) return b.at + (b.total - b.moved) / b.speed - at;
    if (r.meterOn === "files" && fresh(f.at,at) && f.rate > 0) return f.at + (f.total - f.n) / f.rate - at;
    return null;
  }
  function transferRemaining(r, at) {
    const seconds = finishAt(r,at);
    return seconds > 0 ? span(seconds) : null;
  }
  const progressLine = (frac, text) => h("span",{class:"line"},meter(frac),h("span",null,text + " · " + pct(frac)));

  function routeOf(x, d) {
    const labels = d.labels || {};
    return [labels[x.source] || x.source || "源端", labels[x.destination] || x.destination || "目标端"];
  }
  function lead(x, d, r, note) {
    const [source, destination] = routeOf(x,d), end = (n, text) => n ? machineLink(n,text) : text;
    const name = x.key ? identity({key:x.key,title:x.title,stage_title:x.stage_title}) : jobTask(x) || jobType(x);
    const wait = r.hold && (r.p.wait?.why === "transfer" && x.channel ? r.hold + " · " + (d.labels?.[x.channel] || x.channel) : r.hold);
    const retry = r.b?.round ? "第 " + r.b.round + " 次重试" : null;
    return [h("span",{class:"route-line"},end(x.source,source)," → ",end(x.destination,destination)),
      h("span",{class:"task-name"},name),
      ...[note, wait, retry].filter(Boolean).map(t => h("span",{class:"note"},t))];
  }

  const notes = {confirming:"确认结果中", unavailable:"结果暂不可用"};
  function transferRow(x, d, mode = "live") {
    const r = reading(x,d,mode), [source, destination] = routeOf(x,d);
    const open = () => openTransfer(x,d,mode);
    const start = ["开始",x.started ? time(x.started,d.now) : "—"];
    if (mode === "ended" || mode === "unavailable") return gridRow(source + " → " + destination,[start,
      ["结果",mode === "ended" ? badge(endedWord(x),endedResult(x)) : badge("unobserved",notes[mode])],
      ["路线与任务",lead(x,d,r),"lead"],
      ["文件摘要",r.files],
      ["数据量",r.bytes],
      ["总用时",mode === "ended" ? wall(x,d.now) : "—"]],open);
    const cell = which => r.meterOn === which ? progressLine(which === "bytes" ? r.byteFrac : r.fileFrac,which === "bytes" ? r.bytes : r.files) :
      which === "files" ? r.files : r.bytes;
    const still = mode === "confirming";
    return gridRow(source + " → " + destination,[start,
      ["路线与任务",lead(x,d,r,notes[mode]),"lead"],
      ["文件",cell("files")],
      ["传输",cell("bytes")],
      ["实时速度",still ? "—" : clock(h("span"),d.now,at => {
        const late = lateAt(r,at);
        return late ? [speedAt(r,at)," ",h("span",{class:"note"},late)] : speedAt(r,at);
      })],
      ["剩余时间",still ? "—" : clock(h("span"),d.now,at => transferRemaining(r,at) ?? "—")]],open);
  }

  // Only what this transfer has: a value that is unknown, zero or already in the row above it is left out.
  function transferDetail(x, d, mode = "live") {
    const r = reading(x,d,mode), [source, destination] = routeOf(x,d), moving = mode === "live", p = r.p;
    const state = mode === "ended" ? badge(endedWord(x),endedResult(x)) : notes[mode] ? badge("unobserved",notes[mode]) :
      r.hold ? badge("queued","等待中") : badge("running","进行中");
    const rows = at => h("dl",{class:"facts compact"},[
      ["传输",r.hold && !r.b ? null : r.meterOn === "bytes" ? progressLine(r.byteFrac,r.bytes) : r.bytes],
      ["文件",!r.f ? null : r.meterOn === "files" ? progressLine(r.fileFrac,r.files) : r.files],
      ["实时速度",moving && !r.hold ? speedAt(r,at) : null],
      ["均速",Number.isFinite(p?.average) ? size(p.average) + "/s" : null],
      ["核对速度",r.f?.rate > 0 ? fmt(Math.round(r.f.rate)) + " 项/s" : null],
      ["预计剩余",moving ? transferRemaining(r,at) : null],
      ["总用时",mode === "ended" || moving ? wall(x,at) : null],
      ["传输用时",p?.active_seconds > 0 && span(p.active_seconds) !== wall(x,at) ? span(p.active_seconds) : null],
      ["开始",x.started ? time(x.started,d.now) : null],
      ["结束",x.ended ? time(x.ended,d.now) : null],
      ["已传出（含重试）",moving && p?.sent > 0 && p.sent !== r.b?.moved ? size(p.sent) : null],
      ["已确认接收",moving && p?.confirmed > 0 && p.confirmed !== r.b?.moved ? size(p.confirmed) : null],
      ["类型",x.key || jobTask(x) ? jobType(x) : null],
      ["最后采样",moving && r.last != null ? ago(Math.max(0,at - r.last)) : null]]
      .filter(([k,v]) => v != null && (v !== "—" || k === "实时速度")).map(([k,v]) =>
        h("div",{class:["传输","文件"].includes(k) ? "wide" : null},h("dt",null,k),h("dd",null,v))));
    return {title:source + " → " + destination, state,
      body:[h("div",{class:"route"},lead(x,d,r).slice(1)),moving ? clock(h("div"),d.now,rows) : rows(d.now)]};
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
    h("div",{class:"dialog-title"},h("strong",null,title),...after),actionButton("close","关闭详情",() => dialog.close()));
  function openPopup(dialog) {
    if (!dialog.open) dialog.showModal?.();
  }

  const shownTransfer = {key:null, mode:null, closed() { this.key = this.mode = null; }};
  const transferKey = x => x.id + ":" + x.record;
  function drawTransfer(x, d, mode) {
    const dialog = popupFor(shownTransfer,"传输详情"), {title, state, body} = transferDetail(x,d,mode);
    shownTransfer.mode = mode;
    dialog.replaceChildren(closeBar(title,dialog,state),...body);
  }
  function openTransfer(x, d, mode) {
    shownTransfer.key = transferKey(x);
    drawTransfer(x,d,mode);
    openPopup(popup.dialog);
  }

  const ENDED_SHOWN = 5, ENDED_EVERY = 10000, CONFIRM_ROUNDS = 2, CONFIRM_MAX = 30000, LOST_KEEP = 120000, LOST_SHOWN = 3;
  const transferTable = rows => gridTable("transfer-table",
    "max-content minmax(0,max-content) 200px 200px max-content max-content",
    ["开始","路线与任务","文件","传输","实时速度","剩余时间"],rows);
  const endedTable = rows => gridTable("transfer-table ended-table",
    "max-content max-content minmax(0,max-content) max-content max-content max-content",
    ["开始","结果","路线与任务","文件摘要","数据量","总用时"],rows);
  // One merge of the live list and the history, by job and record, for the rows and the open details alike:
  // a recorded end wins; a job gone from the live list waits for fresh history, then is marked unavailable.
  function Transfers() {
    const root=h("div",{class:"transfers"});
    let shown=null, past=null, pastAt=null, failed=false, delayed=false, fetching=false, next=0, live=new Map();
    const gone=new Map();
    const title=(text,n,...after)=>h("div",{class:"section-title"},h("h2",null,text),n == null ? null : count(n),...after);
    function expire() {
      let changed=false;
      const at=performance.now();
      for (const [k,g] of gone) {
        if (!g.expired && at-g.started > CONFIRM_MAX) g.expired=true;
        if (g.expired && g.expiredAt == null) changed=g.expiredAt=at;
        if (g.expired && at-g.expiredAt > LOST_KEEP) changed=gone.delete(k);
      }
      return Boolean(changed);
    }
    function merged() {
      const ended=new Map((past || []).map(x=>[transferKey(x),x]));
      const active=[...live].filter(([k])=>!ended.has(k)).map(([,x])=>[x,"live"]);
      const waiting=[...gone.values()].filter(g=>!g.expired).map(g=>[g.x,"confirming"]);
      const lost=[...gone.values()].filter(g=>g.expired).slice(-LOST_SHOWN).map(g=>[g.x,"unavailable"]);
      return {active:[...active,...waiting],ended:[...ended.values()].map(x=>[x,"ended"]),lost};
    }
    function draw(d) {
      const open=history.state?.ended, m=merged();
      const rows=m.active.map(([x,mode])=>transferRow(x,d,mode));
      const active=transferTable(rows.length ? rows : [empty("暂无正在进行的传输")]);
      active.prepend(title("进行中",m.active.length));
      const ended=m.ended, listed=[...m.lost,...(open ? ended : ended.slice(0,ENDED_SHOWN))];
      const finished=listed.length ? endedTable(listed.map(([x,mode])=>transferRow(x,d,mode))) :
        empty(past===null ? failed ? "无法获取已结束的传输" : "正在读取已结束的传输…" : "暂无已结束的传输");
      const why=failed ? "刷新失败" : delayed ? "刷新延迟" : null;
      const late=why && pastAt!=null ? clock(h("span",{class:"note"}),d.now,at=>why + " · 上次更新 " + ago(Math.max(0,at-pastAt))) : null;
      root.replaceChildren(h("section",{class:"panel"},active),
        h("section",{class:"panel"},title("已结束",past ? ended.length : null,late),finished,
          ended.length > ENDED_SHOWN ? btn("more",open ? "收起" : `展开其余 ${ended.length-ENDED_SHOWN} 条`,()=>{
            remember({ended:!open});
            draw(d);
          }) : null));
      if (!showing(shownTransfer)) return;
      const hit=[...m.active,...m.lost,...m.ended].find(([x])=>transferKey(x)===shownTransfer.key);
      if (hit) drawTransfer(hit[0],d,hit[1]);
      else if (shownTransfer.mode === "live" || shownTransfer.mode === "confirming") closePopup();
    }
    return {root,need:()=>["transfers"],advance(now) {
      if (shown) shown={...shown,now};
    },paint(d) {
      document.title="传输";
      const now=new Map(d.transfers.map(x=>[transferKey(x),x]));
      const recorded=new Set((past || []).map(transferKey));
      let vanished=false;
      for (const [k,x] of live) {
        if (!now.has(k) && !recorded.has(k) && !gone.has(k)) {
          gone.set(k,{x,since:d.now-d.age,seen:new Set(),rounds:0,started:performance.now(),expired:false});
          vanished=true;
        }
      }
      for (const k of now.keys()) gone.delete(k);
      live=now;
      shown=d;
      draw(d);
      if (vanished) {
        next=0;
        this.secondary();
      }
    },
    async secondary() {
      if (expire() && shown && this === S.view) draw(shown);
      if (fetching || performance.now() < next) return;
      fetching=true;
      try {
        const read=await get("ended");
        if (this !== S.view) return;
        if (!Array.isArray(read.ended) || !Number.isFinite(read.now)) throw new Refused("document","传输数据无效");
        delayed=Boolean(read.stale);
        if (!delayed || past === null) {
          past=read.ended;
          pastAt=read.now;
        }
        failed=false;
        const have=new Set(read.ended.map(transferKey));
        for (const [k,g] of gone) {
          if (have.has(k)) {
            if (!delayed) gone.delete(k);
          } else if (!delayed && !g.expired && read.now >= g.since && !g.seen.has(read.now)) {
            g.seen.add(read.now);
            if (++g.rounds >= CONFIRM_ROUNDS) g.expired=true;
          }
        }
        expire();
        next=[...gone.values()].some(g=>!g.expired) ? 0 : performance.now()+ENDED_EVERY;
      } catch (e) {
        if (this !== S.view) return;
        if (e.kind === "signed_out") {
          past=null;
          pastAt=null;
          gone.clear();
          live=new Map();
          return;
        }
        failed=true;
        expire();
        next=performance.now()+EVERY;
      } finally {
        fetching=false;
      }
      if (shown && this === S.view) draw(shown);
    }};
  }

  const heading = (title, subtitle, action) => h("div",{class:"page-heading"},
    h("div",null,h("h1",null,title),subtitle ? h("p",{class:"muted"},subtitle) : null),action);
  const machineLink = (name, text = label(name)) => name ? name===legend.hub ? text :
    h("a",{class:"jump",href:link("machine",{name}),onclick:e => {
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      e.preventDefault();
      openMachine(name);
    }},text) : null;
  const jobTypes = {relay_stage:"输入文件分发",relay_fetch:"结果回传",env_build:"环境构建",
    backup:"备份"};
  const jobType = j => jobTypes[j.step] || j.step?.replaceAll("_"," ") || j.name;
  const problemWords = ["failed","bad","missing","stopped"];
  const causes = {results:"任务已结束，结果正在回传，进度按实际回传前的记录显示。",partial:"任务已在执行端停止，正在回收已产生的部分结果。",
    publication:"任务已结束，正在确认结果是否已交付。",stale:"执行端的观测已过期，暂时无法确认状态。",claim:"已领取，执行端尚未确认收到任务。",
    unconfirmed:"执行端有此任务的记录，但状态无法确认。",unmatched:"执行端有同名任务，但不是这次分配的提交，暂时无法确认状态。",unknown:"暂时无法确认执行状态。"};
  // Keep protocol values intact for URLs, filtering and sorting.
  const glossary = {
    planned:"已计划", observed:"仅有观测记录",
    unknown:"未知", blocked:"受阻", waiting:"等待中", lost:"已失联", queued:"排队中", cancelled:"已取消",
    claimed:"已分配", free:"待分配", stale:"领取已过期", busy:"忙碌", input:"缺少输入",
    ok:"已就绪", "not spec-built":"外部环境", "invalid spec or lock":"环境定义或锁文件无效", "no space":"空间不足", "check failed":"检查失败",
    "not built":"未构建", "spec changed":"配置已变更", building:"构建中", "building (may have stopped)":"构建可能已停止",
    relay:"任务中转", health:"健康检查", notify:"通知", advance:"推进阶段", backup:"备份", taskq:"任务队列",
    switch:"调度开关", intent:"操作请求", note:"备注", push:"推送", submitted:"已提交", advanced:"已自动推进",
    retry:"重试", retry_clear:"重置重试次数", job_end:"作业结束", stall:"停滞", dry:"模拟运行",
    window:"常规开放时间", "window-override":"临时开放时间", always:"全天",
    queue:"队列", pause:"暂停", drain:"停止接收新任务", on:"开启", off:"关闭", set:"已设置", cleared:"已清除",
    soft:"完成当前任务后停止", oom:"内存不足", killed:"进程被终止", error:"错误",
    expired:"已过期", move:"迁移", rm:"移除", remove:"移除", info:"提示", normal:"一般", urgent:"紧急",
  };
  const taskRef = t => h("a",{class:"ref",href:taskLink(t.key)},keyText(taskName(t)));
  const checkQueue = d => !d.queue_ok ? notice("调度中心队列不可用，阶段状态和统计可能不完整。") : null;
  const tinyTime = t => t ? full(t) : "—";

  // Group consecutive observations by assignment. Waiting may happen on a machine
  // (ready) as well as between assignments. Neither interval is a run.
  function stints(n, changes) {
    const parts = [];
    for (const [i,c] of changes.entries()) {
      const run = ["running","overdue"].includes(c.word);
      const move = ["sending","back"].includes(c.word);
      const waiting = unassigned.includes(c.word);
      if (waiting && !parts.length) continue;
      if (!waiting && !run && !move && !(c.site && ["ready","stopping","unobserved"].includes(c.word))) continue;
      const site = waiting ? null : c.site;
      if (!parts.length || parts.at(-1).site !== site || parts.at(-1).waiting !== waiting) {
        parts.push({site,waiting,start:c.at,ran:0,moved:0,wait:0});
      }
      const p = parts.at(-1);
      const field = run ? "ran" : move ? "moved" : c.word === "ready" || waiting ? "wait" : null;
      if (!field) continue;
      const end = c.until ?? changes[i+1]?.at;
      if (end == null && (c.word === n.word || run && isRunning(n))) p[field+"_since"] = c.at;
      else p[field] += Math.max(0,(end ?? c.observed ?? c.at)-c.at);
    }
    return parts;
  }

  function pipelineSteps(d) {
    const steps = (d.pipeline?.nodes || []).filter(n => n.own || n.known);
    // Completed submissions can outlive their plan. Use only this submission's recorded history.
    if (!steps.length && (d.task || d.execution?.schedule?.length)) {
      const task = d.task || d.why;
      const changes = [...(d.execution?.changes || [])].reverse().map(c => ({...c,site:c.site === d.hub ? null : c.site}));
      steps.push({...task,title:taskName(task),own:true,known:true,changes,schedule:d.execution?.schedule});
    }
    return steps.map(n=>{
      const parts = stints(n,n.changes || []);
      const last = parts.at(-1);
      const schedule = n.schedule ?? (n.key === d.task?.key ? d.why.timeline : null);
      return {...n,parts,schedule,ran:n.ran ?? (parts.length ? parts.reduce((a,p)=>a+p.ran,0) : null),
        ran_since:n.ran == null ? last?.ran_since : n.ran_since,
        moved:parts.reduce((a,p)=>a+p.moved,0),moved_since:last?.moved_since};
    });
  }
  function transferTime(list, now, showZero=false) {
    if (!showZero && !list.some(p=>p.moved || p.moved_since != null)) return "—";
    return clock(h("span",{title:"输入分发与结果回传，含等待传输通道"}),now,at=>
      durationSum(list.reduce((sum,p)=>sum+secondsAt(p,"moved",at),0)));
  }
  function taskSummary(own, key, machine, now) {
    const at = own.findIndex(n => n.key === key);
    const items = [["机器",machineLink(machine)],["阶段",own.length > 1 && at >= 0 ? `${at + 1} / ${own.length}` : null],
      [own.length > 1 ? "总用时" : "用时",usedTime(own,now)],["传输",transferTime(own,now)],
      ["预计剩余",chainRemaining(own,own.length,now)]].filter(([,v]) => v && v !== "—");
    return items.length ? h("div",{class:"task-summary"},items.map(([k,v]) => h("span",null,h("small",null,k),v))) : null;
  }
  function stintRow(p,now) {
    const cell = (name,value) => h("span",{class:value === "—" ? "cell none" : "cell"},h("small",null,name),value);
    const wait = p.wait || p.wait_since != null ? clock(h("span"),now,at=>
      "等待 "+span(secondsAt(p,"wait",at))) : null;
    return h("div",{class:"grid-row stint"},
      h("span",{class:"lead"},"↳ ",p.waiting ? "等待重新分配" : machineLink(p.site) || "机器未知"),
      h("span",null,wait),h("span"),h("span"),cell("开始",time(p.start,now)),
      cell("用时",p.waiting ? "—" : usedTime([p],now)),cell("传输",p.waiting ? "—" : transferTime([p],now,true)),h("span"));
  }
  function scheduleMessage(e,n) {
    const paused = e.kind === "set";
    if (e.control === "queue") return paused ? "全局队列暂停分配" : "全局队列恢复分配";
    if (e.control === "pause") return paused ? "机器开始暂停接单" : "机器恢复接单";
    // The enclosing step already identifies the task. Keep the action, reason and job number.
    return taskText(eventText(e,true) || "",{key:n.key,title:"本阶段"});
  }
  function stageSchedule(n,now) {
    const changes = n.changes || [], events = n.schedule || [];
    if (!changes.length && !events.length) return null;
    const records = events.map(e => ({at:e.at,site:e.site,message:scheduleMessage(e,n),type:e.control ? "系统" : "调度"}));
    let runs = 0;
    for (const [i,c] of changes.entries()) {
      const previous = changes[i-1], end = c.until ?? changes[i+1]?.at;
      if (isRunning(c) && (!previous || !isRunning(previous) || previous.site !== c.site)) runs++;
      const state = {pending:"等待分配",dependencies:"等待依赖",sending:"输入分发",ready:"已就绪待领取",
        running:"运行",overdue:"运行超过预计时间",back:"回传",unobserved:"待确认",stopping:"停止中"}[c.word] || said(c.word);
      const active = end == null && (c.word === n.word || isRunning(c) && isRunning(n)) && !settled(n);
      const duration = active ? clock(h("span"),now,at => span(at-c.at)) : end > c.at ? span(end-c.at) : null;
      records.push({at:c.at,site:c.site,message:state,duration,type:"状态"});
    }
    // Log entries within an interval do not end it. Only state changes delimit durations.
    records.sort((a,b)=>a.at-b.at);
    const summary = [runs ? "运行 " + runs + " 段" : null,
      events.some(e=>e.control==="queue" && e.kind==="set") ? "排队期间全局暂停" : null,
      changes.some(c=>c.word==="stopped") ? "有停止记录" : null].filter(Boolean);
    const opened = shownTask.schedules;
    return h("details",{class:"stage-schedule",open:opened.has(n.key),ontoggle:e=>{
      if (!e.target.isConnected) return;
      if (e.target.open) opened.add(n.key); else opened.delete(n.key);
    }},h("summary",null,"调度记录",h("span",null,summary.join(" · "))),
      h("ol",null,records.map(r=>h("li",null,time(r.at,now),h("small",null,r.type),
        h("span",null,label(r.site)),h("span",null,r.message),h("span",null,r.duration)))));
  }
  function pipelinePanel(steps, key, now) {
    if (!steps.length) return null;
    const own = steps.filter(n => n.own), rows = [];
    for (const n of steps) {
      const {parts} = n, places = new Set(parts.filter(p => p.site).map(p => p.site)), i = own.indexOf(n);
      const begun = parts[0]?.start ?? n.since;
      const left = isRunning(n) ? taskRemaining(n,now) : n.word !== "done" && n.left != null && !settled(n) ?
        h("span",{title:"按同类任务历史耗时估算，不含等待"},span(n.left)) : "—";
      const row = gridRow(taskName(n),[
        ["步骤",[i >= 0 && own.length > 1 ? h("span",{class:"step-number"},i + 1) : null,identity(n,{current:n.key === key,linked:n.known})],"lead"],
        ["状态",taskState(n)],
        ["机器",unassigned.includes(n.word) ? machineLink(n.target) || "—" :
          places.size > 1 ? places.size + " 台" : machineLink(taskMachine(n) || parts.find(p => p.site)?.site) || "—"],
        ["进度",n.word === "done" || !Number.isFinite(n.frac) ? "—" : taskProgress(n)],
        ["开始",begun != null ? time(begun,now) : "—"],["用时",usedTime([n],now)],["传输",transferTime([n],now)],["预计剩余",left]],() => openTask(n.key));
      row.classList.toggle("current",n.key === key);
      row.classList.toggle("linked",!n.own);
      rows.push(row);
      if (parts.length > 1) for (const p of parts) rows.push(stintRow(p,now));
      if (n.own) rows.push(stageSchedule(n,now));
    }
    return section("流水线",gridTable("pipeline","minmax(0,1fr) repeat(7,max-content)",
      ["步骤","状态","机器","进度","开始","用时","传输","预计剩余"],rows));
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
  const slurmWord = value => ({RUNNING:"running",COMPLETING:"running",PENDING:"queued",CONFIGURING:"queued",COMPLETED:"done",
    FAILED:"failed",TIMEOUT:"failed",CANCELLED:"failed",PREEMPTED:"failed"})[value?.split("+")[0]] || "unknown";
  const slurmBadge = value => badge(slurmWord(value),slurmState(value));
  function slurmSeconds(text) {
    const m = /^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)$/.exec(text || "");
    return m ? ((+(m[1] || 0) * 24 + +(m[2] || 0)) * 60 + +m[3]) * 60 + +m[4] : null;
  }
  const slurmReasons = {"(Priority)":"优先级", "(QOSMaxJobsPerUserLimit)":"达到每人作业数上限", "(Resources)":"等待资源", "(Dependency)":"等待依赖",
    "(JobHeldUser)":"用户挂起", "(JobHeldAdmin)":"管理员挂起", "(ReqNodeNotAvail)":"所需节点不可用"};
  const slurmTable = rows => rows?.length ? resourceTable(["作业","名称","状态","用时","服务质量","节点或等待原因"],
    rows.map(([id,name,status,elapsed,qos,reason]) => [id,name,slurmBadge(status),slurmSeconds(elapsed) != null ? durationText(slurmSeconds(elapsed)) : elapsed,qos,slurmReasons[reason] || reason])) :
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
  function eventText({source,kind,message},compact=false) {
    if (source === "taskq" && kind === "advanced") return message.replace(/^(.+) queued by advance$/, "$1 已自动入队");
    if (source === "taskq" && kind === "submitted") return message.replace(/^(.+) queued by (.+)$/, compact ? "$2 提交任务" : "$2 已将 $1 加入队列");
    if (source === "advance") return message.replace(/^nothing to queue$/, "没有等待入队的任务")
      .replace(/^queued (.+) \(nice (.+)\): step (\d+)\/(\d+)/, "$1 已入队（优先级 $2），第 $3 步，共 $4 步")
      .replace(/^would queue (.+)$/, "预计将 $1 加入队列");
    if (source === "backup") return message.replace(/^started the backup of (.+) to (.+) \((.+) job (\d+)\)$/, "已开始将 $1 备份到 $2（$3 作业 #$4）");
    if (source !== "relay") return message;
    return (message || "").replace(/^(.+) claimed (.+) \(nice (-?\d+)\)$/, compact ? "已领取任务（优先级 $3）" : "$1 已领取 $2（优先级 $3）")
      .replace(/^started staging for (.+) to (.+) \((.+) job (\d+)\)$/, compact ? "开始分发输入文件（$3 作业 #$4）" : "已开始向 $2 分发 $1 的输入文件（$3 作业 #$4）")
      .replace(/^started restage of missing inputs for (.+) to (.+) \((.+) job (\d+)\)$/, "已开始向 $2 补发 $1 缺少的输入文件（$3 作业 #$4）")
      .replace(/^(.+) is done on (.+); started its fetch \((.+) job (\d+)\)$/, compact ? "开始回传结果（$3 作业 #$4）" : "$1 已在 $2 完成，开始回传结果（$3 作业 #$4）")
      .replace(/^syncing incomplete (.+) from (.+) \((.+) job (\d+)\)$/, "正在从 $2 同步未完成的 $1（$3 作业 #$4）")
      .replace(/^(.+) failed on (.+?) \((\w+)\)/, (_,key,site,reason) => `${key} 在 ${site} 上失败（${said(reason)}）`)
      .replace(/^(.+) retried on (.+): (.+)$/, "$1 已在 $2 上重试，原因是 $3")
      .replace(/^(.+) released (.+): done, it is on (.+)$/, compact ? "结果已送达 $3" : "$1 已交还 $2，结果已送达 $3")
      .replace(/^dropped the task and results for (.+) on (.+)$/, compact ? "已清理执行端的任务和结果副本" : "已从 $2 移除任务 $1 及其结果");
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
    return el.getAttribute("data-focus") || el.getAttribute("href") || el.getAttribute("aria-label") || el.textContent;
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
      const changed = view.redraw || !d[VALIDATED] || view.stale !== d.stale;
      view.redraw = false;
      delete d[VALIDATED];
      if (changed || (view.name === "overview" && view.minute !== Math.floor(now / 60))) paint(view, d);
      else {
        view.advance?.(now);
        for (const el of [view.root, popup.dialog].flatMap(r => r ? [...r.querySelectorAll("[data-clock]")] : [])) {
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
