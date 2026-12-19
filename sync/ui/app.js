"use strict";
(() => {
  const API = "api/v7/", SPEAKS = 7, LIVE = 1500, EVERY = 5000, REQUEST_MAX = 20000, PAGE = 200, NO_RETRY = new Set(["signed_out", "version", "not_found", "bad_request"]);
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
    S.timer = S.pending = S.detail = S.previous = null;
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
      const missing = {task:"未找到该任务",job:"作业记录已变更或已移除，请刷新作业列表",transfer_log:"传输日志已失效，请刷新传输历史"};
      const errors = {not_found:missing[name] || "未找到记录", bad_request:"链接参数无效", timeout:"请求调度中心超时",
        not_allowed:"不支持此请求方式", version:"调度中心接口版本不匹配"};
      const failed = {summary:"无法读取队列概览",task:"无法读取任务详情",tasks:"无法读取任务列表",
        transfers:"无法读取传输记录",transfer_log:"无法读取传输日志",jobs:"无法读取作业列表",job:"无法读取作业记录",activity:"无法读取调度历史"};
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
    const sub = [t.phase || (!t.title && !t.stage_title && stepName(t.step)), t.exp, t.experiment_title]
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

  function machines(d, directory=false) {
    return h("section", {class:"panel machines"},
      directory ? null : h("div", {class:"section-title"}, h("h2", null, "机器"), count(d.machines.length), jump("#machines","查看全部")),
      d.machines.length ? d.machines.map(m => {
        const run = m.running.length, known = d.queue_ok && !m.stale;
        const status = m.paused ? "已暂停" : m.stale ? "数据已过期" : !known ? "运行状态未知" : run ? run + " 个运行中" : "空闲";
        const detail = m.jobs && !m.stale ? `${m.jobs.running} 个作业运行中 · ${m.jobs.queued} 个排队中` :
          m.scheduler === "slurm" ? "无法获取作业信息" : !known || m.count.unobserved || m.count.stopping ? "空闲槽位未知" :
          m.slots != null ? `空闲槽位 ${Math.max(0, m.slots-run)} / ${m.slots}` : "槽位总数未知";
        const extras = known ? ["ready","sending","back","stopping","unobserved"].filter(w => m.count[w]).map(w => `${m.count[w]} 个${said(w)}`) : [];
        return h("article", {class:"machine"},
          h("a", {href:link("machine",{name:m.name}), title:m.read ? "上次读取时间 " + full(m.read) : "暂无报告"},
            h("div", null, h("strong", null, m.label), h("small", null, detail)),
            h("span", {class:"activity"}, h("span", {class:"signal"}, status),
              h("small", null, extras.join(" · ")))),
          m.paused ? h("p", {class:"caution"}, m.paused) : null,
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

  function Machine(params) {
    const name = params.get("name"), root = h("div",{class:"machine-detail stack"});
    const back = h("a",{class:"jump",href:S.machineBack || "#machines"},"← ",S.machineBack === "#" ? "概览" : "机器");
    return {
      root, need:() => ["summary"],
      paint(d) {
        const m = d.machines.find(m => m.name === name);
        document.title = "机器 · " + (m?.label || name);
        if (!m) return root.replaceChildren(back,empty("该机器已从配置中移除"));
        const r = m.resources || {}, cluster = m.scheduler === "slurm" || m.jobs;
        const info = [["上次读取时间",m.read ? full(m.read) : "暂无报告"],["运行中的任务",d.queue_ok ? m.running.length : null],["可用磁盘空间",m.free != null ? size(m.free) : null]];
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
        root.replaceChildren(back, ...(m.paused ? [notice(m.paused)] : []), ...(m.stale ? [notice("机器数据可能已过期。")] : []),
          section(m.label,facts(info),jump(taskList([],{machine:name}),"查看任务")), ...panels,
          d.queue_ok ? runningList(m.running,d.now,taskList(active,{machine:name})) : empty("无法获取运行中的任务"),
          workerPanel(m),section("运行环境",environments(m),jump(link("jobs",{type:"env_build",machine:name}),"构建历史 →")),
          section("机器动态",[jump(link("jobs",{machine:name}),"调度中心作业 →")," · ",jump(link("activity",{site:name}),"事件 →")]));
      },
    };
  }

  const empty = text => h("p", {class:"empty muted"}, text);
  function runningList(tasks, now, href) {
    const rows = [...tasks].sort((a,b) => compare(a.eta,b.eta));
    return h("section", {class:"panel running"},
      h("div", {class:"section-title"}, h("h2", null, "运行中的任务"), count(rows.length),jump(href,"查看全部")),
      rows.length ? h("div", {class:"run-list"},
        h("div", {class:"run-row headings"}, ["任务","机器","进度","阶段预计完成 ↓"].map(text => h("span", null,text))),
        rows.slice(0,12).map(t => h("div", {class:"run-row"}, identity(t), h("span", {class:"where"}, label(t.where) || "—"),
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

  function upNext(d, running) {
    const soon = [...running].filter(t=>t.eta>d.now).sort((a,b)=>a.eta-b.eta);
    return h("section",{class:"panel detail running"},
      h("div",{class:"section-title"},h("h2",null,"即将完成"),jump(taskList(active,{sort:"eta"}),"全部运行中任务 →")),
      soon.length ? soon.slice(0,3).map(t=>h("div",{class:"digest"},identity(t),eta(t,d.now))) :
      empty(running.length ? "暂无预计完成时间" : "暂无运行中的任务"));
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
        const n = totals(d), issues = attention(d,n), running = d.running || d.machines.flatMap(m => m.running);
        document.title = d.queue_ok ? "概览 · " + ((n.running || 0) + (n.overdue || 0)) + " 个任务运行中" : "队列不可用";
        const pulse = d.queue_ok ? [activityWindow(d,n),upNext(d,running)] : [empty("无法获取运行中的任务")];
        root.replaceChildren(...issues.slice(0, 2),
          issues.length > 2 ? h("details", {class:"alerts",open:root.querySelector(".alerts")?.open},
            h("summary",null,`另有 ${issues.length-2} 条提醒`), issues.slice(2)) : "",
          metrics(d,n,running),
          h("div", {class:"columns dashboard"},
            h("div", {class:"stack"},pulse,transfers),
            h("div", {class:"stack"},machines(d),d.queue_ok ? queueMix(d) : null)));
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
            ...(d.transfers.length ? d.transfers.slice(0,3).map(x => transfer(x, d, true)) : [empty("暂无正在进行的传输")]), ...backupStatus(d));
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
    ["key", "任务"], ["exp", "实验"], ["word", "状态"],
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
    const search = h("input", {type:"search", id:"search", placeholder:"搜索任务、实验或备注…", "aria-label":"筛选任务",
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
    const more = btn("more", "", () => { limit += PAGE; history.replaceState({limit}, ""); draw(); });
    const warning = h("div");
    const reset = btn("jump", "清除筛选", () => {
      f.q = f.machine = f.stage = f.period = f.sort = f.dir = search.value = "";
      words.clear();
      change();
    });
    const root = h("div", {class:"tasks"},warning, h("section", {class:"panel"},
      h("div", {class:"controls"}, presets,h("div", {class:"toolbar"}, h("label", {class:"search"}, icon("search"), search), filters),
        h("div", {class:"matches"},total,reset)), body, more));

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
          const hay = [t.key,t.exp,t.experiment_title,taskName(t),t.phase,t.step,stepName(t.step),t.title,label(place(t)),place(t),t.note,t.word,said(t.word)].join(" ").toLowerCase();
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
        dateField ? [heading(dateField,dateName),heading("nice","优先级")] :
          [heading("frac","进度"),heading("eta","阶段预计完成"),heading("rank","队列"),heading("nice","优先级")]);
      body.replaceChildren(headers,...rows.slice(0,limit).map(t=>h("div",{class:layout},
        h("div",{class:"info"},identity(t),t.note ? h("small",{class:"note",title:t.note},t.note) : null),
        state(t.word),h("span",{class:"where"},label(place(t)) || "—"),
        dateField ? dateCell(t) : [progress(t,doc.now),active.includes(t.word) ? eta(t,doc.now) : h("span",{class:"muted"},"—"),
          h("span",{class:"rank"},t.rank ? "#"+fmt(t.rank) : "—")],h("span",{class:"nice"},t.nice ?? "—"))));
      if (!rows.length) body.replaceChildren(empty(!doc.queue_ok ? "调度中心队列不可用，无法确认任务。" :
        doc.tasks.length ? "没有匹配的任务，请尝试清除筛选条件。" : "队列为空。"));
      more.hidden = rows.length <= limit;
      more.textContent = `再显示 ${Math.min(PAGE,rows.length-limit)} 个任务`;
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
        document.title = "任务";
        warning.replaceChildren(...(d.queue_ok ? [] : [notice("调度中心队列不可用，任务统计可能不完整。")]));
        draw();
      },
    };
  }

  // The shared API also serves the CLI. Only localize known scheduler messages.
  const reasons = {
    "the task specification is unavailable":"无法读取任务配置",
    "no executors configured":"未配置执行机器",
    "excluded by place":"不在指定的执行位置中",
    "unavailable this pass (unreachable or off)":"本轮无法连接或已关闭",
    "configured targets could not be resolved":"无法解析配置中的目标机器",
    "waiting for the previous copy to be fetched or removed":"等待上一份副本回传或移除",
    "cannot verify results on the store":"无法核实存储端的任务结果",
    "previous progress on the store":"存储端已有任务进度",
    "waiting for pending input transfers on this disk before reserving more space":"等待此磁盘上的输入传输完成后再预留空间",
    skipped:"已跳过", full:"槽位已满",
  };
  function placementReason(text) {
    if (!text) return text;
    if (text.startsWith("waiting for ") && text.includes(" steps done")) {
      return text.replace(/^waiting for (.+), whose step (\d+) failed \((\d+\/\d+) steps done; (.+)\)$/, "等待 $1，第 $2 步失败（已完成 $3 步，$4）")
        .replace(/^waiting for (.+) \((\d+\/\d+) steps done/, "等待 $1（已完成 $2 步")
        .replace("; none of its steps is in the hub queue", "，尚无步骤入队")
        .replace("; its last copy is not removed from the executor yet", "，执行端仍保留最后一份副本")
        .replace(/\)$/, "）");
    }
    return text.split("; ").map(part => {
      const [,prefix,reason] = /^((?:\S+: )*)(.*)$/.exec(part) || [];
      if (!reason) return part;
      return (prefix || "") + (reasons[reason] || reason
        .replace(/^cpus needs (.+) CPUs, only (.+)$/, "需要 $1 个 CPU，仅有 $2 个")
        .replace(/^mem needs (.+) MB memory, only (.+)$/, "需要 $1 MB 内存，仅有 $2 MB")
        .replace(/^gpu_mem needs (.+) GB GPU memory, only (.+)$/, "需要 $1 GB 显存，仅有 $2 GB")
        .replace(/^no (\S+) worker$/, "没有可用的 $1 工作进程")
        .replace(/^needs about (.+) h plus worker startup time, longer than one job may run on (.+) \((.+) h\)$/, "预计运行 $1 小时，计入启动时间后超过 $2 的作业时限（$3 小时）")
        .replace(/^matching (.+) workers drained \((.+)\)$/, "匹配的 $1 工作进程已停止接收任务（$2）")
        .replace(/^env (.+) failed to build here: (.+)$/, "环境 $1 构建失败（$2）")
        .replace(/^env (.+) needs a managed base (.+)$/, "环境 $1 依赖托管基础环境 $2")
        .replace(/^env (.+) needs base (.+) ready here$/, "环境 $1 依赖的基础环境 $2 尚未就绪")
        .replace(/^env (.+) not configured$/, "未配置环境 $1")
        .replace(/^env (.+) not ready$/, "环境 $1 未就绪")
        .replace(/^env (.+): (invalid spec or lock|unknown)$/, (_,env,state) => `环境 ${env}（${said(state)}）`)
        .replace(/^env (.+) (?:not built here yet, building it|being built here) \(taskq jobs\)$/, "正在构建环境 $1（taskq jobs）")
        .replace(/^cannot inventory workspace: (.+)$/, "无法读取工作区文件清单（$1）")
        .replace(/^waiting for (.+) to release the workspace (.+)$/, "等待 $1 释放工作区 $2")
        .replace(/^waiting for (.+) to release mount (.+)$/, "等待 $1 释放挂载目录 $2")
        .replace(/^no room \(after (.+) input and (.+) output, (.+) left, need to keep (.+)\)$/, "空间不足，输入占 $1，输出占 $2，剩余 $3，需保留 $4")
        .replace(/^no executor can take it \(its place and (.+) workers do not intersect\)$/, "指定位置没有 $1 工作进程")
        .replace(/^every executor it can go to \((.+)\) released and skipped it$/, "所有候选机器（$1）均已释放并跳过此任务")
        .replace(/^progress on (.+) conflicts with allowed destinations$/, "$1 上已有进度，但不在允许的执行位置中")
        .replace(/^planned for (.+)$/, (_,site) => "计划分配至 " + label(site)));
    }).join("；");
  }
  function guidance(text,key) {
    if (text.startsWith("nothing: it runs again")) return `任务会自动重试。要立即重试，请运行 taskq retry ${key}`;
    if (text.startsWith("fix the cause shown above")) return `修复上述问题后运行 taskq retry ${key}` +
      (text.includes("(or taskq move ") ? `，或运行 taskq move ${key} --to <executor>` : "");
    if (text.startsWith("its inputs are not there yet")) return `输入文件就绪后将自动启动。运行 taskq show ${key} --spec 查看所需文件。`;
    if (text.startsWith("the hub is not dispatching")) return "调度中心已暂停分发任务。运行 taskq queue 查看维护开关。";
    if (text.startsWith("every executor it can go to")) return `所有候选机器都无法执行此任务。运行 taskq show ${key} --spec 查看原因，修复后运行 taskq retry ${key}`;
    if (text.startsWith("taskq nice --nice <N>")) return `运行 taskq nice --nice <N> ${key}，调低 N 可提高任务优先级。`;
    if (text.startsWith("free disk space")) return "请在候选机器上释放磁盘空间。";
    return text;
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
    for (const [n,at] of Object.entries(why.retry_at || {})) rows.push(["自动重试 · " + label(n),at]);
    for (const [n,reason] of Object.entries(why.in_use || {})) rows.push(["暂留于 " + label(n),reason]);
    for (const s of why.switches || []) rows.push([[said(s.name),s.target,said(s.value)].filter(Boolean).join(" · "),s.why]);
    for (const i of why.intents || []) rows.push(["进行中 · " + said(i.kind) + " #" + i.id,i.note || i.key]);
    const parts = [section("调度详情",facts(rows))];
    if (why.ws) parts.push(section(stepTitle(why.ws.title) || "工作区",[facts([["工作区",why.ws.path]]),
      ...why.ws.cmds.map(cmd => h("pre",null,cmd))]));
    if (t?.word === "pending") {
      const reasons = p?.by_site || [];
      const summary = p ? p.why : "本次提交尚无分配记录";
      parts.push(section("上次分配",[summary === reasons.map(([n,r]) => n + ": " + r).join("; ") ? null :
        h("p",{class:"explanation"},placementReason(summary)),
        ...reasons.map(([n,reason]) => h("p",{class:"explanation"},h("strong",null,label(n)), " · ",placementReason(reason)))],h("small",null,p?.time)));
    }
    if (failure) parts.push(section("上次失败",[facts([["时间",failure.time],["机器",label(failure.machine)],["原因",failure.why || said(why.failure_class)]]),
      failure.lines?.length ? h("pre",null,failure.lines.slice(-8).join("\n")) : null]));
    const events = why.timeline || (why.events || []).map(message => ({message}));
    if (events.length) parts.push(section("近期事件",eventList([...events].reverse()),
      why.key ? jump(link("activity",{key:why.key}),"更多事件 →") : null));
    return parts;
  }

  function Task(params) {
    const key = params.get("key");
    const root = h("div", {class:"task"});
    const back = h("a", {class:"jump", href:S.previous || "#tasks", onclick:e => {
      if (S.previous && !e.metaKey && !e.ctrlKey && !e.shiftKey) { e.preventDefault(); history.back(); }
    }}, "← ", S.previous === "#" ? "概览" : S.previous?.startsWith("#machine") ? "机器" :
      S.previous?.startsWith("#job") ? "作业" :
      S.previous?.startsWith("#activity") ? "动态" : S.previous?.startsWith("#task?") ? "上一个任务" : "任务");
    return {
      root, need:() => ["task",{key}],
      paint(d) {
        const t = d.task, why = d.why || {};
        const planned=d.pipeline?.nodes.find(n=>n.key===key);
        const name = taskName(t || planned || {key});
        document.title = "任务 · " + name;
        const rows = name === key ? [] : [["任务标识", keyText(key)]];
        if (t) {
          if (t.where) rows.push(["机器", machineLink(t.where)]);
          if (t.exp) rows.push(["实验", h("a", {href:taskList([],{q:t.exp})},t.exp)]);
          const stage = t.phase || stepTitle(t.title) || stepName(t.step);
          if (stage && stage !== name) rows.push(["阶段", stage]);
          if (t.frac != null) rows.push(["进度",progress(t,d.now)]);
          if (t.total) rows.push(["已完成", `${t.epochs} / ${t.total}`]);
          if (t.eta > d.now) rows.push(["阶段预计完成时间",clock(h("span"),d.now,at => t.eta > at ? full(t.eta) : "—")]);
          if (t.since) rows.push(["开始运行时间", [time(t.since,d.now)," · ",elapsed(t.since,d.now)]]);
          if (t.last) rows.push(["最近进展", [time(t.last,d.now)," · ",elapsed(t.last,d.now,"前")]]);
          if (t.rank) rows.push(["排队位置","#" + fmt(t.rank)]);
          if (t.nice != null) rows.push(["优先级", t.nice]);
          if (t.note) rows.push(["备注",t.note]);
        }
        if (!t && planned) rows.push(["阶段",planned.title || stepName(planned.step)],["队列","未入队"]);
        if (!t?.where && planned?.last_site) rows.push(["上次执行机器",machineLink(planned.last_site)]);
        const hint=why.next && !(d.execution && /^taskq show .* --log$/.test(why.next)) ? guidance(why.next,key) : null;
        const expanded=root.querySelector("details[open]");
        if (t?.finished) rows.push(["完成时间",tinyTime(t.finished)]);
        root.replaceChildren(back,
          h("section", {class:"panel detail"}, h("div", {class:"section-title"}, h("h2", null, keyText(name)),state(planned?.word || t?.word || why.word),copyButton(key,"复制标识")),
            !d.queue_ok ? notice("调度中心队列不可用，详情可能不完整。") : null,
            rows.length ? facts(rows) : null,
            hint ? h("p",{class:"hint"},h("strong",null,"操作建议"),hint) : null),
          ...(d.pipeline ? [contextPanel(d,key)] : []),...executionPanels(d,key),...scheduling(why,t));
        if (expanded) root.querySelector("details")?.setAttribute("open","");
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

  function route(x, d, right) {
    const name = jobType(x);
    const site = x.to || x.channel;
    const direction = x.step === "relay_fetch" ? "来自 " : "→ ";
    return h("span", {class:"route"}, h("strong",null,name), site ? [" ",direction,d.labels[site] || site] : null,
      h("small",null,right));
  }

  function jobLog(id, log, active, record = id) {
    return h("div", {class:"job-log"},
      h("div", {class:"section-title"}, h("strong",null,"近期日志"), log ? copyButton(log,"复制日志","job-log:" + record) : null),
      log ? h("pre", {tabindex:0, "aria-label":"作业日志 #" + id}, log) :
        h("small",null,active ? "正在等待日志输出…" : "暂无日志输出"));
  }

  const transferColumns = ["来源 → 目标", "任务", "已传输 / 总量", "速度", "开始时间", "已用时间", "剩余时间"];
  const durationText = seconds => seconds < 60 ? Math.ceil(Math.max(0,seconds)) + " 秒" : span(seconds);

  function transferSummary(x, d, {wait, fraction, rate, finish, phase}) {
    const incoming = x.step === "relay_fetch";
    const site = x.channel || x.to;
    const machine = id => d.labels[id] || id || "—";
    const from = machine(x.source || (incoming ? site : d.hub));
    const to = machine(x.destination || (incoming ? d.hub : site));
    const key = x.key || (x.step === "backup" ? jobType(x) : x.name.replace(/^relay_(stage|fetch):/, ""));
    const parts = key.split("/");
    const short = parts.length > 2 ? parts.slice(-2).join("/") : key;
    const bytes = fraction == null ? null : x.total >= 1e9 ?
      (x.moved && x.moved < 1e7 ? "<0.01" : (x.moved/1e9).toFixed(2)) + " / " + (x.total/1e9).toFixed(2) + " GB" :
      size(x.moved) + " / " + size(x.total);
    const prefix = x.batches || x.step === "backup" ? `第 ${(x.batches || 0)+1} 批 · ` : "";
    const progress = wait ? (x.waiting === "foreground" ? "已暂停" : "等待中") :
      fraction != null ? [h("span", {class:"x-count"}, h("span",null,prefix + bytes), h("b",null,pct(fraction))),
        meter(fraction),phase ? h("span", {class:"muted"}, phase) : ""] : phase || "正在等待进度";
    const started = !wait && (x.phase === "finished" ? x.started : x.batch_started);
    const cells = [
      h("strong",null,from," → ",to),
      h("span",{class:"x-task", title:key},short),
      progress,
      rate != null ? size(rate) + "/s" : "—",
      started ? time(started,d.now) : "—",
      started ? clock(h("span"),d.now,at => durationText(at-started)) : "—",
      finish ? clock(h("span"),d.now,at => finish > at ? durationText(finish-at) : "—") : "—",
    ];
    return h("summary",{class:wait ? "x-grid x-wait" : "x-grid"},
      cells.map((value,i) => h("span",{class:"x-cell"},h("small",null,transferColumns[i]),value)),
      h("span",{class:"x-toggle","aria-hidden":"true"}));
  }

  const currentSample = (x, now) => x.clocked && Number.isFinite(x.last) && now - x.last <= 8 && x.last <= now + 2;

  function transfer(x, d, mini, expanded = false) {
    const fraction = x.phase !== "finished" && x.total > 0 && Number.isFinite(x.moved) && x.moved >= 0
      ? Math.min(1,x.moved/x.total) : null;
    const copying = x.phase === "copying";
    const current = !d.stale && currentSample(x,d.now);
    const phase = copying ? (!current ? "等待进度更新" : x.round ? "第 " + x.round + " 次重试" : "") :
      ({preparing:"准备中",verifying:"正在校验",finished:"本批已校验",failed:"本批失败",waiting:"等待中"})[x.phase] || "正在等待进度";
    const queued = d.transfers.filter(y => y.id !== x.id && y.channel && y.channel === x.channel && y.waiting === "transfer").length;
    // The channel is known for a tunnel wait, but parallel jobs on the same
    // machine do not identify a holder of a different staging/priority lock.
    const wait = x.waiting === "staging" ? "正在等待输入文件就绪" :
      x.waiting === "foreground" ? "已暂停，优先传输任务数据" : x.waiting === "transfer" ?
      "正在等待传输通道" + (x.channel ? " · " + (d.labels[x.channel] || x.channel) : "") : "";
    const rate = copying && current && !wait ? x.speed ?? x.average : null;
    const speed = rate != null ? size(rate) + "/s" : copying && current ? "测速中…" : "—";
    const finish = fraction != null && rate > 0 && x.total > x.moved ? x.last + (x.total-x.moved)/rate : null;
    const batchEta = at => {
      const left = finish - at;
      if (left <= 0) return phase || (x.moved >= x.total ? "等待本批校验" : "无法估算本批完成时间");
      return ["本批预计完成时间 ", time(finish,at), " · 剩余 " + durationText(left)];
    };
    const reading = [
      wait ? h("p",{class:"hint"},wait) : fraction != null ? [h("div", {class:"batch"}, `第 ${x.batches + 1} 批`, h("span",null,size(x.moved) + " / " + size(x.total)),
        h("b",null,pct(fraction))), meter(fraction)] : h("p",{class:"muted"},phase || "正在等待批次进度"),
      !wait && fraction != null ? h("small",{class:"batch-eta"},clock(h("span"),d.now,batchEta), queued ? " · " + queued + " 个等待中" : "") : null,
    ];
    const identity = {"data-job":x.id,"data-generation":generation(x,d)};
    if (mini) return h("a", {class:"transfer mini", href:"#transfers", ...identity},
      route(x,d,speed), reading, h("small",null,"累计传输 " + size(x.sent)));

    const details = [["累计传输",size(x.sent)],["已完成批次",x.batches],["当前速度",speed],
      ["本批平均速度",x.clocked && x.average != null ? size(x.average) + "/s" : "—"],
      ["作业开始时间",x.started ? time(x.started,d.now) : "—"],["上次读取时间",x.last ? x.clocked ? time(x.last,d.now) : "源端时间未验证" : "—"]];
    const row = h("details", {class:"transfer panel",open:expanded,...identity},
      transferSummary(x,d,{wait,fraction,rate,finish,phase}),
      h("div", {class:"x-detail"},
        route(x,d,x.record ? jump(jobLink(x),"作业 #"+x.id) : "作业 #" + x.id),
        h("p", {class:"muted"}, jobLabel(x)),
        x.key ? jump(taskLink(x.key),"查看任务 →") : null,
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
  const historyResult = x => x.state === "done" ? "已完成" : said(x.state) + (x.rc ? "（退出码 " + x.rc + "）" : "");
  const retainedHistory = (jobs, limit, open, d) => jobs.filter((x,i) => i < limit || open.has(generation(x,d)));

  function historyRow(x, d, expanded = false) {
    const duration = x.ended && x.started ? x.ended - x.started : null;
    const result = historyResult(x);
    const row = h("details", {open:expanded, "data-job":x.id,"data-generation":generation(x,d),"data-display":jobDisplay(x,d)},
      h("summary",null,
        h("span", {class:"info"}, route(x,d,"作业 #" + x.id), h("small",null,jobLabel(x))),
        h("span", {class:"result"}, h("strong",null,result),
          h("small",null,x.ended ? full(x.ended) : x.started ? "开始于 " + full(x.started) : "",
            duration != null ? " · " + durationText(duration) : "")),
        h("span", {class:"log-link"}, "日志")));
    const output = h("div");
    if (x.record) row.append(jump(jobLink(x),"查看作业 →"));
    row.append(output);
    async function load() {
      output.replaceChildren(h("small",null,"正在读取日志…"));
      try {
        const doc = await get("transfer_log", {job:x.id, ...(x.record ? {record:x.record} : {})});
        if (S.signedOut || !row.isConnected) return;
        if (doc.id !== x.id || x.record && doc.record !== x.record) {
          throw new Refused("not_found", "作业记录已更改，请刷新传输历史后再查看日志。");
        }
        output.replaceChildren(jobLog(x.id, doc.log, false, generation(x,d)));
        const log = output.querySelector("pre");
        if (log) log.scrollTop = log.scrollHeight;
      } catch (e) {
        if (!S.signedOut && row.isConnected) output.replaceChildren(notice(e.message,btn("secondary","重试",load)));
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
      history.replaceChildren(h("div", {class:"section-title"}, h("h2",null,"传输历史"), count(jobs.length)),
        ...(jobs.length ? visible.map(x => {
          const was = open.get(generation(x,d));
          return was?.dataset.display === jobDisplay(x,d) ? was : historyRow(x,d,Boolean(was));
        }) : [empty("暂无传输历史")]));
      if (visible.length < jobs.length) history.append(btn("more","加载更多",() => { limit += 50; showHistory(d); }));
    }
    return {
      root, need:() => ["transfers"],
      paint(d) {
        document.title = "传输";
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
        live.replaceChildren(...(rows.length ? [heading, ...rows] : [empty("暂无正在进行的传输")]));
        backups.hidden = !d.backups?.length;
        backups.replaceChildren(h("summary",null,"备份计划"), ...backupStatus(d));
        if (focused) rows.find(r => r.dataset.generation === focused)?.querySelector("summary").focus({preventScroll:true});
        for (const log of live.querySelectorAll("details[open] pre")) {
          const position = positions.get(log.closest("details").dataset.generation);
          if (!position) {
            log.scrollTop = log.scrollHeight;
            continue;
          }
          const lines = log.textContent.split("\n"), index = locateAnchor(lines,position.anchor);
          log.scrollTop = index < 0 ? 0 : lineTop(log,lines,index) + position.offset;
          if (index < 0) log.closest(".job-log").prepend(h("small",{class:"muted"},"较早的日志已超出预览范围。"));
        }
        showHistory(d);
      },
    };
  }

  const heading = (title, subtitle, action) => h("div",{class:"page-heading"},
    h("div",null,h("h1",null,title),subtitle ? h("p",{class:"muted"},subtitle) : null),action);
  const machineLink = name => name ? name===legend.hub ? label(name) : jump(link("machine",{name}),label(name)) : null;
  const jobLink = j => link("job",{job:j.id,record:j.record});
  const jobTypes = {relay_stage:"输入文件分发",relay_fetch:"结果回传",env_build:"环境构建",
    backup:"备份",relay_archive:"归档",relay_clean:"清理"};
  function jobLabel(j) {
    if (!j.label) return j.name;
    return j.label.replace(/^fetch of (.+) from (.+)$/, "从 $2 回传 $1")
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

  function listing(name, params, title, filters, items, matches, build, quickViews) {
    const values = Object.fromEntries(["q",...filters.map(x => x[0])].map(k => [k,params.get(k) || ""]));
    let doc, limit = 60;
    const search = h("input",{type:"search",placeholder:"搜索" + title + "…","aria-label":"筛选" + title,
      autocomplete:"off",value:values.q,oninput:() => change("q",search.value)});
    const selects = h("div",{class:"selects"});
    const summary = h("span",{class:"muted","aria-live":"polite"});
    const reset = btn("jump","清除筛选",() => {
      for (const k in values) values[k] = "";
      search.value = "";
      change("q","");
    });
    const rows = h("div"), warning = h("div");
    const more = btn("more","加载更多",()=>{ limit += 60; draw(); });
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
      summary.textContent = `匹配 ${fmt(selected.length)} / ${fmt(list.length)} 个${title}`;
      rows.replaceChildren(...(selected.length ? selected.slice(0,limit).map(x => build(x,doc)) :
        [empty(list.length ? "没有符合筛选条件的记录。" : "暂无" + title + "记录。")]));
      more.hidden = selected.length <= limit;
      more.textContent = `再显示 ${Math.min(60,selected.length-limit)} 条`;
    }
    return {root,need:() => [name],focus:()=>search.focus(),advance(now){ doc.now=now; },
      paint(d) {
        doc=d;
        document.title = title;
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
    if (!e) return [];
    const info=[["入队时间",tinyTime(e.added)],["设备",e.device?.toUpperCase()],["工作进程",e.worker],
      ["运行环境",e.environments?.join(", ") || "未指定"],["只读挂载",e.mounts?.ro?.length],["读写挂载",e.mounts?.rw?.length],
      ["资源",Object.entries(e.resources || {}).map(([k,v])=>(resourceNames[k] || k)+" "+v).join(" · ") || "默认"]];
    const panels=[];
    if (Object.keys(e.logs || {}).length) panels.push(section("工作进程最新输出",[
      e.clipped ? h("small",null,"仅显示部分内容") : null,
      Object.entries(e.logs).map(([name,lines])=>[h("small",null,name),h("pre",null,lines.join("\n"))])]));
    panels.push(section("执行详情",[facts(info),h("div",{class:"paths"},
      ["ro","rw"].flatMap(mode=>(e.mounts?.[mode] || []).map(m=>h("code",null,mode+"  "+m.source+" → "+m.target))),
      h("small",null,"只回传读写挂载中的改动。工作区内其他文件为临时文件。"),
      e.done?.length ? h("small",null,"完成标记 · "+[e.done].flat().join(", ")) : null)],
      e.environments?.length && d.task?.where ? jump(link("machine",{name:d.task.where}),"机器详情 →") : null));
    if (e.changes?.length) panels.push(section("任务历史",
      resourceTable(["记录时间","状态","机器"],e.changes.map(x=>[tinyTime(x.at),said(x.word),machineLink(x.site) || "—"])),
      h("small",null,"最近 32 次状态或机器变更")));
    panels.push(section("相关调度中心作业",d.jobs===null ? empty("无法获取作业记录") :
      d.jobs?.length ? [...d.jobs].reverse().map(j=>jobCard(j,d)) : empty("没有保留该任务的传输作业记录。"),
      jump(link("jobs",{q:key}),"搜索作业 →")));
    return panels;
  }

  function jobCard(j,d) {
    const duration = j.ended && j.started ? j.ended-j.started : null;
    return h("a",{href:jobLink(j),class:"catalog-row job-row"},
      h("div",null,h("strong",null,"#"+j.id+" · "+jobType(j)), h("small",null,keyText(j.key || j.envs?.join(", ") || jobLabel(j)))),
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
  function markJobView(nav, index) {
    Array.from(nav.children).forEach((a,i) => {
      if (i===index) a.setAttribute("aria-current","page");
      else a.removeAttribute("aria-current");
    });
  }
  function Jobs(params) {
    const executors = params.get("scope")==="executors";
    const quickViews = h("nav",{class:"presets","aria-label":"作业视图"},
      jump("#jobs","调度中心作业"),jump("#jobs?type=env_build","环境构建"),jump("#jobs?scope=executors","执行端作业"));
    if (executors) {
      const root=h("section",{class:"panel"}),rows=h("div");
      markJobView(quickViews,2);
      root.append(quickViews,rows);
      return {root,need:()=>["jobs"],paint(d){
        document.title="执行端作业";
        rows.replaceChildren(...(d.executors.length ? d.executors.map(x=>h("div",{class:"executor"},
          h("div",{class:"section-title"},machineLink(x.name),
            h("small",null,x.stale ? "数据已过期" : "上次读取时间 "+tinyTime(x.read))),
          x.scheduler==="slurm" || x.slurm ? slurmTable(x.slurm) : workerTable(x.workers))) : [empty("尚未配置执行端")]));
      }};
    }
    return listing("jobs",params,"调度中心作业",
      [["type","全部作业类型",xs=>optionsFor(xs,j=>j.step,k=>jobType({step:k}))],
       ["state","全部状态",xs=>optionsFor(xs,x=>x.state,said)],["machine","全部机器",xs=>optionsFor(xs,x=>x.to,label)]],
      d=>d.jobs,(j,f,q)=>(!f.state || j.state===f.state) && (!f.type || j.step===f.type) && (!f.machine || j.to===f.machine) &&
        includesAll(q,"#"+j.id,j.name,j.label,j.key,j.envs,j.step,jobType(j),j.state,said(j.state),label(j.to)),jobCard,quickViews);
  }
  function Job(params) {
    const root=h("div",{class:"stack narrow"}),job=params.get("job"),record=params.get("record");
    const back=jump("#jobs","← 作业");
    return {root,need:()=>["job",{job,record}],paint(d){
      const j=d.job;
      document.title="作业 #"+j.id;
      const was=root.querySelector("pre");
      const top=was && was.scrollTop + was.clientHeight < was.scrollHeight-1 ? was.scrollTop : null;
      const rows=[["状态",j.state==="running" ? "运行中" : historyResult(j)],["机器",machineLink(j.to)],["退出码",j.rc],
        ["开始时间",tinyTime(j.started)],["结束时间",tinyTime(j.ended)],["耗时",j.ended ? (j.ended-j.started)+" 秒" :
          j.state==="running" ? elapsed(j.started,d.now) : null]];
      if (j.key) rows.push(["任务",taskRef(j.key)]);
      if (j.step==="env_build") rows.push(["构建请求",j.envs.join(", ") || "所有待构建的环境"]);
      root.replaceChildren(back,heading("作业 #"+j.id+" · "+jobType(j),jobLabel(j)),
        section("调度中心作业",facts(rows),j.step==="env_build" ? jump(link("machine",{name:j.to}),"机器详情 →") : jump("#transfers","传输 →")),
        section("输出",jobLog(j.id,d.log,j.state==="running" && d.log!==null,record),h("small",null,"最近 50 行，最多 16 KiB")));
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
    const query=Object.fromEntries([...params].filter(([k,v])=>["source","site","key"].includes(k) && v));
    const set = k => v => { location.hash=link("activity",{...query,[k]:v}); };
    return {root,need:()=>["activity",query],paint(d){
      document.title="动态";
      const issues=d.problems.map(p=>h("div",{class:"issue"},h("strong",null,p.id),h("small",null,
        [p.active ? "未解决" : "已记录",said(p.level),p.since ? "开始于 "+full(p.since) : ""].filter(Boolean).join(" · ")),h("p",null,alertText(p.text))));
      const ops=d.intents.map(i=>h("div",{class:"issue"},h("strong",null,said(i.kind)+" #"+i.id+" "),taskRef(i.key),
        h("p",null,i.note),h("small",null,tinyTime(i.t)," · ",i.by,i.deadline ? " · 截止时间 "+full(i.deadline) : "")));
      const controls=d.switches.map(x=>h("div",{class:"issue"},h("strong",null,[said(x.name),x.target,said(x.value)].filter(Boolean).join(" · ")),
        h("p",null,x.why),h("small",null,"开始于 "+tinyTime(x.t),x.until ? " · 结束于 "+full(x.until) : " · 长期有效",x.by ? " · "+x.by : "")));
      const select=(k,text,opts)=>choice(text,[["",text],...opts],query[k] || "",set(k));
      const filters=h("div",{class:"selects"},select("source","全部来源",d.sources.map(x=>[x,said(x)])),
        select("site","全部机器",Object.keys(d.labels).map(k=>[k,label(k)])),Object.keys(query).length ? jump("#activity","清除筛选") : null);
      root.replaceChildren(
        h("div",{class:"split"},section("调度",[
          h("p",null,"阶段自动调度 · ",h("strong",null,d.automatic ? "开启" : "关闭")),
          controls.length ? controls : empty("当前未设置队列、暂停或停止接收新任务的开关"),
          h("h3",null,"待处理操作"),ops.length ? ops : empty("没有待处理的迁移或移除操作")]),
          section("问题",issues.length ? issues : empty("暂无问题记录"),count(issues.length))),
        section("近期事件",[query.key ? taskRef(query.key) : null,
          d.events.length ? eventList(d.events) : empty("没有匹配的事件")],filters));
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
      .replace(/^dropped the task and results for (.+) on (.+)$/, "已从 $2 移除任务 $1 及其结果")
      .replace(/^(.+): (waiting for .+); not sent$/, (_,key,reason) => `${key} 尚未分发，${placementReason(reason)}`);
  }
  function eventList(events) {
    return h("ol",{class:"timeline"},events.map(e=>h("li",null,
      h("div",null,h("strong",null,[said(e.source),said(e.kind),label(e.site)].filter(Boolean).join(" · ")),
        e.at ? h("small",null,tinyTime(e.at)) : null),
      h("div",null,e.key ? taskRef(e.key) : null,h("p",null,eventText(e))))));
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
      overview: ["machines", "steps", "attention"], machine: ["machines"],
      tasks: ["tasks"], transfers: ["transfers"], machines:["machines"],
      jobs:["jobs","executors"], activity:["events","problems","intents","switches"],
    };
    if (!Number.isFinite(d.now) || !(arrays[view.name] || []).every(k => Array.isArray(d[k]))
        || (view.name === "task" && !(d.task?.key || (d.task === null && d.why && typeof d.why === "object")))) {
      throw new Refused("document", "无法显示调度中心的响应");
    }
    // Only advance the reading and global legend after a successful draw.
    const now = d.now + d.age, before = {...legend}, title = document.title;
    try {
      learn(d);
      view.paint({...d, now});
    } catch (e) {
      Object.assign(legend, before);
      document.title = title;
      const err = new Refused("document", "无法显示调度中心的响应");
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
      const on = a.dataset.view === ({machine:"machines",task:"tasks",job:"jobs"}[name] || name);
      on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
    }
    const view = $("view");
    view.replaceChildren(S.view.root);

    const id = docId(S.view.need());
    let had = S.docs[id];
    document.title = {overview:"概览",tasks:"任务",task:"任务详情",jobs:"作业",job:"作业详情",
      machines:"机器",machine:"机器详情",transfers:"传输",activity:"动态"}[name];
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
      const changed = !d[VALIDATED] || view.stale !== d.stale ||
        (view.name === "transfers" && !d.stale && d.transfers.some(x =>
          x.phase === "copying" && currentSample(x,now) !== currentSample(x,d.now + S.docs[id].age)));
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
  window.addEventListener("hashchange", e => {
    if (S.signedOut) return;
    const old = new URL(e.oldURL).hash;
    S.scroll[old] = window.scrollY;
    if (where()[0] === "task") S.previous = old || "#";
    if (where()[0] === "machine") S.machineBack = old === "" || old === "#" ? "#" : "#machines";
    go();
  });
  go();
})();
