# 调度与 Worker 整改的切换说明

这份说明讲怎样把生产 Hub 和所有执行器，一次切到这个分支的代码上。生产版的 Hub 数据库是第 15 版，新代码要求第 17 版；`proto.FORMAT` 两边都是 7，所以执行器根目录不需要重新盖章。新旧混跑会出问题（见第 6 节），所以 Hub 和所有执行器的包要在同一个窗口里一起切换，切换时 `taskq hub run` 停着。

下文说"旧版"，指生产版的命令，在 Hub 容器里运行；"新版"指本分支，从一个容器看得见的新版检出目录运行（例如 `docker exec <容器> <检出目录>/bin/taskq ...`）。顺序是：清点 → 处理旧字段 → 用旧版支持的开关收住新分配 → 停写、快照、切换、迁移 → 验证；任何一步碰到停止条件就停下来。

## 0. 前提

- 本分支要先合并生产 `main` 上多出来的那一个提交（常驻 GPU 判空闲的规则），然后在合并后的代码上跑完整测试和 CI。
- 推送到 `main` 就等于上线。所以推送必须放在第 4 步里、Hub 已经停下之后，不能提前。
- 窗口期间不要有人提交或修改任务（`submit`、`move`、`rm`、`nice`、`stop`）。

## 1. 只读清点

目的：记下每台机器的真实状态。读不到、过期了或被过滤掉的数据，一律记为"未知"，绝不当成 0 或"空"。下面这些全是只读命令，结果都存成文件，切换后拿来对照。

旧版命令：

- `taskq status --all --json`：每个任务的状态、所在机器、进度、优先级（nice）。
- `taskq switches --json`：当前的排空、暂停和队列开关。旧版暂停只有 `on` 这一个值。
- `taskq site status <机器>`（每台都做）：代码版本、容量、Worker 情况。没有返回或报错的，记为未知。
- `taskq jobs <机器>`（常驻执行器）和 `taskq jobs --all`（Hub 作业）。
- `taskq intents --all --json`：进行中和失败的定向迁移、删除。
- `taskq problems --all --json` 和 `taskq plan`：现有问题，以及下一轮会做什么。
- `taskq hub get summary`：累计完成数和 GPU 小时（来自事件记录），切换后对照。
- `taskq path db`：数据库路径，下面的脚本要用。

新版命令：`taskq self migrate`（不加 `--apply`）。它以只读方式打开数据库，逐台读取执行器根目录的格式。读不到的机器会列为问题，不会当成没问题。它会列出待做的升级步骤，但只试跑第一步（第 16 版）。所以第 17 版要转换的暂停行，只能靠旧版的 `taskq switches --json` 和下面的脚本来看。

新版目标代码读不了第 15 版的数据库（只读连接直接返回空），所以下面的清点脚本直接读库。先用 `sqlite3 <库> ".backup <副本>"` 拷一份，再对副本运行 `python3 -I inv.py <新版检出目录> <副本>`。它逐行输出 JSON：

- `placed`：执行器上的拷贝在冻结定义里带着旧字段。这种拷贝会让第 16 版迁移拒绝执行。
- `task`：Hub 任务带着真正起作用的旧约束。值为空或 `false` 的不算，因为旧代码会给每个任务都写上空值。每条都附带有没有 claim、在哪些机器上有放置记录、带哪些 mark。
- `plan`：冻结的工作区计划里带旧约束的步骤。
- `pause`：每一行暂停记录。

```python
import json, sqlite3, sys
sys.path.insert(0, sys.argv[1] + "/queue")
import frozen, proto
db = sqlite3.connect(f"file:{sys.argv[2]}?mode=ro", uri=True)
def live(s):
    if not isinstance(s, dict):
        return {}
    out = {k: s[k] for k in ("place", "hours", "resume", "resumable") if s.get(k) not in (None, False, "", [], {})}
    for d in (s, s.get("params")):
        if isinstance(d, dict) and isinstance(d.get("res"), dict) and d["res"].get("cpus") is not None:
            out["res.cpus"] = d["res"]["cpus"]
    if isinstance(s.get("params"), dict) and s["params"].get("place") not in (None, "", []):
        out["params.place"] = s["params"]["place"]
    return out
claimed = {k for k, in db.execute("SELECT key FROM claim")}
placed = {}
for site, key, raw in db.execute("SELECT site,key,body FROM placed"):
    placed.setdefault(key, []).append(site)
    f = json.loads(raw).get("frozen") or {}
    for x in ("store", "worker"):
        if live(f.get(x)):
            print(json.dumps(dict(kind="placed", key=key, site=site, copy=x, fields=live(f.get(x))), ensure_ascii=False, default=str))
marks = {}
for kind, key in db.execute("SELECT kind,key FROM mark"):
    marks.setdefault(key, []).append(kind)
for key, params, raw in db.execute("SELECT key,params,spec FROM task"):
    t = dict(key=key, recipe=proto.WS_RECIPE, exp=None, params=json.loads(params))
    s = None if raw is None else frozen.unpack_task(t, json.loads(raw))
    f = live(t["params"]) | live(s)
    if f:
        print(json.dumps(dict(kind="task", key=key, fields=f, claimed=key in claimed, placed=placed.get(key, []), marks=sorted(marks.get(key, []))), ensure_ascii=False, default=str))
for k, in db.execute("SELECT k FROM meta"):
    if frozen.is_plan(k):
        v, = db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        for i, step in enumerate(frozen.unpack_plan(json.loads(v) or {"steps": []}).get("steps") or []):
            if live(step):
                print(json.dumps(dict(kind="plan", plan=k, step=i, fields=live(step)), ensure_ascii=False, default=str))
for target, value, t, until, why in db.execute("SELECT target,value,t,until,why FROM switch WHERE name='pause'"):
    print(json.dumps(dict(kind="pause", target=target, value=value, t=t, until=until, why=why), ensure_ascii=False))
```

（这个脚本在一个按第 15 版表结构造的测试库上跑过：带旧字段的放置记录、带 `place` 和 `res.cpus` 的任务和计划、只有空值的任务、暂停行，都按预期列出或略过。）

## 2. 旧字段和被冻结的放置

第 16 版迁移会从 Hub 任务和冻结计划里删掉 `place`、`hours`、`resume`、`resumable` 和 `res.cpus`，而且只报一个数字。可是旧代码还在执行这些约束：`place` 和 `hours` 限制去哪台机器、什么时间跑，`res.cpus` 限制 CPU。删掉以后，这些任务就可以去任何机器。

- **未完成且带约束的任务**（脚本的 `task` 行；完成与否用旧版 `taskq show <key>` 确认）：单独列出来，和纯归档分开。处理方法任选一种，但不能悄悄放宽：
  - 在旧版里先 `taskq stop` 停住，切换后用 `taskq move <key> --to <机器>` 指定机器；
  - 或者让它在旧版下跑完；
  - 或者由负责人确认可以放宽。
  `hours`（时间窗）在新版里没有对应的任务级写法，只能用执行器的工作时间或排空来表达。
- **已完成或归档的任务**：删掉旧字段不影响任何调度，只记一下数字。
- **带旧字段的放置拷贝**（`placed` 行）：第 16 版遇到它们会整步拒绝，什么都不改，并列出 `cannot apply yet`。必须在旧 Hub 还在跑的时候让它们跑完、回传完，或者用旧版移回 Hub。Hub 停了就不会再回传任何东西，所以不能先停 Hub 再等它们。

## 3. 用旧版真正支持的开关收住新分配

- **禁止用旧版的 `taskq pause`。** 旧版暂停会把执行器上每个已领的任务直接交回 Hub，让它到别处从头再跑，而原来那份拷贝可能还在跑，于是出现两个写者，暂停的机器也不再被联系。
- **`taskq queue off` 不行。** 新旧两版都是这样：队列关闭时，`relay.plan` 不安排任何任务动作（回传、停止、删除、失败日志、重试都没有），但 drain 和暂停仍会推送，硬 drain 仍会停掉常驻 Worker，`assign` 提前返回，所以也不处理滞留任务；但 Worker 和 Slurm 作业仍然会为已经在执行器上的任务启动。也就是说，它冻住了收尾，却没冻住执行。
- **该用的是对每台执行器 `taskq drain <机器> --soft --why 切换`，队列保持开着。** 旧版里这样做的效果：
  - 不再向它发任务（`Site.drained`）；
  - 不再启动新 Worker 或新作业（`resident.plan` / `slurm.plan`）；
  - Worker 不再领任务（`drain.admit`），手上没任务就退出；
  - 在跑的任务正常跑完，回传和清理照常进行。
  不设结束时间的话，旧版会在 `STRANDED_WAIT` 之后把空闲、没开始的任务撤回 Hub。这无害，因为没有别的机器能接。
- **旧版已有的暂停**（脚本的 `pause` 行，值是 `on`）：任务当初已经交回 Hub，原来的拷贝可能还在被暂停的机器上跑，而 Hub 可能已经把同一个任务派到了别处。每个这样的任务都要先确认谁是唯一的写者（看双方日志是否还在推进），停掉多余的那份。迁移后这些暂停变成 `kept`：不联系、不拉回。等清除或者重新发起暂停时，新版会把 Hub 没有 claim 的那份拷贝当作 orphan 停止、清理。
- 等待的目标是：每台执行器 `taskq site status` 显示没有在跑的任务、没有 Worker，`taskq jobs` 里没有在跑的回传或发送，`taskq self migrate` 不再列出 `cannot apply yet`。这时 Hub 还在跑，读数是新鲜的。

## 4. 停写 → 快照 → 切换 → 迁移

1. **停止写入。** `HUB_IDLE=1 docker compose up -d`（见 `deploy/hub/README.md`）。这样容器起来但不跑 `taskq hub run`：没有轮次、没有作业、没有时钟、没有文件服务。执行器上的 agent 调不通 Hub，没有关系。
2. **快照。** 把数据库连同 `format` 戳拷一份到 Hub 状态目录之外（`sqlite3 <库> ".backup <文件>"`，再做一次 `PRAGMA quick_check`）。`--apply` 自己还会在 `<state>/snapshots/` 下再存一份。
3. **切换代码。** 推送合并后的 `main`，然后在容器里运行 `taskq self update`（因为 `hub run` 停着，不会自己更新），再用 `taskq self version` 确认版本。
4. **迁移。** 先跑 `taskq self migrate` 看清单（应该是第 16、17 版，没有 `cannot apply yet`，每台执行器格式都是 7），再跑 `taskq self migrate --apply`。它会拿到轮次锁、存快照，并在一个事务里完成两步升级。
5. **切换包。** 对每台执行器运行 `taskq site bundle <机器>`，然后看 `taskq site status <机器>` 的代码那一行是不是新包。这些执行器都已经排空、没有 Worker，所以切换不会碰到交接。
6. **验证**（新版只读命令，和第 1 步存下的文件对照）：
   - 身份和优先级：`taskq status --all --json` 里的任务键、nice 和状态，跟之前一一对应。
   - 统计：`taskq hub get summary` 的累计完成数和 GPU 小时不变。GPU 使用记录在各执行器的状态目录里，迁移不动它们。
   - 放置和回执：`taskq status --all` 里放置记录还在，`taskq intents --all --json` 跟之前一致。
   - 开关：`taskq switches --json` 里的排空原样保留；原来值为 `on` 的暂停现在是 `kept`。
   - 第 2 步列出的任务已按决定处理。
   - `taskq plan` 不报格式问题，计划的动作在预期之内。
7. **启动并观察第一次派发。** `docker compose up -d`，然后 `taskq hub poke --wait`。先只对一台执行器 `taskq drain <机器> --clear`，看它启动 Worker，领到任务（领取回复是一行 JSON），心跳正常，跑完能回传。没问题再逐台清除排空，并对每个 `kept` 暂停决定是 `taskq pause <机器>` 重新发起还是 `--clear` 清除。建议重新发起，这样任务会走新的逐个回收流程。

## 5. 停止条件和回滚

**遇到下面任何一条就停，不要继续往下：**

- 第 1 步有机器状态未知，或者 `self migrate` 报某台根目录读不到、格式不对。
- 带约束的未完成任务还没有决定怎么处理。
- 还有 `placed` 行，或者还有 `cannot apply yet`。
- 旧暂停的任务还没确认唯一写者。
- 排空以后仍有任务在跑、有回传在进行。
- 快照的 `quick_check` 没通过。
- 迁移后第 6 步任何一项对不上。
- 第一次派发出现拒领（`limits` / `unproven` 跟预期不符）、令牌被拒（退出码 3）、Worker 保持（`gate`、`site:<机器>:held:<worker>`）或 `stopping` 问题。

**怎么回滚，取决于走到了哪一步：**

- **在 `--apply` 之前：** 只要在 `main` 上推送一个还原提交（不能强推），再在容器里 `taskq self update`；数据库没动过。
- **在 `--apply` 之后、启动 Hub 之前：** 用快照恢复第 15 版的库（旧代码打开第 17 版的库会报"newer than this code's"并拒绝），再同样用还原提交把代码退回，并对已切换的执行器运行旧版 `taskq site bundle <机器>`。这时新版没有派发过任务，执行器上不会有新式的预留。
- **在 Hub 已经启动之后：** 新版可能已经对外写过东西：发送了任务、写了带随机数的完成预留、回传、删除了 orphan 拷贝、重新发起了暂停。恢复旧库之前必须先停下 Hub，用 `taskq events --since <启动时间>` 把这些动作逐条核对，让新版派出去的任务跑完或者撤回。否则旧库不认识这些 claim，又会造成两个写者。

注意：执行器退回旧包后，旧的 `site_ops` 会拒绝覆盖带随机数的预留（`invalid completion reservation`，保留拷贝供检查），直到那份预留被清掉为止。倒切回 v1 启动器只会在 Worker 空闲时发生；有任务在跑时 Worker 会守在当前包上。

## 6. 新旧混跑时会看到什么（核对过代码）

| 改动 | 旧版或混跑时的表现 |
|---|---|
| `worker beat`、`release`、`missing` 不带令牌时退出码 3，什么都不改 | 从不带令牌的旧交接接过来的运行无法续租：Worker 以 `lease-unconfirmed` 停止它，不释放，claim 到期 |
| `worker next` 证明不了 `--mem-mb` / `--gpu-mem` 就不领有对应要求的任务（`unproven`） | 读不到自身限额的 Worker 不领要求内存的任务，任务等待能证明的 Worker；同一个包里新旧不会混用 |
| status 新增 `cards` 字段 | 新 Hub 读旧包的 status 时卡显存未知，仍把这台机器当候选，可能把大显存任务放到小卡机器上，那里没人领，任务一直等 |
| 暂停值 `stopped`、`kept` | 旧版 Hub 不认识这些值，读不出任何开关，按开关不可读处理（失败即关闭），所以回滚必须同时恢复库 |
| 一个 Worker 只有一个排空，取最严格的（`proto.strictest_drain`） | 旧包取找到的第一个排空，Worker 自己的软排空会盖住暂停的整机强制排空 |
| JSON 新增字段：机器 API 的 `pause`、`switches --json` 的 `state`、`cards`、拒领原因 `unproven`，使用报告的 `cleaning`、`gate`、`scanned`、`stopping_since`、`held_since` | 只增不删，旧读者忽略；旧 Worker 的报告里这些字段显示为未知（API 里是 `null`），也不会触发 `stopping` 问题 |
| `collect --json` 输出版本 2（去掉 `resume`、`resumable`） | 新 Hub 读旧包的版本 1 输出，结果和版本 2 一样（`test_compat.py`） |
| Worker 用 `--token -` 从标准输入传令牌 | 同一个包内无影响；新的 `taskq.py` 仍接受旧 Worker 的 `--token T` |
| `next` 输出一行 JSON | 无影响：Worker 只调用自己包里的 `taskq.py`，切换不会发生在 `next` 子进程运行期间；冻结的是参数和退出码 |
| 交接先校验再切换 | 来自生产版的交接可以接受；来自比生产版更旧的包（没有 `session_start`）的交接会被拒绝：新 Worker 不接管、不领任务、直接退出，原训练被停止，claim 在 `STALE_BEAT` 后到期，任务到别处从检查点继续 |
| 新包检查失败时 Worker 保持 | 执行器上的包坏了，就停止领新任务，直到 `current` 指向一个可用的包；`gate` 写明原因，没有任务在跑的 Worker 会退出 |
| 完成预留带随机数 | 旧包启动的任务用自己的旧 `spec.py` 收尾，新 `site_ops` 接受空预留；只有执行器退回旧包时才会被拒（见第 5 节） |
| Worker 关闭时要等每个会话都确认清空 | 训练不理会 TERM 和 KILL 时 Worker 会一直心跳等待，Slurm 作业只能等到时限才结束 |
| 定向迁移只去报告支持 `first` 的执行器 | 还在旧包上的执行器不会被选为定向迁移的目标 |
| 第 3、4 批（撤回身份、空位、预测） | 只在 Hub 内部；没有任何执行器协议改动 |
