# 调度与 Worker 整改交接

这一页说明调度和 Worker 整改的结果：每一批改了什么，删了什么，保留了哪些特例和原因，还有哪些地方没有真机就无法验证。逐个调用点的对照见 `SCHEDULER_WORKER_CALLSITES.md`，上线步骤见 `SCHEDULER_WORKER_CUTOVER.md`。这个分支比生产版多出的不只是这七批：前一轮的定向迁移（`taskq move --to`）、拿掉 `place`/`hours`/`resume`/`resumable`/`res.cpus`（Hub 库第 16 版）、`collect --json` 输出版本升为 2 也都还没上线，所以要一起切换。

## 每批改了什么

- **第 0 批：先把问题固定下来。** 先为已知的错误行为写回归检查，再列出所有调用点的对照表。每个检查记下旧版的错误值；修好以后，它就换成普通断言。
- **第 1 批：暂停。**
  - 删掉了"暂停后立刻把任务交回 Hub"这条路径（1A）。
  - 暂停改成一个请求，先是"暂停中"，所有任务都回来以后变成"已暂停"（1B）。暂停中的机器会被整机强制排空，Worker 立刻停。
  - 任务只走 `relay.stranded` 这一条路逐个回来（1C）。没开始或没发布的直接撤回；做了一半的先暂扣，把已有进度部分回传到 Store，再放回 Hub。
  - 能保住的只有 `rw` 挂载里已经写到盘上的文件和日志。内存里的状态会丢，命令要从自己的检查点继续。
- **第 2 批：租约和资源。**
  - 租约：每次 `beat`、`release`、`missing` 都必须带本次租约的令牌，令牌走标准输入（`--token -`）。没带或带错，退出码 3，什么都不改。
  - 资源：全部走一个比较函数 `spec.compare`，结果分三种：满足、不足、未证实。Hub 只排除已证实不足的机器；Worker 只领能逐项证明满足的任务，证明不了的叫"未证实"，任务继续等。
  - 每次 status 都带上卡的显存总量 `cards`。RAM 在每次领取时重新读。CPU 任务要求显存的，提交时就拒绝。
- **第 3 批：调度判断只做一次。**
  - 3A：每轮只读一次工作区事实。依赖和写保护先于容量判断。独占使用按优先级分配。
  - 3B：每个候选先做一次只读试算，再执行一次。一个移动只占一份承诺的拷贝。撤回和暂扣都用拷贝自己的令牌识别。
- **第 4 批：一组事实算三样东西。** Worker 要启动多少、可接新任务的位、预计完成时间，都来自同一个投影（`refill.openings`）。
  - 已排空但还活着的 Worker 不再算空位。
  - 有结束时间的排空从结束时刻开始算；没有结束时间的排空，以及任何状态的暂停，都永远不按时钟算作开放。
- **第 5 批：一次领取只对应一份 Run。**
  - 一次领取对应一份 Run，只有一条停止路径，只结算一次。一个任务卡住不会耽误其他任务的心跳。
  - 停止时先发 TERM，过了期限再发 KILL。会话没确认清空之前，Worker 不退出。
  - 完成预留里写一个随机数，结束标记必须带上同一个数，防止别次启动误写。
  - 停止超过 `GIVEUP` 会报 `site:<机器>:stopping:<worker>`。
- **第 6 批：交接和上报。**
  - 交接：先完整校验交接数据和进程身份，再切换。`--probe` 只做干读。任何一项检查失败，Worker 都保持原样不领新任务；没有任务在跑的就直接退出；有任务在跑并且保持超过 `ERR_MAX` 的报 `site:<机器>:held:<worker>`。
  - 占用：只有一个口径（`Worker.occupancy`：保持、清理、收尾），当前为什么不领任务也只有一个原因（`Worker.gate`）。使用报告增加了 `cleaning`、`gate`、`scanned`、`stopping_since`、`held_since`。
  - 回复：`taskq worker next` 改为输出一行 JSON（`key`、`token`、`spec`）。
- **第 7 批：显示只读 Hub 的结论，加双站测试。**
  - 哪个排空生效只由 `proto.applied_drain` 决定；机器状态（`summary.machine_state`）、在跑数、可接数、容量、要不要人看、每张卡的状态、预计完成的状态都由 Hub 算好，命令行和网页只显示。Worker 自己上报是否在领取以及原因。
  - 新增 `sites/test_two_site.py`：真实 Hub、Store、两台常驻执行器，覆盖暂停全流程和各类故障注入（过期报告、回执丢失、控制写失败、暂停中的 rm/move/同名提交/换包、GPU 时段排空、换进程的 Hub 轮次）。
  - 新增 `sites/test_cutover.py`：生产版 Hub、Store 和一个正在跑任务的 Worker，不排空直接切到本分支（迁移、换包、交接），任务跑完回传，无失败。
  - README、queue/README、命令帮助和技能文档按代码重写，并写了这两份说明。

## 删掉的东西

- 暂停时直接交回任务、以及只在 Hub 端交回的那条路径。
- 不带令牌就能续租或释放的路径；"同名本地 Worker 不用令牌也算持有者"的规则。
- `spec.fits`：它遇到未知数值就不检查。启动时只读一次 RAM 的做法。读取失败时沿用旧的卡显存总量。
- 各执行器类型自己计算空位的 `idle`，以及"空位 = 启用的 Worker 减去在跑的任务"这条算法。预测里给在跑任务额外加的位。
- `Worker.terminate` 及其阻塞等待；停止时放弃等待的那条分支；`watch_runs` 里的 KILL；领取和启动里直接写回的 release。
- 交接接受旧格式的补放（`adopt_exits`、`pending_*` 重放）；猜测会话编号；`Worker.selftest`；对没有启动器标记的目标仍然切换。
- 三行 `next` 回复及其 `shlex` 解析；通过标准输入传参数列表的写法；切换失败后的退避重试（它会一边退避一边继续领任务）。
- 网页和命令行各自推算机器状态、空闲、卡状态、传输状态的代码；`switches.drain_rows`。
- 文档里过时的说法：暂停立刻断联、暂停的任务到别处从头跑、暂停前要手动排空、`--abandon`、直接交回、三行回复、旧的空位算法。

## 保留的特例和原因

- **`proto.FORMAT` 仍是 7。** 这次只改 Hub 数据库（第 15 版升到第 17 版）。要是提升 FORMAT，每台执行器都会拒绝工作，直到重新盖章。
- **交接线格式仍是第 1 版。** 生产版发送的交接能被接受，由 `test_compat.py` 固定。别名 `zomb`、`stalled` 只在交接代码里保留，到下次升版本时去掉。
- **新的 `taskq.py` 仍接受命令行上的 `--token T`。** 这是旧 Worker 的写法；新 Worker 用标准输入传。去掉的条件：所有执行器上都没有比本分支更旧的包在跑 Worker（`taskq site status` 每台的代码一行都是本分支或更新，且没有还留在旧包上的 Worker 作业）。
- **新的 `site_ops` 接受旧包留下的空预留。** 旧包启动的任务用旧的 `spec.py` 收尾，不受新规则影响。去掉的条件：同上，且所有执行器上都没有旧包启动、还没回传的任务（各执行器队列里没有不带随机数的预留）。
- **交接接受有会话编号、没有会话启动时间的运行。** 生产版只在第一次读到会话首进程时记下启动时间；这种会话算未核实，编号被别的进程占用就丢弃，不发信号。去掉的条件：同第一条，生产版的 Worker 都已换包退出。
- **`consume.py --selftest` 命令保留。** 新包的 `worker_start.sh --probe` 已不再调用它（只做一次交接预读和导入检查），但启动器只有第 1 版标记的生产版 Worker 切换时只会跑它。去掉的条件：同第一条。
- **迁移 16 放行只带空值废弃字段的分配。** 线上有分配和 Hub 任务带着值为空的 `place`/`hours`/`resume`/`resumable`；它们不约束任何东西，原样保留，因为分配身份和重发时的逐字比对都依赖原文。
- **迁移过来的暂停（`kept`）。** 旧暂停已把任务交回 Hub 并停止联系；kept 只保留'不联系'，不再拉回，直到有人重新发起暂停或清除。它不会自动变成新的暂停，因为任务已经交回，再拉一次可能出现两个写者。
- **自动软排空（`DRAIN_BY`）下，Worker 按自己的空闲规则退出。** 这样刚启动的作业不会立刻让出位置。

## 复审材料

在仓库根目录运行，覆盖全部用例、双站测试、切换演练、兼容和迁移：

```bash
bin/taskq self test -j 8 queue/test_relay.py queue/test_switches.py queue/test_taskq.py queue/test_worker_resources.py \
  monitor/test_summary.py sites/test_adapters.py queue/test_worker_demand.py queue/test_worker_process.py \
  queue/test_worker_code.sh queue/test_worker_usage.py queue/test_worker_run.py queue/test_races.py \
  sites/test_two_site.py sites/test_cutover.py queue/test_compat.py queue/test_migrate.py
```

最近一次结果：完整测试 101 个通过，2 个跳过（要真 GPU 和真 sshd），只有 WebKit 用例失败，原因是构建机缺系统库；示例检查通过。

## 没有真机无法验证的

- 真实 GPU 卡显存、cgroup 限额和 Slurm 分配下的 RAM 读取：测试里只用模拟数值和真实文件队列。
- 训练程序不理会 TERM 和 KILL（卡在 I/O 里）时的情况：真机上 Worker 会一直心跳等待，Slurm 作业只能等到时限才结束。
- 双站测试用的是本机假 ssh 和本机目录，真实网络中断、真实 Slurm 排队下的暂停只能在切换演练时看。
- 网页的 WebKit 用例：构建机缺少系统库，只在 CI 上跑。
- 真实 ssh 下的暂停回收和部分回传：只有用 `TQTEST_SSH_HOST` 运行 `test_real_ssh.py` 时才会走真实 sshd。
