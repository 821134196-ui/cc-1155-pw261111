# 简化数据库变更订阅（Snapshot + Commit Log CDC）

用 Python 标准库实现的一套**简化版数据库变更订阅系统**，完整覆盖题目要求的
四个关键点，并附带可重复运行的端到端验证与两种交付策略的定量对比。

- 新订阅者先拿到一份**一致的表快照**（冻结在提交边界 LSN=S），再续接**提交日志**；
- 过滤条件作用在**可更新列** `status == 'active'` 上：行移入条件发 `upsert`，
  行移出条件（或被删除）发 **`withdraw` 撤回**；
- 确定性故障场景：快照拷到一半时，一个事务把一行**移入**、另一行**移出**；
  接收端写入并持久化后 **ACK 丢失**，随后连接重置、凭持久进度**重接**；
- 持久进度记录（原子落盘）+ 重接协议 + 至少一次重放 + 接收端幂等去重；
- 对比 **边复制边交付（pointwise）** 与 **缓存增量到快照结束（buffered）**；
- 按**订阅端最终表**和**每个提交边界**检查丢行 / 重行，并统计**积压峰值**。

## 快速运行

```bash
# 方式一：一键自检（测试 + 场景 + 报告）
bash check.sh

# 方式二：只跑端到端场景（两种策略），产出 reports/
python3 verify.py
# 或
PYTHONPATH=. python3 -m cdc_sub.cli --runtime-dir runtime --reports-dir reports

# 方式三：只跑测试
PYTHONPATH=. python3 -m unittest discover -s tests -v
```

运行后产物：

- `reports/report.md` —— 中文验证与对比报告（含逐边界检查表）；
- `reports/result.json` —— 机器可读的全部检查结果；
- `reports/timeline-buffered.csv` / `timeline-pointwise.csv` —— 逐采样步的
  队列深度、积压、游标、快照进度；
- `runtime/<mode>/state.json` —— 接收端持久化进度 + 过滤表 + 行版本
  （临时文件 + `fsync` + `os.replace` + 目录 `fsync` 原子写入）。

退出码 `0` 表示两种策略全部断言与审计通过（CLI 还硬断言
`pointwise 策略缓存峰值 < buffered`）。

## 需求对照

| 题目要求 | 实现位置 | 验证证据 |
|---|---|---|
| 一致快照后续接提交日志 | `model.SourceDB.snapshot()`、`server.SubscriptionManager`、`scenario` 两个循环 | 欢迎帧带 `snapshot_lsn=2`；边界审计 LSN=2 快照基点 6 行全部一致 |
| 可更新列过滤，移出即撤回 | `model.Filter.classify()`（before/after 成员资格） | LSN=3 `r04 active→archived` 产生 `withdraw`；LSN=5 删除 `r06`、LSN=6 `r03→pending` 同样撤回 |
| 快照半路：一行移入、一行移出 | `scenario.build_workload()` 的 `race_commit`，在扫描到 3/6 行的钩子提交 LSN=3 | pointwise 竞争瞬间表键 `['in','r01','r02','r03']`：移入已达、移出已撤、未复制行暂缺 |
| 接收端写入后丢确认 | `transport.FaultRule(drop_ack_lsn=3)` 在 ACK 出链时丢弃一次 | `fault_dropped_acks=[3]`；服务端 `unacked` 保留 LSN=3 |
| 持久进度 + 重接协议 | `progress.DurableStateStore`、`receiver.Subscriber`、`server.handle_hello` | 重连 `Hello(progress)` → 服务端判定 `snapshot-resume`/`tail`；重放未确认批次 → 接收端去重 `duplicate_batches=1`；`Subscriber.recover()` 从 `state.json` 还原表与游标 |
| 对比两种交付方式 | `scenario._run_buffered` / `._run_pointwise` + `metrics.Metrics` | 策略侧缓存峰值 **6 vs 0**；端到端积压峰值 **6 vs 2**；LSN=3 到达时扫描位置 **6 vs 3** |
| 最终表 + 每提交边界查丢行/重行/积压 | `audit.py`（`diff_tables`、`audit_boundaries`、`audit_live_final`） | 两种策略 5/5 边界通过、最终表 7/7 精确一致、零 missing/extra/mismatch；13 个测试（含 6 种子随机交错/重投属性测试）全绿 |

## 架构与协议

```
源库 SourceDB (rows + 只追加 Commit 日志, LSN 连续)
   │  snapshot() 冻结在 S
   ▼
SubscriptionManager / ServerSession        ← 服务端（模拟数据库订阅服务）
   │  Hello(sub_id, durable_progress?)      ◀── 重连时上报磁盘游标
   │  Welcome(mode=bootstrap|snapshot-resume|tail, snapshot_lsn, total)
   │  SnapshotChunk(SnapItem[key,row,ver,index]) … SnapshotEnd
   │  CommitBatch(lsn, txn_id, events[ViewEvent{upsert|withdraw,…}])
   │  Ack(ack_lsn, snapshot_done, snapshot_applied, …)
   ▼  Wire（内存队列 + FaultRule 丢 ACK / reset 断连）
Subscriber（接收端/订阅端）
   │  版本化幂等应用 → 过滤视图 table + vmap
   │  原子持久化 state.json（进度+表+版本）→ 才发 ACK
   ▼
Audit：实时最终表比对 + 应用台账逐边界物化审计 + Metrics 积压采样
```

协议是普通 dataclass 消息 + 双向邮箱，刻意不依赖线程/网络，以便**确定性**
地编排“快照一半 + 故障”；把 `Wire`/`Link` 换成 TCP/SQLite 复制流即可映射到
真实部署，消息语义与游标规则不变。

### 两种交付策略

**buffered（缓存增量到快照结束）**

1. 快照冻结在 `S=2`，扫描器按主键顺序逐行交付 6 个匹配行；
2. 复制期间（扫描位置 3/4/5）提交的 LSN=3/4/5 事务只做事件映射，进入
   `buf`（保留提交批次边界，不投递）；
3. 快照 `SnapshotEnd` 并被确认后，按 LSN 顺序回放缓冲区；
4. 之后进入实时尾日志。

优点：顺序最简单，接收端游标就是连续 LSN；缺点：快照越长、写入越频繁，
缓冲区积压越高（本场景峰值 6 个事件，竞争事务要等扫描完 6/6 才到达）。

**pointwise（边复制边交付 / 点式合并）**

1. 快照逐行复制的同时，新提交立即映射并投递，**不缓存增量**；
2. 关键正确性规则——**基线前补（front-load）**：投递某个提交批次前，若该提交
   触及的快照键其基线尚未复制，先把该键在 `S` 时刻的快照行投出去，再投提交
   事件。例如 LSN=3 的移出键是尚未扫描到的 `r04`（扫描器刚到 r03），
   pointwise 会先补投 `r04=active@S`（ver=1），再投 `withdraw(r04, ver=3)`；
3. 接收端另有**行版本 `ver` 单调保护**：任何旧版本镜像（乱序/迟到基线/重投）
   都不能覆盖或复活新版本状态。

因此交错投递在每键上保持“基线先于增量”的因果序，且整体收敛到与规范顺序
完全相同的结果；策略侧缓存峰值为 0，LSN=3 在扫描位置 3（半路）即被应用。

### 持久进度与重接（write-then-ack + at-least-once + 幂等）

接收端每次应用后把 `{progress, table, vmap}` 原子写入 `state.json`，然后才发
`Ack`。故障序列与恢复：

1. LSN=3 批次应用并落盘（`applied_lsn=3`，`snapshot_applied=[r01,r02,r03,r04]`），
   ACK 被故障规则丢弃 → 服务端会话仍把 LSN=3 记为 `unacked`；
2. `Wire.reset()` 模拟连接重置，新建链路；
3. 订阅端 `Hello` 携带磁盘进度；服务端据此把新会话置为
   `snapshot-resume`，并用 `snapshot_applied` 初始化已发基线集合（不重发已应用
   快照行）；
4. 服务端把旧会话 `unacked` 中的 LSN=3 批次在新链路上**重放**（at-least-once）；
5. 接收端发现 `lsn <= applied_lsn` → 判定重复批次，**跳过变更**、计数
   `duplicate_batches=1`、重新 ACK；服务端清除未确认；
6. pointwise 继续完成剩余快照（r05/r06）与 LSN=4..6；buffered 继续回放剩余
   缓冲区；
7. 收尾再做一次 `Subscriber.recover()` 从磁盘重建（验证持久化）与一次完整游标
   的稳态重连（Welcome=`tail`，无重放、表不变）。

## 校验方法（如何判定丢行 / 重行 / 积压）

- **最终表**：`audit.audit_live_final` 把接收端内存 `table` 与源日志从空表重放
  到最新 LSN、再过同一过滤条件得到的预言机逐键比对
  （missing / extra / mismatched）。
- **每个提交边界**：接收端 `apply_ledger` 记录每条实际生效应用
  （origin/lsn/key/kind/image/duplicate）。`audit.audit_boundaries` 对
  `S, S+1 … 最终 LSN` 逐个把台账按规范顺序物化（快照基线按主键、日志按
  `(lsn, seq)`，重复记录剔除）后与 `oracle_filtered(lsn)` 比对。交错模式下
  这仍然检查的是接收端**真实写入过的事件载荷**是否在每个边界完整且正确。
- **重行**：接收端以主键键控表 + LSN 连续游标 + 版本号去重；重投批次整体
  跳过并计入 `duplicate_batches`；测试中断言重复投递后表行数不变、无重复键。
- **积压峰值**：`Metrics` 在每个驱动步采样
  `策略缓存事件 + 未ACK在途事件 + 链路队列事件`，取最大值；另单独统计
  `peak_strategy_held`（策略自身缓冲）与 `peak_unacked`。

## 实测结果（本环境 Python 3.11，纯标准库）

| 指标 | buffered | pointwise |
|---|---|---|
| 运行结果 | ✅ 全部断言通过 | ✅ 全部断言通过 |
| 最终表（期望 7 行） | 7/7 精确一致 | 7/7 精确一致 |
| 逐提交边界（S=2 + LSN 3/4/5/6） | 5/5 通过 | 5/5 通过 |
| 丢行 / 多余行 / 镜像不一致 | 0 / 0 / 0 | 0 / 0 / 0 |
| RACE ACK 丢失后重投去重批次 | 1 | 1 |
| 磁盘状态重建 / 稳态 tail 重连 | ✅ / ✅ | ✅ / ✅ |
| 策略侧缓存峰值（事件） | **6** | **0** |
| 端到端积压峰值（事件） | 6 | 2（含注入故障的 2 个在途） |
| LSN=3 应用时快照扫描位置 | 6（快照结束后） | 3（半路） |

最终过滤视图（两种策略一致）：`{r01, r02, r05, in, in2, fresh, in3}`。

测试套件 `tests/` 共 13 个用例（含 6 个随机种子 × 40 事务的交错/重投属性
测试、原子持久化、版本防复活、故障链路、两种策略全流程、CLI 退出码）：
`Ran 13 tests … OK`。

## 目录结构

```
cdc_sub/
  model.py          # SourceDB/Txn/Commit/Change/Snapshot/Filter/ViewEvent + 预言机
  progress.py       # Progress + DurableStateStore（原子 fsync JSON）
  transport.py      # Hello/Welcome/Snapshot*/CommitBatch/Ack + Wire/FaultRule
  receiver.py       # Subscriber：版本化幂等应用、去重、台账、trace
  server.py         # SubscriptionManager/ServerSession：Hello、快照计划、重放
  metrics.py        # 逐步采样、积压峰值、CSV
  audit.py          # 表 diff、逐边界台账审计、报告汇总
  scenario.py       # 规定工作负载 + buffered/pointwise 两个运行器 + 重接编排
  cli.py            # CLI 与 Markdown/JSON 报告
tests/              # unittest 套件（模型/协议/场景/随机属性/CLI）
verify.py           # 根目录一键入口
check.sh            # 测试 + 场景 一键自检
reports/            # 运行产物（report.md/result.json/timeline*.csv，gitignored）
runtime/            # 持久化 state.json（gitignored）
```

## 映射到真实系统

- `SourceDB` 的提交日志对应 WAL/binlog；`Snapshot` 对应 MVCC 一致性快照
  （真实实现可用 `START TRANSACTION WITH CONSISTENT SNAPSHOT` 或
  `REPEATABLE READ` 下的范围扫描）。
- `Wire/Link` 可替换为 TCP/gRPC 或消息队列；`CommitBatch` 可编码为
  Protobuf/JSON。
- `DurableStateStore` 的游标对应消费者 offset / GTID / LSN；生产中通常把
  进度与本地应用放在**同一本地事务**里提交（本简化实现用单个原子 JSON 文件
  表达同一持久化点）。
- pointwise 的“前补基线 + 行版本”正是真实 CDC 中解决快照与日志重叠/竞态的
  两类标准手段（按主键回补快照、按行版本/LSN 做幂等与乱序保护）。
