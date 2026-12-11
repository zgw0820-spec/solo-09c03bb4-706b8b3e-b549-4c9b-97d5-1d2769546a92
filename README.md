# GSB 热点存储桶在线拆库迁移

热点存储桶从**原库**在线迁往**新分片库**的完整可运行系统。两台目录网关对等受理带
请求号的对象写入/删除，原库预置多桶共用块摘要与 1..12 递增版号；迁移、故障、
回退、切换全过程在双网关并发压测下保持零请求报错，且对象、同桶块引用、去重字节
与按版号去重的队列消息始终与**版号顺序重放**一致。

## 启动（Docker Compose，六个独立容器）

```bash
docker compose up --build
```

| 容器 | 角色 | 宿主端口 | 说明 |
|---|---|---|---|
| `gsb-gateway-a` | 目录网关 A | http://localhost:8081 | 网页控制台 + API |
| `gsb-gateway-b` | 目录网关 B | http://localhost:8082 | 与 A 对等，同一套 API |
| `gsb-old-db` | 原库 | 9101 | 预置数据、全局版号权威、桶路由注册表、持久化日志 |
| `gsb-new-db` | 新分片库 | 9102 | 4 个内部分片，按桶哈希落片 |
| `gsb-mq` | 消息队列 | 9200 | 持久化、按版号去重、版序回放、SSE |
| `gsb-stress` | 并发压测端 | – | 8 写 + 4 读 worker 双网关并发 + 迁移/故障/回退/切库剧情 |

端口可用环境变量覆盖：`GW_A_PORT`、`GW_B_PORT`、`OLDDB_PORT`、`NEWDB_PORT`、`MQ_PORT`、
`STRESS_WORKERS`、`STRESS_RUN_MODE`（`forever` 默认持续压测；`once` 跑完剧情即退出）。

- 网页控制台：<http://localhost:8081>（网关 B 同理 :8082），每 2s 自动刷新。
- 压测结果：`docker compose logs stress` 中查找 `STRESS_SCENARIO_PASS`；
  结构化报告写入 `reports` 卷并可经 `GET /api/stress-report` 查看，网页顶部有横幅。
- 独立契约检查（栈启动后，在宿主机或任一 Node 容器内）：

```bash
node scripts/check.js http://localhost:8081   # 或 bash scripts/check.sh
```

输出 `CHECK_ALL_PASS`（31 项断言，覆盖种子统计、幂等、拒收不发号、引用增减、
迁移/回退/切换、全局核对，以及五进程拓扑/PID 身份/延迟直方图与在线模式切换、
切换前后 PID 不变）。

- 性能与在线优化验收：`node scripts/bench.js http://localhost:8081 --compare`
  输出 `BENCH_VERDICT_PASS`（写降幅、核对降幅、查询 p95、PID 稳定、canary 零
  错误、正确性与核对 0 差额全绿）；网页控制台“同规模实测”面板可点同样的流程，
  并可随时用“基线模式（默认）/在线优化”分段开关切换或撤回。

> 本项目零 npm 依赖，所有服务只用 Node.js 内置模块；Docker 构建只需 `node:22-alpine`
> 基础镜像，不需要 `npm install`。

## 本地无 Docker 验证

```bash
bash scripts/local-up.sh     # 用本机 node 起全部五个服务进程（压测另跑）
node services/stress/client.js            # RUN_MODE=once 跑完整剧情后退出
bash scripts/check.sh http://127.0.0.1:8081
bash scripts/local-down.sh
```

## 预置数据（原库，版号 1..12）

四个桶 `imgs / docs / video / archive`，块摘要在**桶间共享**、引用计数**按桶独立**：

| 桶 | 现存对象 | 在用块（引用数） | 去重字节 |
|---|---|---|---|
| imgs | 3 | `blk-alpha`×2、`blk-beta`×1 | 3072 |
| docs | 3 | `blk-beta`×2、`blk-delta`×1 | 2560 |
| video | 2 | `blk-gamma`×2 | 4096 |
| archive | 2 | `blk-alpha`×1、`blk-delta`×1 | 1536 |

其中 `blk-alpha` 同时被 imgs/archive 引用，`blk-beta` 同时被 imgs/docs 引用，
`blk-delta` 同时被 docs/archive 引用——用于验证跨库/跨桶不会混算引用。

## 核心一致性设计

1. **单一版号权威**：原库持有全局单调序列。原库受理的变更直接 `++seq`；
   新分片库受理的变更通过 `POST old-db /internal/seq/alloc`（以请求号为幂等键）
   取号。因此版号永远高于历史高水位且跨两库唯一、无空洞（1..seq 与事件集合对齐）。
2. **请求号幂等**：每个桶存储维护 `request_id -> 结果`（含拒收结果）。同号重试
   在同一存储内返回原版号/原拒收，不改状态、不重复发通知；迁移把幂等记录连同
   事件历史一起搬到新库，切库后旧请求号重试仍命中。
3. **删缺失拒收**：删除前校验路径存在；拒收不分配版号、不发队列通知，并把拒收
   结果按请求号持久化。
4. **同桶块引用串行状态机**：每个桶的写操作在该桶的异步互斥锁内完成
   “幂等检查 → 校验 → 取版号 → reducer 改对象/引用 → 单条持久化提交 → 发 MQ”。
   覆盖写先释放旧块引用再挂新块；删除递减到 0 即回收，共享块只按不同摘要计一次字节。
5. **迁移走版序事件重放而非快照合并**：
   - `migrate`：原库路由置 `migrating`（**写入始终仍走原库**），网关上的回填循环
     按版号分页拉取原库事件，幂等灌入新库对应分片，持续追平；可注入
     `fault=backfill-half` 在复制 6 条后失败，路由自动回到 `serving-old`。
   - `rollback`（切换前）：路由回 `serving-old`，清空新库该桶分片副本；
     回填循环通过 run_id/状态自检退出。原库全程未被迁移改动，已确认变更不丢。
   - `cutover`：CAS 置 `cutting` 屏障（网关写请求在此短等，不报错）→ 等原库
     in-flight 归零 → 全量最终追平事件+幂等记录 → 比对两端状态指纹 → CAS 置
     `serving-new` 并把网关写路由切到新库 → 清除原库该桶记录（全局序列与路由
     注册表保留在原库）。
6. **队列按版号去重**：MQ 持久化追加日志，`/publish` 以 `version` 为主键去重；
   各库启动时把本地完整事件历史向 MQ 做幂等补推。`GET /api/reconcile` 逐桶用
   版序重放结果比对物化状态、块引用、去重字节，并核对 MQ 版号集合/顺序；
   全局核对跨两库检测版号重复与序列空洞。

## HTTP API（网关 A/B 完全相同）

```
GET  /                                  网页控制台
GET  /health                            存活
GET  /api/overview                       全部桶汇总（位置/进度/计数/去重字节/失败/差额）
GET  /api/buckets/:b                    桶详情（路由+状态+最近事件+本网关计数）
GET  /api/buckets/:b/objects            现存对象
GET  /api/buckets/:b/blocks             同桶块引用与去重字节
GET  /api/buckets/:b/events?after=&limit=
POST /api/buckets/:b/write              {request_id, op:"put|delete", path, digest, bytes}
PUT  /api/buckets/:b/objects            put（同上字段，request_id 可放 x-request-id）
DELETE /api/buckets/:b/objects?path=…&request_id=…
POST /api/buckets/:b/migrate            {fault?:"backfill-half"}
POST /api/buckets/:b/cutover
POST /api/buckets/:b/rollback
GET  /api/buckets/:b/reconcile
GET  /api/reconcile                      全局跨库核对
GET  /api/mq/messages?bucket=&limit=
GET  /api/mq/stats
GET  /api/metrics
GET  /api/processes                 五进程拓扑：PID/主机/存活/在途/阶段与路由延迟 p95·峰值
GET  /api/optimization              当前优化模式、阈值、切换历史与五进程模式
POST /api/optimization/mode         {mode:"baseline"|"optimized"} 在线切换（不重启，PID 不变）
POST /api/benchmark/run             同步同规模实测 {history:4000,concurrency:64,rounds:2,targets:["old","new"]}
POST /api/benchmark/compare         基线→优化→撤回一键对比（PID/canary/65%·70%·50ms 判定）
POST /api/benchmark/start           异步实测作业 → {job_id}（网页进度轮询）
POST /api/benchmark/compare/start   异步对比作业 → {job_id}
GET  /api/benchmark/jobs/:id         作业进度与结果
GET  /api/stress-report
POST /api/internal/stress-report
```

五个进程各自还提供 `GET /internal/info`（PID/PPID/主机/启动时间/在途/取号·落盘·推队列·核对
Histogram、各路由 p95/峰值、事件循环延迟）与 `GET|POST /internal/opt/mode`（运行时开关，
进程启动默认 `baseline`）。数据库新增轻量投影
`GET /internal/buckets/:b/objects|blocks|summary`（查询不再携带完整事件日志）、
`GET /internal/reconcile/bundle`、`POST /internal/bench/seed`（一次性构造 4000 历史）、
`POST /internal/seq/alloc-bulk`（连续版号区间）；MQ 新增 `POST /bulk-publish`
（批量持久化，仍按版号去重）。

写响应：成功 `200 {ok:true, version, request_id, replayed?}`；删缺失 `409
{code:"OBJECT_NOT_FOUND"}`（无版号）；上游故障 `502`，客户端可用同一请求号重试。

## 延迟尖峰定位与在线优化（网页可实测、可一键撤回，默认基线）

事故规模：单桶累积 4000+ 变更后，双网关 64 路并发写删批墙钟 >1s，版序重放核对
还会把同网关 `/health` 与对象/块查询拖到数百毫秒甚至秒级。新增的观测与优化全部
**运行时生效、不重启任何进程**：`POST /api/optimization/mode {mode}` 经原库权威
切换并扇出到其余四进程，各进程另有 500ms 权威轮询收敛；切换/撤回前后五个 PID
不变，切换期 canary 写零报错，撤回后新请求立即回到基线代码路径。

### 观测面（网页“五进程运维观测”面板 + `/api/processes`）

- 五个进程（gateway-a、gateway-b、old-db、new-db、mq）的 **PID、主机/容器、
  存活、运行时长、进程在途数/峰值、当前模式**；
- 写链路分段直方图：**取号 alloc**（原库序列/新库跨库取号）、**落盘 persist**
  （fsync 提交等待）、**推队列 mqPush**、**核对 reconcile/globalReconcile**；
- 探活与查询的服务端路由直方图：`GET /health`、`GET /api/buckets/:b/objects`、
  `GET /api/buckets/:b/blocks` 的 p50/p95/p99/峰值；另有 100ms 事件循环延迟采样；
- 页内“同规模实测”以服务端作业复刻 **4000 历史 + 64 路双网关混写**，输出双网关
  与直连 DB 两种入口的批墙钟/分位、分段 p95、写突发下查询 p95、桶/8 并发/全局
  核对耗时，以及 409 不占号不通知、同号重试同版号探针。

### 基线尖峰的四个根因与优化手段（`optimized` 模式）

1. **核对里的 O(n²) Set 重建（拖住事件循环的主因）**：MQ 覆盖检查原写法
   `eventVersions.filter(v => !new Set(mq.versions).has(v))` 在每个过滤元素里
   重建一次全量 Set，4000+ 事件时约千万次级 Set.add，单次核对同步阻塞网关事件
   循环 2–3s，期间 `/health`、对象/块查询全部排队（CPU profile 定位到
   `SetConstructor/SetPrototypeAdd`）。优化为每个轮询只建一次 Set（O(n)）；
   基线模式保留原表达式以便前后对比。
2. **逐事件排序/查重的 O(n²) 重放**：基线 `applyEvent` 每条事件都扫描重复版本并
   对增长中的事件数组排序；优化路径 `applyEventOrdered/replayEventsFast` 利用
   “每桶版号严格递增”的不变量做追加 + O(1) 版本索引，乱序时自动回退规范 reducer。
   4128 事件纯重放实测约 470ms → 约 2–18ms，指纹与基线完全一致。
3. **每次写一条 fsync 且把 MQ 推送放在桶锁临界区内**：64 路同桶写被串行化，每条
   都承担一次 write+fsync（本机 ext4 约 1ms）外加一次 MQ HTTP+fsync。优化为
   `DurableLog` 组提交（2ms 窗口内 writev + 单次 fsync，所有记录仍在各自 fsync
   完成后才 resolve——**生效写返回前必已落盘**），桶状态锁只保护内存状态迁移与
   日志入队，持久化等待移到锁外；MQ 推送改为提交后异步派发（MQ 按版号去重，
   另有 pending flusher 与启动补推兜底，核对轮询保证收敛）。
4. **查询/总览携带完整事件日志**：对象/块查询原来复用 `/state`（含全部事件，
   4000 条约 1.1MB）。新增 `objects/blocks/summary` 轻量投影，网关查询改走投影；
   优化模式下只读路由另有 80ms TTL 缓存（写路径与迁移编排始终读新鲜路由，本地
   迁移动作显式失效缓存）。

验收阈值（`scripts/bench.js --compare` 与网页“一键对比”同一引擎）：优化下原库/
新库桶 64 路混写墙钟较基线降幅 ≥65%；桶级或全局核对降幅 ≥70%；写突发下同网关
`/health` 与对象、块查询 p95 ≤ 50ms；PID 稳定、canary 零错误、409/同号重试/
引用字节/跨库连续版号/两模式核对 0 差额全部成立才判 `BENCH_VERDICT_PASS`。

命令行：

```bash
node scripts/bench.js http://127.0.0.1:8081                 # 当前模式跑 4000/64 实测
node scripts/bench.js http://127.0.0.1:8081 --compare \
  --history 4000 --concurrency 64 --json /tmp/compare.json    # 基线→优化→撤回一键判定
```

> 说明：`baseline` 模式逐字节保留原有串行 fsync、锁内 MQ 等待、O(n²) 核对表达式
> 与全量 state 查询，因此默认启动即可复现事故尖峰；所有新观测在两种模式下都采集。

### 本机实测（Node 22，容器 2 vCPU cgroup，零依赖）

干净环境一键对比 `node scripts/bench.js ... --compare` 输出
`BENCH_VERDICT_PASS`（退出码 0），同一轮配对实测（4 个写轮取中位、5 轮 64 突发
池化查询样本）：

| 指标 | 基线 | 优化 | 降幅 | 阈值 |
|---|---|---|---|---|
| 原库桶 64 路双网关混写墙钟（4 轮中位） | 959.7 ms | 154.9 ms | **83.9%** | ≥65% |
| 新分片库桶 64 路双网关混写墙钟 | 1248.2 ms | 281.8 ms | **77.4%** | ≥65% |
| 直连原库桶 64 路混写（单轮） | 941.3 ms | 77.1 ms | **91.8%** | ≥65% |
| 直连新库桶 64 路混写（单轮） | 1409.3 ms | 159.4 ms | **88.7%** | ≥65% |
| 桶级版序重放核对（两桶较慢者） | 3926.6 ms | 91.5 ms | **97.7%** | ≥70% |
| 全局跨库核对（两目标较慢者） | 5859.0 ms | 327.0 ms | **94.4%** | ≥70% |
| 写突发下 `/health`+对象+块查询 p95（池化，最大口径） | — | **39.2 ms** | — | ≤50 ms |

切换/撤回全程五个 PID 不变；切换期 canary 共 1250 次写零错误；409 删缺失不占号
不通知、同号重试同版号、块引用/去重字节、跨库版号连续无空洞、两模式核对均
`diffCount:0` 全部成立。另：`node scripts/check.js` 31 项契约断言 `CHECK_ALL_PASS`；
`RUN_MODE=once node services/stress/client.js` 34 项剧情断言 `STRESS_SCENARIO_PASS`、
系统错误 0。纯重放微基准：4128 事件基线 reducer 约 470 ms，快速有序重放约 2–18 ms
且指纹一致；组提交把 64 条记录 + 1 次 fsync 合并为一次提交。

> 注：相对降幅在共享/受限 CPU 环境下有 run-to-run 波动（基线轮次受磁盘 fsync
> 延迟与宿主负载影响），多轮中位与池化 p95 用于稳健判定；网页面板的
> `/api/processes` 路由直方图保留最近样本，可随时查看现场 p95/峰值。

## 压测剧情（`services/stress/client.js`）

1. 8 个写 worker + 4 个读 worker 经两个网关对四个桶持续混合 put/delete/读（对象、块引用、
   事件、总览），含跨 worker 热路径竞争与同摘要共享块；网络重试复用同一请求号。
2. `video`：注入回填中途故障 → 断言原库续接、故障后写入与同号重试返回同版号、
   重放核对 0 差额 → 回退并确认新分片副本清空。
3. `docs`：干净迁移追平 → 切换前回退 → 断言原库状态与核对一致。
4. `imgs`：干净迁移 → 切换 → 断言新库承载、原库记录已清、共享块引用正确、
   切换后双网关写入版号 >12 且唯一、逐桶+全局核对全绿、其余三桶仍在原库。
5. 报告写 `/reports/stress-report.json` 并推送两个网关；`forever` 模式下持续加压并
   每 10s 全局核对、刷新报告。

## 目录结构

```
docker-compose.yml  Dockerfile  package.json  README.md
services/lib/core.js          状态机/持久日志(含组提交)/HTTP/哈希/快速重放等共享内核
services/lib/runtime.js       五进程运行时：PID/在途/延迟直方图/事件循环滞后/优化开关与收敛
services/olddb/server.js      原库 + 版号权威 + 路由注册表
services/newdb/server.js      4 分片新库（启动扫描重放全部桶存储）
services/mq/server.js         版号去重队列（含批量持久化）
services/gateway/server.js    双实例目录网关（API + 迁移编排 + 核对 + 拓扑/开关 + 托管网页）
services/gateway/benchmark.js 页内同规模实测与基线→优化→撤回对比引擎
services/stress/client.js     并发压测端 + 迁移剧情 + 报告
web/index.html                中文监控/操作控制台（五进程观测 + 实测面板）
scripts/local-up.sh / local-down.sh / check.js / check.sh / bench.js
```

## 验证信号

- `docker compose up --build` 后约 10–30s，`docker compose logs stress` 出现
  `===== STRESS_SCENARIO_PASS =====` 与 `STRESS_SCENARIO_PASS`（34 项断言全过：
  故障续接、同号重试同版号、两次回退、切库清旧、共享块引用、跨库版号唯一连续、
  逐桶/全局版序重放 + MQ 版号去重）。
- 结构化报告：`docker compose exec stress cat /reports/stress-report.json`
  或 `curl http://localhost:8081/api/stress-report`；网页顶部有通过横幅。
- `node scripts/check.js http://localhost:8081` 输出 `CHECK_ALL_PASS`（31 项
  API 契约断言，覆盖种子统计、幂等、拒收不发号、引用增减、迁移/回退/切换、
  全局核对，以及五进程拓扑/PID 身份/延迟直方图、在线模式切换与 PID 不变）。
- `node scripts/bench.js http://localhost:8081 --compare` 输出
  `BENCH_VERDICT_PASS`：优化下原库/新库 64 路混写降幅 ≥65%、桶/全局核对降幅
  ≥70%、写突发下 `/health` 与对象/块查询 p95 ≤50ms，且切换/撤回 PID 不变、
  canary 零错误、正确性与核对 0 差额全部成立。
- 本机无 Docker 时用 `bash scripts/local-up.sh` 起五个 Node 进程，再以
  `RUN_MODE=once node services/stress/client.js` 跑完整剧情（退出码 0 即通过）。
  开发期实测：8 写 + 4 读 worker 下累计 1.3 万+ 操作、6 轮周期全局核对均
  `diffCount:0`、系统/读错误为 0；代码全部通过 `node --check`，Compose YAML
  经解析校验恰为六个服务。

## 持久化

各容器数据通过命名卷持久化：`old-data`、`new-data`、`mq-data`、`reports`。
每个数据库都是 append-only JSONL 提交日志，启动时重放重建内存状态；删除桶记录以
`purge/reset` 记录或重置分片日志实现。彻底重跑：`docker compose down -v`。
