# 补丁栈 · 以 heroiclabs v3.40.0 为基底

本目录是 **P-A 的交付物**：把 `doublemo/nakama-plus` 的集群能力重建在 heroiclabs
v3.40.0 之上，分层导出为可重放的补丁序列。

> 规格：`$NKMFD/docs/superpowers/specs/2026-08-27-nakama-340-port-a-design.md`
> 计划与执行记录：`$NKMFD/docs/superpowers/plans/2026-08-27-nakama-340-port-a.md`
> 问题台账：`$NKMFD/docs/superpowers/specs/2026-08-27-nakama-340-issue-register.md`

## 为什么是补丁栈而不是一次 rebase

`doublemo` 与 `heroiclabs` **没有共同历史** —— 是复制，不是 GitHub fork。四条独立佐证：
`merge-base` 为空；doublemo 根提交是 2024-06-27 的 `v2`；同名 tag `v3.32.1` 两边 sha 不同；
GitHub 跨仓 compare API 返回 404。

而且 **heroiclabs 的 3.40.0 是纯单机版**，集群能力只存在于 doublemo 那一层 ——
「以 3.40.0 为基底」拿到的是一棵没有集群的树，补丁栈因此必须存在。

## 层次

| 补丁                       | 内容                                              | 守卫                                        |
| -------------------------- | ------------------------------------------------- | ------------------------------------------- |
| `L1-module-path.patch`     | 模块路径重写（**两条映射**）+ 生成物由 buf 重生成 | 零残留 + 脚本幂等（**不是编译**）           |
| `L2-cluster-peer.patch`    | 集群 / peer 纯加法 34 个文件 + 集群依赖           | 零冲突 + 纯加法 + 自包含新增包可编译可测    |
| `L3-three-way.patch`       | 三方套用 + 4 个人判断文件                         | 🔴 **首个 `BUILD_OK` 的层** + 对照 L0 基线  |
| `L4-console-fields.patch`  | console 三字段（900+ fork 号段，不带 UI）         | 字段可读写 + 号位不与上游冲突 + 编译期守卫  |
| `L5-scheduler-hook.patch`  | 调度器集群钩子（`fnCanRun` + 两处插入点 + 观测）  | 行为测试 + 突变检查 M1~M3                   |
| `L6-upstream-2538.patch`   | 我方修复 `#2538`                                  | 哨兵 S2 + 突变检查 M4                       |
| `L7-group-stream-evict.patch` | 跨节点群组流驱逐（2026-12 集群缺陷评估 U2）；🔴 含 vendor（nakama-kit peer.proto 字段 901） | 单测 + 突变 M-u1..u5；nkmfd `test/cluster-invariants` C2 + 突变镜像 M7c |
| `L8-peer-incoming-recover.patch` | peer 消息逐条 recover（一次 panic 不再让节点永久停止处理集群消息） | 单测（连续两条必 panic 消息）+ 突变 |
| `L9-peer-push-pull.patch` | `push_pull_interval` 赋给正确字段（U5）；单位不变 | 单测 + 突变 |
| `L10-untrack-remote-node.patch` | 远端 Untrack 用记录所在节点名查找（U3） | 单测（修复前红）；C1「远端离开频道」 |
| `L11-merge-self-heal.patch` | 全量同步对发送方自身「版本相等」放宽为替换在线记录（U1 第一步）；单锁 `ReplaceNodeState` | 单测 6 组 + 原子性（对照两步替换可见空窗）+ 突变 l11a/b；C1 同时连入 / 断开 / 加入频道自愈 |
| `L12-binlog-queue.patch` | binary log 发送队列容量可配置（默认 16 = 原值）+ 丢弃累计数（U8） | 单测 + 突变（Clone 漏字段） |
| `L13-rank-cache-reconcile.patch` | 排名缓存定期按 DB 对账（U6），默认关闭；用 num_score 作 generation，不回退、不删除 | 单测 10 组 + 突变；C4 并发组自愈、写入节点不回退 |
| `L14-etcd-reregister.patch` | etcd 注册自愈：租约丢失 / 键缺失自动重新注册（独立 lessor、串行、换租约撤销旧租约）；回调在本节点注册不健康时不执行（R1）；节点从 etcd 消失后延迟移除（`cluster.registry_removal_grace_sec`，默认 30s，R2）；watch 断开重建；分裂定期对账自动 `memberlist.Join` 并重载榜单缓存；关停有上限 | 单测 U1–U9 + 突变 14 条；t24 三节点集成 I1–I11（5 种 etcd 中断、整分边界、单节点隔离、启动期 etcd 不可达、分裂合回）；C0–C4 |
| `L15-presence-direct.patch` | presence / 匹配 / 组队日志逐节点直发（原走 gossip，`RetransmitMult` 默认 0 只发一次）；每目标节点有界队列 + goroutine，按节点保序（`cluster.peer_send_queue_size`，默认 4096）；`binary_log_queue_size` 默认 16 → 4096；`RetransmitMult` 未配置取 memberlist 默认 4；接收端补 UpdateTrack；版本号严格递增；乱序跳过与接收入口丢弃计数 + 限频 Warn。U1 第二步（容忍乱序）不做，由 L11 兜底 | 单测 14 条 + 突变 20 条；t24 I1（3/5 节点 20/20）、I2（暂停节点）、I3（并发 20/200、限 CPU、5 节点补齐时间）；C0–C4；TA e2e A/B |
| `L16-upstream-2570.patch` | 移植上游 #2570（heroiclabs `c1b25da8c`，v3.43.0 之前）：调度器按「已看到的时刻」推进，`Update()` 撞上到期时刻不再跳过回调；不早于创建时间；带重置周期的锦标赛从开始时间起算（第一期不漏）。手工合并保留 L5 定时器侧日志 | 上游 4 条测试（路径改本仓、Runtime 补 peer）+ 突变 6 条；P28_S1 20/20；TA e2e A/B；C0–C4 |
| `L17-leaderboard-sync.patch` | 每台每 5 秒按数据库补上自己缺的榜（建榜消息晚到被跳过、启动空档、队列满丢消息都能补）；只补缺的，不覆盖、不删除；补完重排一次结算 | 单测 9 组（6 组需真库）+ 突变 14；三节点反复建榜前后对照 |
| `L18-flowlog.patch` | 流水上报（注册 / 登录 / 登出 / 在线人数经 UDP 发出），`flowlog_udp_addr` 留空即关闭；`socket.ignore_forwarded_for`（默认关）：四层负载均衡下客户端 IP 只取连接来源 | flowlog 单测 + 真库用例 1 组 + 客户端 IP 用例；三节点真机 |
| `L19-shushu-report.patch` | 内置 `shushu` 模块：每 10 秒结束离开够久的在线会话、每分钟数一次在线人数，经 HTTP 发给 ThinkingData；`shushu_enabled` 默认关，关着时什么都不启动；停机时先通知模块交出主节点（`Runtime.FlushEvents`）。和流水上报同时打开时，停机的收尾同时进行，各自限时，不相加；一项 panic 不影响另一项。在 L18 之后应用，含对 L18 停机收尾那处的改动 | 单测（需真库，`TEST_DB_URL`）；三节点场景与故障注入 |
| `tooling-ci-gate.patch`    | 锁序检查器、回归套件、CI 门禁                     | 检查器自检 17 项                            |

⚠️ **`tooling-ci-gate.patch` 不是第七层。** L1~L6 是「把集群能力搬到新基底」的补丁栈，
下次升级要整套重放；工具链是搭车的基础设施，与基底版本无关。

🔴 **L1 与 L2 的中间产物既不能编译也不能运行** —— 这是结构性的，不是缺陷：
L1 之后树里用的是 doublemo 的 `nakama-common`，而它的 `runtime.NakamaModule` 比官方多
`GetPeer`、`Initializer` 多 `RegisterAfterAny`，实现它们的 `server/runtime_go.go` 属于 L3。
**任何人不得从 `3.40-L1` / `3.40-L2` 取产物。**

## 重放

```bash
git worktree add /tmp/replay v3.40.0
cd /tmp/replay
for p in L1-module-path L2-cluster-peer L3-three-way L4-console-fields \
         L5-scheduler-hook L6-upstream-2538 tooling-ci-gate L7-group-stream-evict \
         L8-peer-incoming-recover L9-peer-push-pull L10-untrack-remote-node L11-merge-self-heal \
         L12-binlog-queue L13-rank-cache-reconcile L14-etcd-reregister L15-presence-direct \
         L16-upstream-2570 L17-leaderboard-sync L18-flowlog L19-shushu-report; do
  git apply <本目录>/$p.patch || { echo "❌ $p"; break; }
done
```

已实测：**七份全部干净套用，结果与交付树逐文件一致。**

## 环境与版本（重放时必须一致）

- Go：基底要求 `go 1.26.5`，容器用 `golang:1.26` + `GOTOOLCHAIN=auto` + `-mod=vendor`
- 生成 protobuf 产物：**buf 1.72.0**；插件由 `build/tools.go` + `go.mod` 解析 ——
  `protoc-gen-go v1.36.11`、`protoc-gen-go-grpc 1.6.0`
- 🔴 docker 里以 `--user "$(id -u):$(id -g)"` 跑时，**三个路径都要重定向**：
  `GOCACHE`、`GOMODCACHE`、`GOPATH`（校验和数据库缓存在 `$GOPATH/pkg/sumdb`）
- 测试库：容器 `repro-cockroachdb`（cockroach v22.2.17），库 **`upstreambase`**
  （19 条 migration），端口 `127.0.0.1:27257` **仅绑回环**。
  ⚠️ 全程只用这一个库 —— 用窄 schema 的 `lbschedtest` 跑全套会报
  `relation "users" does not exist`，看起来像回归，实际是选错了库

## 实测记录

- **L0 上游测试基线（带库）**：`ok` 5 包 / 无测试 14 / `FAIL` 1；全仓 `Test` 函数 **249**
  （`server` 占 161）；唯一失败用例是 `internal/gopher-lua` 的 `TestLua`
- 🔵 **`TestLua` 是上游自带的红，不修** —— `_lua5.1-tests/libs/` 在 v3.40.0 的树里
  根本不存在（`git ls-tree` 实证），干净的上游 checkout 就是红的
- **L6 全量结果（对照 L0，判据是「不低于」）**：

  | | L0 | L6 |
  | --- | --- | --- |
  | `ok` 包 | 5 | **7** |
  | 无测试文件 | 14 | 19 |
  | `FAIL` 包 | 1 | 2 |
  | **失败用例** | **1** | **1** |
  | `Error pinging database` | 0 | 0 |

  L6 多出的 `FAIL` 包是 `internal/gocache/store/etcd`（跑满 600 秒超时，需真 etcd 服务，
  是 L2 带进来的新集成测试，**不是回归**）。**失败用例数没变，仍只有上游自带的 `TestLua`。**

- **3.40 探针**：`Form1` ✅ / `Q3` ✅ / 🔵 **`Offset` ❌ 而且红得对** ——
  该探针检验「错开边界的 `end_time` 仍会毒化 expiry」，而 `#2538` 的守卫恰恰消除了毒化。
  已做因果验证：移除守卫 → 探针转绿（毒化重现），装回去 → 探针红。
  ⚠️ **这个红记录的是「我方修好了裸 3.40 的行为」，不要去修它。**
- **双节点集成**：60 个榜同一边界到期，n1 执行 **37** / n2 执行 **23**，
  交集 **0**（不重）、差集 **0**（不漏）；n2 停机后 n1 单独执行新一批 **60/60 零遗漏**
- **哨兵**：`TestP28_S1/S2×2/S3` 在我方产物上 `-race -count=5` → **20 PASS / 0 FAIL**
- **突变检查**：M1~M4 五轮 15 次全部稳定变红

## 下次升级时

抽掉某一层后跑测试，若仍全绿，说明该层已被上游消化，可以删除。
本次即如此消化了三个自研补丁：`01` / `02` / `04`（见 spec D4 的 P28 实证）。

🔴 **但「自研补丁的测试红了」有两种含义，必须先定位守卫去哪了再决定移植与否：**
补丁真的没被消化，或者**消化了但换了层**。本次 `06`（claim-dedup）就是后者 ——
3.32 的去重在投递方法里按 `(id, ts)` 判重，3.40 的守卫在 `scheduleLoop` 里用
`lastFireUnix` 过滤。直接调 `processEndActive` 会绕过它、断言失败，
据此把补丁打回去就是给上游已解决的问题又加一层 fork 面积。
