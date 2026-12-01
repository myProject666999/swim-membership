# swim-membership

用 Go 1.27 实现的 SWIM 风格（Scalable Weakly-consistent Infection-style
process group Membership）成员协议库：周期直接探测、3 成员间接探测、
怀疑（Suspect）状态与超时失败、搭载在每条消息上的增量 gossip、加入时的
全量同步、主动 Leave。时间全部来自可注入的假时钟，传输通过接口注入，
测试用内存网络，可按链路、按方向丢包；整个库不使用 `sleep`，核心不启动
任何协程，`Stop`/`Leave` 后所有定时器被取消。

```bash
go test ./...            # 全部确定性测试
go test -race ./...      # 竞态检测（测试中的栅栏协程也覆盖）
go vet ./...
```

仅使用 Go 标准库，`go.mod` 声明 `go 1.27`。

## 目录

| 文件 | 内容 |
| --- | --- |
| `types.go` | `ID`、`State`、`Update`、`Member`、`Event`、`Message`、固定常量 |
| `rules.go` |  incarnation 覆盖规则表、整数位运算时限、编号环间接助手选择 |
| `queue.go` | 搭载更新队列：按发送次数/入队次序选择、同成员替换、重传上限 |
| `clock.go` | `Clock`/`Timer` 接口与 `FakeClock`（堆 + 同刻按插入序） |
| `transport.go` | `Transport` 接口与 `MemoryNetwork`（定向丢包、可编程丢包/延迟、事件队列投递） |
| `node.go` | `Node` 状态机：周期、直接/间接探测、判定、反驳、同步、Leave/Stop |
| `*_test.go` | 规则/队列/时钟单测与 5 节点端到端场景测试 |

## 确定性驱动模型

`Node` 是同步事件驱动核心：所有状态变更发生在驱动 goroutine 上——测试驱动
`FakeClock.Advance`，并由 `MemoryNetwork` 把投递排成时钟事件。库本身没有
goroutine、没有 `time.Sleep`，因此不存在需要回收的后台协程；`Node.Stop()`
会取消它登记的全部定时器（`FakeClock.Active()` 归零），之后 `Node.send`
直接返回，已发出的搭载更新不会再增长。

`MemoryNetwork` 的**所有**投递（包括零延迟）都通过 `Clock.After(0, ...)`
进入事件队列：同一虚拟时刻的事件按插入序号排序。于是在 1000ms 边界上，
5 个节点的周期末判定定时器（更早注册）先于新一轮探针的投递事件执行，
保证“周期结束判定先于同一时刻到达的确认”这一顺序在仿真中可复现。
需要在测试中直接构造到达次序时，可以绕过网络直接调用 `Node.Receive`，
并用栅栏（`sync.WaitGroup` 会合）控制两条消息的放行顺序
（见 `TestArrivalOrderConvergence`）。

真实部署时只需提供一个把真实时钟/网络回调串行化到同一事件循环的
`Clock` 与 `Transport` 实现；本任务的验收场景全部由假时钟 + 内存网络完成，
不需要真实网络。

## 固定时间参数

| 参数 | 值 | 说明 |
| --- | --- | --- |
| `ProbeInterval` | `1000ms` | 一个探测周期，从第 0ms 开始 |
| `DirectProbeTimeout` | `300ms` | 直接探测等待；超时后向 3 个间接成员发请求 |
| `IndirectCount` | `3` | 每个目标的间接助手数 |
| `DeadRetention` | `5min` | Dead 记录保留时长 |
| `MaxPiggybackUpdates` | `4` | 每条出站消息最多搭载 4 条更新 |

这些是协议规格常量，不通过 `Config` 暴露修改。

### 周期末判定与 999/1000 边界

一个周期从 `t=0` 开始：周期开始时按本轮有序目标依次发出直接探针，并为每个
目标登记 `+300ms` 的直接超时；周期末定时器在 `+1000ms` 做判定。

- 确认在 **999ms** 到达（即使它晚于 300ms 的直接超时、间接请求已经发出），
  只要在周期结束前被处理，就计入 `confirmed`，目标保持存活
  （`TestBoundaryAck999And1000/ack at 999 keeps alive`、`ack at 350 ...`）。
- 确认在 **1000ms** 到达时已经晚了：周期末判定定时器注册更早、同刻先触发，
  目标进入 Suspect；随后这条确认才被处理。确认（Ack/IndirectAck）**不携带
  incarnation**，且其序号属于已结束的旧周期，因此不会让目标回到存活
  （`TestBoundaryAck999And1000/ack at 1000 is too late`）。

任何一条有效确认（直接 Ack 或任一间接 Ack 转回）都会把该目标在本轮标记为
已确认；周期末对未确认目标做判定。

### 探测顺序与间接助手

每轮把状态为 Alive/Suspect（不含自己）的成员按编号排序，交给可注入的
`ShuffleFunc`（集群测试显式注入 `swim.IdentityShuffle`，即恒等函数），
依次探测；一轮遍历完后，下一轮重新排序、重新洗牌
（`TestShuffleOrderPerRound` 校验每轮输入都是新排序的切片且顺序生效）。

间接助手在“编号环”上选取：环为当前 Alive+Suspect 成员（含自己与目标）的
有序列表，从目标位置向后走环，跳过目标自己与本节点自己，取满 3 个；不足
则取全部符合条件者。五节点 A=1、B=2、C=3、D=4、E=5 中，A 探测 B 的助手
恰好是 C、D、E：

```
A --DirectProbe--> B            （A→B 单向丢包时无 Ack）
A --IndirectProbe--> C/D/E      （+300ms 后）
C/D/E --Probe--> B
B --Ack--> C/D/E                （B 回给代为探测的请求者）
C/D/E --IndirectAck--> A        （任一带回 B 的确认，B 本轮即存活）
```

该链路故障场景由 `TestOneWayLossIndirectConfirms` 端到端验证：A→B 单向
丢包、B→A 正常、其余链路正常时，A 始终不把 B 标为怀疑，并能在网络日志中
观察到 `IndirectProbe(A→C/D/E, target=B)` 与 `IndirectAck(C/D/E→A,
target=B)`。

### 怀疑超时（整数位运算，无浮点）

计时从**第一次标记 Suspect 的那一刻**开始；超时值按当时的 N（Alive 与
Suspect 成员数，含自己）计算一次，之后成员数变化不重算已有计时器；收到
更高 incarnation 的 Alive 会取消该计时器（内部测试
`TestSuspectTimerUsesMembershipAtMarkTime`、
`TestHigherIncarnationAliveCancelsSuspectTimer`）。

```
timeout(N) = 4 * ceil(log2(N)) * 1000ms,  其中 ceil(log2(N)) 最小取 1
ceilLog2MinOne(N) = max(1, bits.Len(uint(N-1)))
```

| N | `bits.Len(N-1)` 处理 | 因子 | 超时 |
| --- | --- | --- | --- |
| 2 | `bits.Len(1)=1` | 1 | **4s** |
| 5 | `bits.Len(4)=3` | 3 | **12s** |
| 8 | `bits.Len(7)=3`（恰为 2 的幂） | 3 | **12s** |
| 9 | `bits.Len(8)=4` | 4 | **16s** |
| 100 | `bits.Len(99)=7` | 7 | **28s** |

五节点场景中 A 在 `t=1000ms` 把 B 标 Suspect（N=5，窗口 12s），故
`t=13000ms` 定时器到期宣告 Dead（`TestFullIsolationTimeline` 断言事件时间戳
恰为 1000ms 与 13000ms）。

### 状态覆盖规则（唯一的合并入口）

每条记录是 `(State, Incarnation)`。所有入口——gossip 搭载更新、本地周期判定、
反驳、加入全量表——都经过同一张规则表 `applyUpdate`：

| 本地 \  incoming | `Alive(i)` | `Suspect(i)` | `Dead(i)` |
| --- | --- | --- | --- |
| `Alive(j)` | 接受 iff `i > j` | 接受 iff `i >= j` | 接受 iff `i >= j` |
| `Suspect(j)` | 接受 iff `i > j` | 接受 iff `i > j` | 接受 iff `i >= j` |
| `Dead(j)` | 接受 iff `i > j` | 忽略 | 忽略 |

其余更新一律忽略。规格点名的例子全部有测试
（`TestCoverageRulesTable`、`TestSpecWorkedRuleExamples`）：

- 本地 `Alive(5)` 收到 `Suspect(5)`：`5 >= 5`，**接受**，变为 `Suspect(5)`；
- 本地 `Suspect(5)` 收到 `Alive(5)`：要求严格更大，**忽略**；收到
  `Alive(6)`（`6 > 5`）**接受**；
- 本地 `Dead(5)` 收到 `Alive(5)`：`5 > 5` 不成立，**忽略**（陈旧 Alive
  不能让 Dead 复活）；收到 `Alive(6)` **接受**（真正更高的 incarnation）。

#### 自反驳与同周期去重

被怀疑/宣告死亡的成员收到**针对自己**的 `Suspect(i)`/`Dead(i)` 时，不走普通
合并，而是：若 `i >= 自己当前 incarnation`，把自己的 incarnation 设为
`i+1`、状态回到 Alive，并把 `Alive(i+1)` 放入搭载队列广播；若 `i` 更小则
忽略。

反驳后本地 incarnation 立即变成 `i+1`，同一周期内再收到**相同**的
`Suspect(i)` 时 `i < 当前 incarnation`，直接忽略——因此不会重复递增
（`TestSelfRebuttalDedup` 断言只有一次 `Alive(2)` 反驳事件）。

#### 两个到达次序的栅栏测试

对同一成员的 `Suspect(1)` 与 `Alive(2)`，无论谁先到达，最终都是
`Alive(2)`；`Suspect(2)` 与 `Alive(2)` 任意次序到达，最终都是 `Suspect(2)`
（后者因为 `Suspect(2)` 覆盖 `Alive(2)` 用 `>=`，而 `Alive(2)` 覆盖
`Suspect(2)` 用 `>` 不成立）。`TestArrivalOrderConvergence` 用两参与栅栏
把两条消息都拦在栅栏处会合，再按每种排列显式放行，不依赖网络固定投递顺序。

### 搭载队列与重传上限

每个出站消息最多搭载 4 条更新。队列按**目标成员**去重：同一成员的新更新
替换旧项、发送次数清零、并获得新的入队序号。选择策略：先按“已发送次数”
升序，次数相同按入队先后（FIFO），取前 4。

规格给出的例子（`TestQueueSelectionExample` 原样固化）：队列中 `u1..u6`
的已发送次数依次为 `2,0,5,0,1,1`，排序键为

```
u2(0,seq2) < u4(0,seq4) < u5(1,seq5) < u6(1,seq6) < u1(2,seq1) < u3(5,seq3)
```

本次选中 **`u2, u4, u5, u6`**。

每条更新每个队列代次最多被搭载

```
maxCarries(N) = 3 * ceil(log2(N+1)) = 3 * bits.Len(uint(N))
```

次（计数达到上限即出队；替换会开启新代次）。用 `bits.Len` 正好避开 7/8
浮点对数边界错误（`TestGossipRetransmitLimitValues`）：

| N | `bits.Len(N)` | 上限 |
| --- | --- | --- |
| 1 | 1 | **3** |
| 7 | 3 | **9** |
| 8 | 4 | **12** |
| 100 | 7 | **21** |

怀疑中的成员每个周期末若仍无确认，会用其当前记录刷新该成员的队列代次
（重置计数与入队序），使 Suspect 公告在整个怀疑窗口内持续靠搭载传播；
但怀疑计时器本身不重置。所有出站消息的 `len(Updates) <= 4` 在每个端到端
场景中都被扫描断言。

### Dead 记录保留 5 分钟

Dead 记录保留 `5min`：期间上述规则挡住陈旧更新；到期由保留定时器删除记录
并移除其队列项（`TestDeadRetentionAndStaleAlive` 验证 5 分钟前后的存在性、
陈旧 `Alive(0/1)` 被拒；`TestRevivalFromDeadCancelsRetentionTimer` 验证
`Dead(5) → Alive(6)` 会取消删除定时器）。

### 加入时全量同步：选型与论证

新节点调用 `Node.Join(seed)`：向种子发 `MsgSyncRequest`（消息的 `Updates`
携带自己的 `Alive(self, inc)` 用于注册），种子在应用该记录后返回
`MsgSyncResponse{Table: 完整成员表}`（含种子已知的全部 Alive/Suspect/Dead
记录与元数据长度之外的元数据）。

**定下的做法：全量表与搭载增量共用同一套覆盖规则 `applyUpdate`**
（`Node.onSyncResponse` 逐条走 `acceptUpdate`），而不是用表整体覆盖本地。

论证：

1. 种子的完整表只是它自己 gossip 视图的快照，而 gossip 视图天然可能滞后；
   加入者在 Join 之前/期间也可能已经通过搭载拿到过更新的 incarnation。
   协议全局的新旧次序只有一套语言——`(State, Incarnation)` 覆盖规则。全量
   同步若另开“整表覆盖”的口子，就会出现同一更新经 gossip 时被规则挡住、
   经快照却能回退状态的矛盾，收敛方向不再单调。
2. 共用规则后，任何入口都不会把更新的记录降级：快照中真正更新的条目立即
   生效（新成员直接建记录），陈旧条目被忽略并由后续周期探测与搭载 gossip
   修补；元数据随被接受的表条目更新。
3. 代价是：若快照整体比本地旧，Join 本身不带来收敛加速——但这正是“陈旧
   快照”应有的结果；正常情况下种子表包含加入者尚未收到的条目，规则不阻止
   它们落地。

**另一种做法（直接用表覆盖本地）在哪个输入上出错**：设本地已经通过搭载
传播知道 `B = Alive(5)`，而种子返回的快照里是陈旧的 `B = Suspect(4)`
（例如种子长期没收到 `Alive(5)`）。整表覆盖会把 B 从 `Alive(5)` 回退成
`Suspect(4)`，随后还可能据此错误地武装怀疑计时器；共用规则下
`Suspect(4)` 覆盖 `Alive(5)` 要求 `4 >= 5`，不成立，更新被忽略，B 保持
`Alive(5)`。更严重的同类输入是快照 `B = Dead(4)` 遇上本地 `Alive(5)`：
覆盖会直接把一个存活成员误判为死亡；规则下 `Dead(4)` 覆盖 `Alive(5)` 要求
`4 >= 5`，同样被拒。该反例的端到端版本见
`TestJoinStaleSnapshotUsesCoverageRules`（种子表 `Suspect(4)`、加入者
预置 `Alive(5)`，Join 后仍为 `Alive(5)`）；正常全量加入的完整性见
`TestJoinFullSync`（6 节点表、种子注册新成员、随后 gossip 把新成员扩散到
全部节点）。

### 主动 Leave 与停止

- `Node.Leave()`：向所有已知成员发送独立的 `MsgLeave`，载荷是
  `Dead(self, currentInc)`（接收方在通用 piggyback 处理中按规则合并），
  然后取消全部定时器并进入 stopped；离开者不再探测、对之后收到的针对自己
  的 Suspect/Dead 一律忽略（不反驳）。
  见 `TestLeaveBroadcastsDeadAndStops`（断言两条 Leave、B/C 收到
  `Dead(1)` 事件、Leave 后 A 的出站计数冻结、不反驳）。
- `Node.Stop()`：不发离开公告，直接取消全部定时器、停止发送；测试用
  `FakeClock.Active()==0` 与“推进 10 分钟后网络发送数不变”证明无定时器/
  消息残留（`TestStopCancelsTimersAndFreezesGossip`）。核心无协程，故没有
  需要等待退出的后台 goroutine。

### 元数据保密

`Member.Metadata` 是不透明字节（可能含凭据）。对外事件 `swim.Event` 只有
`MetadataLen int`，没有元数据字段；`Event.String()` 只输出
`metadata_len=<n>`。库内所有日志只记录 `len(rec.Metadata)` 或消息条目计数，
从不打印元数据内容。集群测试给每个成员放入形如
`CREDENTIAL-SECRET-TOKEN-member-N` 的“凭据”，跑完所有场景后捕获每个节点
的日志并断言不含该秘密串（`assertLogsDontLeakMetadata`），Join 测试还断言
事件只携带正确的元数据长度。

## 五节点时间线验收场景

`TestRecoveryViaRebuttalBeforeFailure` 完整复现题述时间线（A=1…E=5，
初始 incarnation 均为 1，身份洗牌）：

1. `t=0` 周期开始，A 直接探测 B；B 与所有节点完全隔离，A→B 无确认；
   `t=300ms` A 经 C/D/E 间接探测，通往 B 的链路仍全部丢弃。
2. `t=1000ms` 周期末判定：A 把 B 标为 `Suspect(1)`，事件时间戳 1000ms，
   并按 N=5 武装 `12s` 怀疑定时器（截止 `13000ms`）。
3. 故障规则在 `t=11000ms` 放行所有触及 B 的流量；该边界的判定批次先完成，
   随后新一轮探针投递：A 发往 B 的探针搭载 `Suspect(1)`，B 收到后按自反驳
   规则把 incarnation 置为 2 并广播 `Alive(2)`（搭载在给 A 的 Ack 上）。
4. A 在 `t=11000ms` 应用 `Alive(2)`（`2 > 1`），发出
   `Suspect → Alive` 事件序列并取消 `13000ms` 的失败定时器；`Alive(2)`
   继续经搭载传播给 C/D/E，它们也取消各自的 B 失败定时器。
5. 推进到 `13000ms` 乃至再推进 20s：A 关于 B 的事件恰好是
   `Suspect(1)@1000ms`、`Alive(2)@11000ms`，**没有 Dead**，B 最终为
   `Alive(2)`。

对照的纯故障场景 `TestFullIsolationTimeline` 中 B 始终隔离：A 的事件序列
恰为 `Suspect(1)@1000ms`、`Dead(1)@13000ms`。

## API 速览

```go
clk := swim.NewFakeClock()
net := swim.NewMemoryNetwork(clk)

a := swim.NewNode(swim.Config{
    ID:          1,
    Clock:       clk,
    Transport:   net,
    Shuffle:     swim.IdentityShuffle, // 可选；nil 即恒等
    OnEvent:     func(e swim.Event) { /* e.ID / e.State / e.Incarnation / e.MetadataLen */ },
    Logf:        func(format string, args ...any) {}, // 只接收长度类信息
    Incarnation: 1,
    Metadata:    []byte("credential"),
    Members:     []swim.Member{ /* 受信引导表，五节点环 */ },
})
net.Bind(a)
a.Start()
// ... 测试驱动：clk.Advance(1000 * time.Millisecond)
// 新节点加入：
//   f := swim.NewNode(swim.Config{ID: 6, Clock: clk, Transport: net, ...}); net.Bind(f)
//   f.Start(); f.Join(1); clk.Advance(0) // 刷出时钟队列里的同步往返
// 优雅离开 / 清理：a.Leave() 或 a.Stop()
```

传输接口只有一个方法，内存网络之外可接任意实现：

```go
type Transport interface { Send(msg *Message) error }
type Clock interface {
    Now() time.Duration
    After(d time.Duration, fn func()) Timer
}
type Timer interface { Stop() bool }
```

## 测试与规格条目对照

| 规格要求 | 测试 |
| --- | --- |
| 覆盖规则全表与三个点名例子 | `TestCoverageRulesTable`、`TestSpecWorkedRuleExamples` |
| 怀疑超时取值（2/5/8/9/100）与位运算 | `TestSuspectTimeoutValues`、`TestCeilLog2MinOne` |
| 超时 N 取标记时、不重算；高 Inc Alive 取消 | `TestSuspectTimerUsesMembershipAtMarkTime`、`TestHigherIncarnationAliveCancelsSuspectTimer` |
| 重传上限（1/7/8/100） | `TestGossipRetransmitLimitValues` |
| 队列 u1..u6 选择、替换重置、上限 | `TestQueueSelectionExample`、`TestQueueReplacementResetsCountAndOrder`、`TestQueueMarkSentAndCap` |
| 环上间接助手 C/D/E 与排除/小环 | `TestIndirectHelpersCanonicalRing`、`TestIndirectHelpersExclusionsAndSmallRing` |
| 洗牌注入、每轮重排 | `TestShuffleOrderPerRound` |
| 999/350/1000 边界与判定先于确认 | `TestBoundaryAck999And1000` |
| 两种更新次序的栅栏构造 | `TestArrivalOrderConvergence` |
| 自反驳与同周期去重、Dead 自反驳 | `TestSelfRebuttalDedup` |
| A→B 单向丢包、间接带回确认、B 不被怀疑 | `TestOneWayLossIndirectConfirms` |
| 全隔离 1000 怀疑 / 13000 失败 | `TestFullIsolationTimeline` |
| 11000 恢复、Alive(2) 反驳、13000 前复活、无失败 | `TestRecoveryViaRebuttalBeforeFailure` |
| 加入全量同步、元数据长度、后续扩散 | `TestJoinFullSync` |
| 全量表共用规则与陈旧快照反例 | `TestJoinStaleSnapshotUsesCoverageRules` |
| Dead 保留 5 分钟、陈旧 Alive 拒绝、复活取消清理 | `TestDeadRetentionAndStaleAlive`、`TestRevivalFromDeadCancelsRetentionTimer` |
| Leave 广播 Dead、停止不反驳、发送冻结 | `TestLeaveBroadcastsDeadAndStops` |
| Stop 无定时器/消息残留 | `TestStopCancelsTimersAndFreezesGossip`、`TestStopCancelsTrackedTimersAtNodeLevel` |
| 元数据不入事件字符串/日志 | `TestEventStringDoesNotContainMetadata`、集群 `assertLogsDontLeakMetadata` |
| 每消息搭载 ≤4 条 | 各集群场景 `assertPiggybackBound` |
| 假时钟同刻排序/取消/回调中调度 | `TestFakeClockDeadlineOrderAndTieBreak`、`TestFakeClockCancel`、`TestFakeClockTimerScheduledDuringCallback` |
