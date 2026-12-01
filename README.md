# GroupFerry

GroupFerry 是一个用于实验网络的组播监听关系管理与接收者复制服务。它在普通用户权限下通过两个回环 UDP 端口运行：控制端口接收带校验和的 v1/v2 二进制成员报告，数据端口接收带组和源元数据的数据报，再按照接口成员、接收端世代、INCLUDE/EXCLUDE 源过滤和查询时钟生成不可变复制计划。每次交付都绑定计划代，运维侧能区分合法过滤、成员超时、转发失败和晚到旧回执。

本仓只拥有“谁可以接收这个来源发往这个组的数据”这一权威状态。它不计算单播路径，不做 QoS 调速，也不持久化消息消费偏移。

## 目录

- `control`：v1/v2 二进制控制帧、CRC 校验、未知 v2 记录保真和 64 序号重放窗。
- `listeners`：接口/组/接收端成员，成员世代、查询代、租约、变更原因和 v1/v2 快照。
- `filters`：INCLUDE/EXCLUDE 规则、增量源记录、裁决证据和整代复制计划。
- `queries`：一般查询、指定组查询、最后成员探测、重查合并、手动时钟和持久待办。
- `forward`：计划原子发布、数据帧、内存或真实回环 UDP 投递、代际回执日志，以及上游切换期间的窗口化跨入口重叠去重守卫 `OverlapGuard`。
- `monitor`：计划/权威成员/实际回执对账，差异分类和有界历史汇总；区分“另一入口已交付”与“本入口漏送”。
- `cmd/groupferry`：服务、普通演示、S11 重叠切换演示（`overlap-demo`）和帧检查入口。
- `examples`：v1 真实存量形态和重叠监听场景。

## 快速运行

```bash
go test ./...
go run ./cmd/groupferry demo -json
go run ./cmd/groupferry overlap-demo   # 两个入口 + 共享重叠守卫的切换场景
go run ./cmd/groupferry serve \
  -control 127.0.0.1:7351 \
  -data 127.0.0.1:7352 \
  -receivers alpha=127.0.0.1:7451,beta=127.0.0.1:7452
```

`serve` 只接受回环监听地址与回环接收端，避免测试服务意外暴露到外部网络。控制端的响应是 JSON 回执；数据端响应包含实际采用的计划代、逐接收端回执和对账差异。数据面仍复制原始 UDP payload，响应不替代接收端看到的真实字节。

## 控制语义

v1 报告没有接收端世代或源列表，加载时映射到 `legacy:<interface>`，默认任何源可用。v2 报告以 `interface/group/receiver` 为成员键，并携带成员代、查询代和序号：

- 更高成员代代表同名接收端的新会话，旧会话的延迟报告不能延长新会话租约。
- 同一代的重传由序号窗识别；事务提交失败时不会提前占用序号。
- INCLUDE 只允许列出的来源，EXCLUDE 允许未列出的来源；换代成员不会继承旧过滤器。
- 一个多记录控制帧先完成 CRC、长度、组地址和源地址检查，再进入服务锁，畸形尾记录不会留下前半帧成员。
- v2 不认识的记录保留原始字节，代理读写不会破坏新版本扩展。

## 查询、离开与超时

显式离开不会立即删除成员。查询调度器创建有界的最后成员探测，最后一次等待结束仍未看到新一代响应才按精确成员/查询代删除。刷新会取消旧探测；旧定时器即使与刷新同刻运行，也无法删除代际不匹配的新成员。一般查询、组查询和对账重查分别有独立作用域，同一差异的重复重查请求会合并。

持久查询记录保存“距当前还有多久”而不是旧进程的单调时钟值。v1 成员样本同时保留历史墙钟截止时间；迁移时从旧保存时刻计算剩余租约，并受配置上限约束，主机时钟跳变不会把历史成员永久续活。

## 复制与对账

源过滤器从权威成员快照构建完整 `Plan`，`PlanStore` 在一个临界区内替换整代。数据入口按接口、组、源查找计划，每个数据报 ID 在同一计划代只产生一次业务效果。一个接收端关闭只生成该接收端的失败回执，不阻止其他合格接收端收包。

对账器只把计划中的接收端计为期望收件人；因源过滤未入计划的接收端不会误报为丢包。晚到回执若属于旧计划，会同时留下“当前缺收”和“旧回执”两条可区分证据，不能用历史成功掩盖当前漏送。计划仍有接收端而权威成员已经为空时，报告 `orphan-plan`，调用方可以请求一次合并的对账查询。

## 上游切换与重叠窗口

上游切换期间，同一生产者的数据报可能在两个入口各到达一次，而两个入口各自计划的收件人可以不同。GroupFerry 用两个入口共享的 `forward.OverlapGuard` 实现配置重叠窗口内的跨入口去重：

- 去重身份是三元组 `(生产者, 数据报 ID, 接收端)`。生产者取 `Datagram.Producer`（另有 `ProducerID`/`ProducerKey` 别名），为空时回退到数据帧源地址 `Source`；相同数据报 ID 但生产者不同的两条数据报使用不同键，互不影响。
- 守卫只记录**成功交付**的接收端。投递失败不写守卫，因此第一个入口对某接收端失败时，第二个入口仍会尝试并可以成功。
- 窗口边界是闭区间：`now - deliveredAt <= window` 仍算重叠窗口内；超过窗口后同一三元组允许再次交付。
- 第二个入口遍历计划时，若某接收端在守卫中命中对端的成功记录，就不再调用 sink，而是生成 `Status="skipped"` 的回执，并置 `CrossIngress/Suppressed/Duplicate` 与 `DeliveredBy/PeerIngress/OtherIngress` 等对端入口证据（`PeerDeliveredAt` 为对端交付时刻）。
- 由此得到计划交集语义而无需计算两个计划的交集：两个计划共同允许的接收端在两个入口合计恰好成功一次；仅第二个计划允许的接收端没有守卫记录，照常收到；仅第一个计划允许的接收端不会被第二个入口触碰。到达顺序无关——先到的入口就是“对端”。
- `OverlapGuard` 自带互斥锁，支持惰性过期、`Prune/PruneAt` 主动清扫、`Snapshot/Reset/Len`；条目上限默认 65536，超限时先删除过期项再按最旧交付淘汰。时钟可注入：`NewOverlapGuardWithClock(window, clockFn)`、`NewOverlapGuardClock(window, Clock)` 或 `OverlapConfig{Window, Clock, MaxEntries}`；`NewOverlapGuard(args...)` 同时接受时长、时钟和配置。

接线方式：让两个 `Service` 的 `ServiceConfig.Overlap` 指向同一个守卫，并分别设置 `Ingress`（`IngressID`/`IngressName` 为别名）；若只配置 `OverlapWindow`/`DedupWindow` 而不提供守卫，服务会创建一个私有守卫。底层也可以直接用 `forward.NewIngressEngine(store, sink, clock, ingress, guard)`（别名 `NewOverlapEngine`）为两个入口各建一个引擎。根包 `groupferry` 重新导出了 `OverlapGuard`、`OverlapKey`、各构造函数与对账类别常量，跨包词汇与规范类型完全同一。

对账必须把“已由另一入口交付”与“本入口漏送”分开：

- `cross-ingress-delivered`（`monitor.GapCrossIngressDelivered`，另有 `GapDeliveredByOtherIngress`/`GapOverlapDuplicate` 等同值别名）：计划内接收端的回执带有跨入口证据，说明接收端确实收到了数据，只是经由另一个入口。该差异是良性证据，报告计入 `CrossIngress`（别名计数 `CrossDelivered`、`PeerDelivered`、`Suppressed`、`Duplicates`），**不会**计入 `Missing`。
- `missing-delivery`（`monitor.GapMissingDelivery`）：计划内接收端连当前计划代的回执都不存在，才是本入口的真实漏送，计入 `Missing`。
- 没有任何跨入口证据的裸 `skipped` 回执仍归 `failed-delivery`；带专用重叠状态拼写（如 `cross-ingress-delivered`）或对端入口字段的回执同样会被识别为跨入口交付。

数据端口 JSON 回复在 `result` 与 `gaps` 之外提供 `cross_ingress`（及驼峰/别名键）、`missing`、`delivered`、`expected` 等计数；跨入口差异的 JSON 形如 `{"Kind":"cross-ingress-delivered","Receiver":"beta","Ingress":"entry-new","PeerIngress":"entry-old","Producer":"producer-1"}`。

## 持久状态

监听成员、源过滤和查询待办各自采用版本化 JSON。成员快照和过滤快照通过同目录临时文件、文件同步和原子改名写入；`listeners.SnapshotStore` 提供 `after-encode`、`after-sync` 两个受控故障点。复制计划的 `before-swap`、`after-staging` 故障点证明失败发布不会暴露半成品。回执可写入仅追加 JSONL，再按 `datagram/plan/receiver` 去重读回。

`examples/v1-members.json` 是旧格式存量：包含缺失接收端身份、超长墙钟租约和 IPv4/IPv6 组。原生迁移测试确认确定性世代、接收端补全和租约上限。

## 原生验证范围

测试覆盖控制帧往返与损坏拒绝、未知记录保真、重放窗、成员换代、精确到期、快照中断、v1 恢复、INCLUDE/EXCLUDE、查询合并与最后成员窗口、计划发布中断、部分复制、数据帧、代际对账、完整源特定流程以及真实回环 UDP 控制/数据入口。S11 切换重叠另有 `zz_agent_*_test.go` 中的 `TestAgentS11*` 测试：共同收件人跨两入口恰好一次、第二入口独有收件人仍收到、同 ID 不同生产者隔离、窗口过期与闭区间边界、对端失败不抑制、到达顺序反转、守卫淘汰/快照/别名构造、对账中 `cross-ingress-delivered` 与 `missing-delivery` 的精确区分，以及两个真实 UDP 服务共享守卫的端到端 JSON 形状。故障入口属于产品测试接口，不会在默认服务中自动启用。

## 运行限制

- 默认只绑定 `127.0.0.1`，接收端注册地址也必须是回环地址。
- 单控制帧最多 1 MiB、4096 条记录、每条 4096 个来源；单数据 payload 最多 60 KiB。
- 这是实验网络组件，不操作主机 IGMP/MLD，也不需要特权 socket。二进制报告模拟成员控制语义，实际业务结果由回环 UDP 接收矩阵验证。
- 服务进程负责定期调用查询时钟推进与状态保存；库层提供确定性手动推进，便于复现查询/报告/数据同刻交错。
