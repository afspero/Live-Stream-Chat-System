# DEVLOG — 踩坑与性能排查日志

> 记录原则：**现象 → 排查工具/过程 → 根因 → 修复方案与效果**。这里沉淀的每一条记录，都是面试时的真实项目故事。

---

## Day 3 — 空房间回收竞态与慢客户端背压隔离

- **现象**：多客户端高频进出同一房间时，最后一个观众退出并销毁房间，新观众并发进入可能拿到了即将退出的旧 `*Room` 引用，造成注册阻塞或误删新房间。
- **根因**：`Hub.GetOrCreateRoom` 查到房间与 `Room.TryRegister` 之间存在极短并发窗口；同时旧房间回调 `removeRoom` 时可能晚于同名新房间重建。
- **修复与效果**：
  1. 空房退出时先 `close(r.done)`，`TryRegister` 监听 `<-r.done` 返回 `false`，由 `Hub.Join` 自动循环重试进入新房间；
  2. `Hub.removeRoom` 增加指针比对 `cur == target` 防止误删新房间；
  3. 50 并发连接进出压测后，Goroutine 严格回到基线（`3 → 3`），零泄漏。

---

## Day 6~7 — Kafka 异步削峰与 MySQL 宕机零丢失

- **现象**：如果 `Client.handleMessage` 同步写 MySQL，数据库抖动会直接拖死 `ReadPump` 与实时弹幕体验；而若 Kafka 开启自动提交 Offset，Consumer 崩溃或写库失败会导致消息永久丢失。
- **修复与效果**：
  1. 服务端生成时间有序 UUID v7 `msg_id` 作为全链路幂等键，`franz-go` 以 `room_id` 为 Partition Key 异步投递（不阻塞广播）；
  2. 独立 `cmd/consumer` 禁用自动提交，单协程动态超时 `PollRecords` 实现「满 100 条或 500ms」双触发批量 `INSERT IGNORE`，落库成功才手动 `CommitUncommittedOffsets`；MySQL 宕机时扣住 Offset 指数退避重试，恢复后不丢不重。

---

## Day 8~10 — AC 自动机零分配快路径 & `sync.Pool` 引用计数防踩脏

- **痛点 1（敏感词扫描分配与词库扩展）**：朴素 `strings.Contains` 遍历 1,000 词耗时 `25.98 µs/op`；且若一进来就做 `[]rune(text)`，99% 无敏感词弹幕也会产生无谓堆分配。
  - **方案**：手写基于 Trie + BFS `fail` 指针 + `maxLen` 后缀传播的 AC 自动机（只读无锁）；先用 `for _, r := range text` 零分配快路径扫描，命中后再转 `[]rune` 原地打码。
  - **实测效果**：1,000 词库无命中 **`530.3 ns/op`、`0 B/op`、`0 allocs/op`**（比朴素遍历快 **~49×**）。
- **痛点 2（`sync.Pool` 并发读写踩脏风险）**：100ms 批量聚合拼装 64 条弹幕每次分配 `12,288 B/op`；但不能在 `Room.fanout` 塞完 `client.send` 后立刻 `pool.Put`，否则在途 `WritePump` 还没写完网卡就会被下一批覆写，导致乱码和 `DATA RACE`。
  - **方案**：封装原子引用计数 `*Frame`（`Retain` / `Release`），分发前 `+1`、丢弃或分发结束 `-1`、`WritePump` 写完网卡 `-1`，最后一个归零的协程将其归还 `sync.Pool`（> 64KB 超大帧直接丢弃给 GC）。
  - **实测效果**：`BenchmarkEncodeBatch64` 从 `3,511 ns/op · 12,288 B/op · 1 allocs/op` 降至 **`722.5 ns/op · 0 B/op · 0 allocs/op`**（快 **~4.9×**，堆分配清零）。

---

## Day 11~14 — `cmd/bench` 广播风暴对比压测与 `pprof` 剖析

- **对比压测（3 房 × 200 观众 = 600 长连接，每房 10 发言人每 2ms 发压 5s）**：
  - **优化前（`-batch-window=0` 逐条直发）**：吞吐 `318,663 msg/s`，因单连接高频写满 256 缓冲触发背压丢包（送达率 `85.58%`），端到端 **P99 飙升至 `4,105 ms`**，每百万条堆分配 `12.49 MB`。
  - **优化后（`100ms/64条` 批量聚合 + `sync.Pool`）**：吞吐跃升至 **`1,956,310 msg/s`（6.14×）**，979.9 万条弹幕 **100.00% 送达**，下行 WS 帧从 164.7 万帧压缩至 15.3 万帧（`63.96 条/帧`），**P99 延迟从 `4,105 ms` 降至 `73 ms`（56× 改善）**，每百万条堆分配降至 `7.18 MB`（降 `42.5%`）。
- **2,000 并发长连接规模验证**：20 房 × 100 观众 262ms 全部建连成功，32 万条 100% 送达，全程 5 次 GC 总停顿仅 `0.53 ms`；全部断开后房间 `20 → 0`、Goroutine **`6 → 4,026 → 6`** 严格零泄漏。
- **`pprof` 剖析结论（500 并发 · 96.6 万 msg/s · P99 = 52ms）**：
  - CPU Top：`66.95%` 消耗在 OS 内核网络写（`internal/poll.(*FD).execIO` / `runtime.cgocall`），`Room.Run` / `SensitiveFilter` / `acquireBatchFrame` 全部跌出 Top 10；
  - Heap (`alloc_space`)：`batchFramePool` 在 580 万条分发中仅占 `1.02 MB (1.87%)`，证明池化帧在稳态下几乎零额外堆分配。
