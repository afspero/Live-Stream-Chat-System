# Live-Stream-Chat-System

> 基于 Go 的高并发实时直播弹幕后端系统 —— 聚焦长连接并发模型、慢客户端背压隔离、抗广播风暴、中间件削峰落盘与 `pprof` 性能调优。

<p align="left">
  <img src="https://img.shields.io/badge/Go-1.27-00ADD8?style=flat&logo=go" alt="Go" />
  <img src="https://img.shields.io/badge/Framework-Gin-008ECF?style=flat" alt="Gin" />
  <img src="https://img.shields.io/badge/Protocol-WebSocket-4A154B?style=flat" alt="WebSocket" />
  <img src="https://img.shields.io/badge/Cache%20%26%20PubSub-Redis-DC382D?style=flat&logo=redis&logoColor=white" alt="Redis" />
  <img src="https://img.shields.io/badge/MQ-Kafka-231F20?style=flat&logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/Storage-MySQL-4479A1?style=flat&logo=mysql&logoColor=white" alt="MySQL" />
</p>

---

## 项目定位

真实大流量直播间弹幕系统的核心难点不在 CRUD，而在于四个高并发工程问题：

1. **多房间并发隔离**：如何避免单一大锁拖垮全服，并在空房间时安全回收 Goroutine 与内存？
2. **慢客户端背压隔离**：单房间混入弱网/卡死客户端时，如何保证绝不阻塞同房间其他正常观众？
3. **抗广播风暴与 GC 抖动**：热点大房间高频弹幕下，如何降低系统调用频次、堆内存分配与 P99 延迟？
4. **跨节点扩展与削峰落盘**：如何支撑多实例水平扩容，并在数据库抖动时不阻塞实时广播且保证落库幂等？

---

## 界面展示

> **B站 × Apple 极简白昼风格直播弹幕室**（纯单文件零构建依赖，[web/index.html](./web/index.html) 开箱即用）

![LiveHouse 直播弹幕室界面展示](./docs/ui_preview.svg)

- **大厂直播间沉浸体验**：分段式多房间快速切换、防重叠多轨道弹幕飘屏（支持开关 / 透明度 / 字号调节）、自己弹幕高亮边框、限流顶部磨砂 Toast 提示。
- **全链路能力联动**：进房自动调 `GET /api/history` 加载历史弹幕并展示 Redis/MySQL 分割线；实时计算端到端 RTT 延迟与吞吐速率；支持一键「⚡ 连发 10 条（测 Lua 限流）」、切换「🛠️ 帧日志」与直达 `pprof`。

---

## 系统架构

### 1. 宏观 5 层架构全貌（L1 ~ L5 全部落地）

![Live-Stream-Chat-System 宏观分层架构图](./docs/macro_architecture.svg)

> 🖱️ **宏观交互版**：[在线预览 `macro_architecture.html`](https://htmlpreview.github.io/?https://github.com/afspero/Live-Stream-Chat-System/blob/main/macro_architecture.html) · [查看源码](./macro_architecture.html)

### 2. 微观流程架构（Day 1 ~ Day 7：Redis + Kafka + MySQL 全链路）

![Live-Stream-Chat-System 微观流程架构图](./docs/architecture_diagram.svg)

> 🖱️ **微观交互版（支持点击按钮高亮 6 条核心链路 & 点击模块查看源码职责）**：
> [在线预览 `architecture_diagram.html`](https://htmlpreview.github.io/?https://github.com/afspero/Live-Stream-Chat-System/blob/main/architecture_diagram.html) · [查看源码](./architecture_diagram.html)（克隆仓库后直接用浏览器双击打开体验最佳）

<details>
<summary>展开查看完整演进目标架构（含 Day 4C ~ Day 14：Pub/Sub + Kafka + MySQL）</summary>

```mermaid
flowchart LR
    Client["观众客户端 (WebSocket)"] --> Gateway["接入层 (/ws & /api/history)"]
    Gateway --> NodeA["Go 弹幕节点 A (Gin + Hub/Room)"]
    Gateway --> NodeB["Go 弹幕节点 B (Gin + Hub/Room)"]

    NodeA --> Guard["风控层: Redis Lua 限流 + AC 自动机敏感词"]
    Guard --> Room["Per-Room 事件循环 (背压隔离 + 100ms 批量聚合)"]

    NodeA -- "跨节点 Publish" --> RedisPubSub["Redis Pub/Sub"]
    RedisPubSub -- "实时 Subscribe" --> NodeB
    NodeA -- "最近 100 条热弹幕" --> RedisList["Redis List"]

    NodeA -- "异步削峰写入" --> Kafka["Kafka (danmaku_events)"]
    Kafka --> Consumer["Consumer 服务 (批量 + 幂等消费)"]
    Consumer --> MySQL["MySQL (danmaku_messages)"]
```

</details>

---

## 核心工程设计

### 已实现并验证（Core Engine + Redis 三件套 + Kafka/MySQL 削峰落盘）
- **Hub + Per-Room 无锁事件循环**：每个活跃直播间独立运行 `Room.Run()` 协程管理房内 `clients` 集合，消除跨房间锁竞争；`Hub` 采用 `sync.RWMutex` Double-Check 懒创建房间。
- **独占读写双协程（`ReadPump` / `WritePump`）**：严格遵守 `gorilla/websocket` 单读单写并发约束，所有下行帧、Ping 心跳、Close 帧统一收口至 `WritePump` 串行发送。
- **慢客户端非阻塞背压**：每个客户端配独立带缓冲写队列（`256` 帧），广播时通过 `select + default` 非阻塞投递，队列满则原子计数并丢弃溢出普通弹幕，绝不阻塞 `Room.Run()`。
- **心跳保活与零 Goroutine 泄漏**：`SetReadLimit`（4KB）防大包攻击，`SetReadDeadline` + `SetPongHandler` 自动续期与超时踢出僵死连接；写通道关闭权唯一收口在 `Room.Run()`，配合 `done` 通道与 `Hub.Join` 重试实现无竞态空房间自动回收。
- **Redis 热弹幕缓存 + `/api/history` + Cache-Aside 回源（4A / 5D）**：使用 `Pipeline` 将 `LPUSH` + `LTRIM 0 99` + `EXPIRE` 合并为 1 次网络 RTT 写入 `danmaku:recent:{room_id}`；`/api/history` 通过 `FallbackHistoryReader` 优先查 Redis，未命中时自动回源 MySQL 并回填 Redis，最后以 `json.RawMessage` 零重编响应。
- **Redis Lua 滑动窗口防刷屏限流（4B）**：基于 Redis `ZSet` + 原子 Lua 脚本（`EVALSHA` 缓存 + `atomic.Uint64` 防同毫秒覆盖）实现单用户每 3 秒最多 5 条发言限制；超频仅单播提醒发送者本人，Redis 抖动时自动 Fail-Open 降级。
- **Redis Pub/Sub 跨节点实时互通（4C）**：每房间按需订阅 `danmaku:pubsub:room:{room_id}`（先 `Receive` 确认订阅防首条漏包，空房退出时 `defer cancelSub()` 自动退订防泄漏）；发布失败自动降级本地广播，支持 `:8080` / `:8081` 多节点水平扩展。
- **Kafka 异步削峰 + 独立 Consumer 批量幂等落盘 MySQL（5A ~ 5D）**：
  - 服务端统一生成时间有序 **UUID v7 `msg_id`**（防伪造）并由 `franz-go` 异步 `Produce`（`20ms` Linger 微批 + `AllISRAcks` + `Key=room_id` 保同房间分区有序），停机时监听信号优雅 `Flush`；
  - 独立进程 `cmd/consumer` 禁用自动提交 Offset，以动态超时 `PollRecords` 单协程实现「满 100 条或满 500ms」双触发，调用 GORM 批量 `INSERT IGNORE`（`uk_msg_id` 唯一索引幂等去重），落库成功后再手动 `CommitUncommittedOffsets`；MySQL 宕机时扣住 Offset 指数退避重试，恢复后不丢不重。
- **接口解耦与可观测性**：`ws` / `mq` / `api` 核心层全部通过 Go 隐式接口解耦，内置 `net/http/pprof` 端点与自适应端口的可视化弹幕飘屏调试台（`web/index.html`）。

### 演进中（Performance & Benchmark）
- **广播风暴与 GC 调优**：100ms 时间窗口批量聚合推送、`sync.Pool` 序列化缓冲复用、手写 AC 自动机敏感词过滤。
- **压测与量化报告**：自研多房间并发压测器 `cmd/bench`，输出优化前后 `pprof` 火焰图、QPS、P99 延迟与 GC 对比表。

---

## 快速开始

### 前置依赖
- Go `1.22+`（本机验证版本：`Go 1.27.3`）
- Docker Desktop（一键拉起 Redis）
- 可选热重载工具：`air`（`go install github.com/air-verse/air@latest`）

### 启动服务

```bash
# 1. 一键拉起 Redis 7 + MySQL 8.4 (:3307) + Kafka 3.9 KRaft (:9092)
docker compose up -d

# 2. 终端 1：启动 WebSocket 接入节点（默认 :8080）
go run ./cmd/server

# 3. 终端 2：启动独立 Kafka 批量落盘消费端
go run ./cmd/consumer

# 可选：再起一个 :8081 节点验证多实例跨端口实时互通与并发生产
go run ./cmd/server -addr :8081
```

启动后访问：
- **弹幕调试台**：`http://localhost:8080`（切换「JSON (Day 2+)」模式，点「连发 10 条」可直接体验 Lua 限流拦截）
- **热弹幕历史接口**：`http://localhost:8080/api/history?room_id=1001&limit=20`
- **Goroutine 实时观测**：`http://localhost:8080/debug/pprof/goroutine?debug=1`

---

## WebSocket 通信协议

**连接地址**：

```text
ws://localhost:8080/ws?room_id=1001&user_id=101
```

**客户端上行 JSON**：

```json
{
  "content": "666 前排围观",
  "color": "#ffffff",
  "sent_at": 1765692000000
}
```

**服务端校验并广播 JSON**（强制覆盖权威 `msg_id`、`room_id`、`user_id` 防伪造，并打服务端时间戳 `created_at`）：

```json
{
  "msg_id": "019b2a10-7c4e-7b21-8f0a-9c8d7e6f5a4b",
  "room_id": 1001,
  "user_id": 101,
  "content": "666 前排围观",
  "color": "#ffffff",
  "sent_at": 1765692000000,
  "created_at": 1765692000012
}
```

---

## 自动化测试验证

```bash
go test -v -count=3 ./...
```

当前核心并发验收用例均已通过：

| 测试用例 | 验证场景 | 结果 |
| :--- | :--- | :--- |
| `TestRoomBroadcastAndIsolation` | 同房间广播、跨房间隔离、防伪造 `room_id`/`user_id` | PASS |
| `TestSlowClientBackpressure` | 同房间存在完全不读的慢客户端，正常客户端连发 400 条弹幕 | PASS（~13-20ms 全收完，零阻塞） |
| `TestConcurrentConnectDisconnectNoGoroutineLeak` | 50 并发长连接跨 5 房间高频进出与空房间回收 | PASS（Goroutine `3 → 3`，零泄漏） |
| `TestHeartbeatTimeoutDisconnectsDeadClient` | 模拟拔网线（忽略 Ping 不回 Pong）触发超时踢出 | PASS（自动断开并回收房间） |
| `TestHistorySaveAndFetchAPI` | 弹幕写入热缓存上限裁剪 + `GET /api/history` 时间正序返回 | PASS |
| `TestRateLimitBlocksBurstAndNotifiesSenderOnly` | 超频连发拦截、仅发送者收到限流提示、同房观众与历史缓存零污染 | PASS |
| `TestCrossNodePubSubBroadcastAndUnsubscribe` | 模拟双节点跨实例互通、零重复推送、离线后房间回收且订阅数归零 | PASS |
| `TestMsgIDOverrideAndKafkaEventPublishing` | 强制生成唯一 UUID v7 覆盖伪造 `msg_id`、异步投递 Kafka、限流拦截不发 MQ | PASS |
| `TestFallbackHistoryReaderBackfillsRedisOnCacheMiss` | Redis 未命中时自动回源 MySQL 并按时间正序回填缓存 | PASS |
| `TestConsumerBatchSizeFlushAndIdempotentDedup` | 满批立刻写库 + 同批重复 `msg_id` 幂等跳过 + 精确 1 次 Offset 提交 | PASS |
| `TestConsumerFlushIntervalTimerAndSkipMalformed` | 未满批 60ms 定时触发刷盘 + 自动跳过损坏 JSON 毒丸消息 | PASS |
| `TestConsumerRetryOnMySQLFailureHoldsOffset` | 模拟 MySQL 连续宕机期间扣住 Offset 退避重试，恢复后零丢失落盘 | PASS |
| `TestConsumerGracefulShutdownFlushesRemaining` | 停机信号触发内存缓冲残余弹幕优雅刷盘与 Offset 提交 | PASS |
| `TestRecordMessageRoundTrip` | `ws.Message` 与 `repo.DanmakuRecord` 毫秒时间戳与默认色无损互转 | PASS |

---

## 项目目录结构

```text
Live-Stream-Chat-System/
├── cmd/
│   ├── server/
│   │   ├── main.go                    # 接入节点入口（85 行）：依赖装配 + 优雅停机
│   │   └── main_test.go               # 9 项核心并发/背压/心跳/缓存/限流/跨节点/MQ/回源测试
│   └── consumer/
│       └── main.go                    # 独立 Kafka 批量落盘消费端入口（55 行）
├── internal/
│   ├── api/
│   │   └── router.go                  # Gin 路由（/ws、/api/history、pprof）与 Cache-Aside 回源
│   ├── ws/
│   │   ├── hub.go                     # 全局房间管理（Double-Check + 依赖注入接口）
│   │   ├── room.go                    # 单房间无锁事件循环、按需订阅退订与背压分发
│   │   ├── client.go                  # 独占 ReadPump / WritePump、UUID v7、限流与心跳保活
│   │   └── message.go                 # 弹幕消息协议结构体
│   ├── cache/
│   │   ├── redis.go                   # Redis 客户端初始化与启动 Ping 校验
│   │   ├── history.go                 # Redis List Pipeline 热弹幕存储与正序读取
│   │   └── pubsub.go                  # Redis Pub/Sub 跨节点发布与防泄漏订阅
│   ├── guard/
│   │   └── ratelimit.go               # Redis ZSet + Lua 原子滑动窗口限流器
│   ├── mq/
│   │   ├── producer.go                # franz-go 异步微批生产者（按 room_id 分区 + 优雅 Flush）
│   │   ├── consumer.go                # 单协程双触发批量消费者（手动 Offset + 指数退避 + 优雅停机）
│   │   └── consumer_test.go           # 4 项批量落库/幂等/宕机重试/停机刷盘单测
│   └── repo/
│       ├── mysql.go                   # GORM MySQL 连接池与探活初始化
│       ├── danmaku.go                 # danmaku_messages 表模型、批量 INSERT IGNORE 与回源查询
│       └── danmaku_test.go            # 协议与持久化模型转换单测
├── docs/
│   ├── ui_preview.svg                 # GitHub 首页直出白昼直播间界面展示矢量图
│   ├── macro_architecture.svg         # GitHub 首页直出宏观 5 层架构矢量图
│   └── architecture_diagram.svg       # GitHub 首页直出微观流程架构矢量图
├── web/
│   └── index.html                     # B站 × Apple 极简白昼风格实时直播弹幕室
├── macro_architecture.html            # 本地/在线交互式宏观分层架构图
├── architecture_diagram.html          # 本地/在线交互式微观流程架构图
├── docker-compose.yml                 # 一键启动 Redis 7 + MySQL 8.4 + Kafka 3.9 (KRaft)
├── .air.toml                          # air 热重载配置
├── PROJECT_PLAN.md                    # 14 天架构与压测演进手册
├── TASKS.md                           # 每日里程碑清单
└── DEVLOG.md                          # 踩坑与性能排查日志
```

---

## 开发路线图

- [x] **Day 1**：Gin + WebSocket 最小回显闭环与可视化调试台
- [x] **Day 2**：内存 `Hub` + `Room` 多房间隔离广播与身份防伪造
- [x] **Day 3**：读写双协程 + 慢客户端非阻塞背压 + Ping/Pong 心跳 + 空房间零泄漏回收 + `pprof`
- [x] **Day 4A**：Docker Redis 7 + 热弹幕缓存（Pipeline）+ `GET /api/history`（`json.RawMessage`）
- [x] **Day 4B**：Redis ZSet + Lua 原子滑动窗口限流器（超频单播提示 + Fail-Open 降级）
- [x] **Day 4C**：Redis Pub/Sub 跨节点广播（`:8080` / `:8081` 双端口互通与零泄漏退订）
- [x] **Day 6~7**：Kafka 3.9 (KRaft) + `franz-go` 异步削峰 + 独立 `cmd/consumer` 批量幂等落盘 MySQL 8.4 + Cache-Aside 回源
- [ ] **Day 8~10**：100ms 批量聚合广播 + `sync.Pool` 缓冲复用 + 手写 AC 自动机敏感词过滤
- [ ] **Day 11~14**：自研压测工具 `cmd/bench` + `pprof` 火焰图调优与优化前后对比报告
