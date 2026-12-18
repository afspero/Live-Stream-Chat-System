package ws

import (
	"context"
	"log"
	"sync/atomic"
	"time"
)

const (
	// defaultBroadcastBufSize 房间广播入口缓冲大小，削峰吸收瞬时并发上行弹幕
	defaultBroadcastBufSize = 256
	// DefaultBatchWindow 热点房间批量聚合推送的默认时间窗口（100ms）
	DefaultBatchWindow = 100 * time.Millisecond
	// DefaultMaxBatchSize 单帧最多聚合的弹幕条数（攒满即提前刷出，避免单帧过大）
	DefaultMaxBatchSize = 64
)

// Room 代表单个直播间，通过独立 goroutine（Run）串行管理房内所有连接与广播：
// 1) 不同房间各自独立循环，彻底隔离热点房间，消除跨房间锁竞争
// 2) 房内所有对 clients map 的读写均收口在 Run() 单协程内，天然无锁、无数据竞争
// 3) 支持「时间窗口 + 最大条数」双触发批量聚合广播，抗热点直播间广播风暴
type Room struct {
	id         int64
	clients    map[*Client]struct{} // 在线客户端集合（value 为 0 字节空结构体，模拟 Set）
	register   chan *Client         // 客户端进房通道
	unregister chan *Client         // 客户端退房通道
	broadcast  chan []byte          // 待广播消息通道

	batchWindow  time.Duration // 批量聚合窗口（<= 0 时关闭聚合，退回逐条直发）
	maxBatchSize int           // 单帧最大聚合条数（<= 1 时关闭聚合）

	online  atomic.Int64       // 当前房间在线人数（供外部/监控无锁并发安全读取）
	done    chan struct{}      // 房间无人回收退出时 close，通知外部停止阻塞等待该房间
	bus     MessageBus         // 可选跨节点消息总线（Redis Pub/Sub）
	onEmpty func(int64, *Room) // 房间空置退出时的回调函数，用于通知 Hub 删除 map 索引
}

// NewRoom 使用默认批量聚合参数（100ms / 64 条）创建一个新的直播间实例（调用方需自行启动 go room.Run()）
func NewRoom(id int64, bus MessageBus, onEmpty func(int64, *Room)) *Room {
	return NewRoomWithBatch(id, bus, onEmpty, DefaultBatchWindow, DefaultMaxBatchSize)
}

// NewRoomWithBatch 使用自定义批量聚合参数创建直播间实例（batchWindow <= 0 表示关闭批量聚合）
func NewRoomWithBatch(id int64, bus MessageBus, onEmpty func(int64, *Room), batchWindow time.Duration, maxBatchSize int) *Room {
	if batchWindow > 0 && maxBatchSize <= 0 {
		maxBatchSize = DefaultMaxBatchSize
	}
	return &Room{
		id:           id,
		clients:      make(map[*Client]struct{}),
		register:     make(chan *Client),
		unregister:   make(chan *Client),
		broadcast:    make(chan []byte, defaultBroadcastBufSize),
		batchWindow:  batchWindow,
		maxBatchSize: maxBatchSize,
		done:         make(chan struct{}),
		bus:          bus,
		onEmpty:      onEmpty,
	}
}

// isClosed 非阻塞检查房间是否已空置关闭（Go 内存模型保证 close(done) happens-before 读出零值）
func (r *Room) isClosed() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// fanout 将单帧负载非阻塞分发给当前房间内所有在线客户端：
// 投递前先 Retain(+1)，投递失败（慢客户端背压丢弃）立即 Release(-1)；
// 分发循环结束后由 defer 释放房间持有的守卫引用，确保所有 WritePump 写完网卡后才安全归还 sync.Pool
func (r *Room) fanout(frame *Frame) {
	if frame == nil || len(frame.Data()) == 0 {
		return
	}
	defer frame.Release()
	if len(r.clients) == 0 {
		return
	}
	for client := range r.clients {
		frame.Retain()
		select {
		case client.send <- frame:
			// 正常投递到该客户端的异步写队列（该引用移交 WritePump，由其写完网卡后 Release）
		default:
			// 慢客户端背压隔离：写缓冲满时归还本次 Retain 的引用并原子计数，
			// 绝不阻塞 Room.Run()，从而保护同房间其他正常观众不受影响
			frame.Release()
			client.dropped.Add(1)
		}
	}
}

// Run 独占当前房间的事件循环：串行处理进房、退房、弹幕聚合与定时刷出事件
func (r *Room) Run() {
	// 若接入了跨节点总线，在进入 select 接收第一个客户端前先完成订阅；空房退出时 defer 自动退订防泄漏
	if r.bus != nil {
		subCtx, cancelSub := context.WithCancel(context.Background())
		defer cancelSub()
		if err := r.bus.Subscribe(subCtx, r.id, r.Broadcast); err != nil {
			log.Printf("room %d subscribe error: %v", r.id, err)
		}
	}

	// 懒启动单次定时器：静默房间 timerC == nil（select 自动忽略，零空转 CPU），
	// 仅在收到本批第 1 条弹幕时才启动 batchWindow 倒计时；空房退出时确保 Stop 防定时器泄漏
	batching := r.batchWindow > 0 && r.maxBatchSize > 1
	var (
		batch  [][]byte
		timer  *time.Timer
		timerC <-chan time.Time
	)
	if batching {
		batch = make([][]byte, 0, r.maxBatchSize)
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if len(r.clients) > 0 {
			r.fanout(acquireBatchFrame(batch))
		}
		// 清空底层数组中的 []byte 引用，避免已发送弹幕滞留内存影响 GC 回收
		clear(batch)
		batch = batch[:0]
		if timer != nil {
			timer.Stop()
		}
		timerC = nil
	}

	for {
		select {
		case client := <-r.register:
			r.clients[client] = struct{}{}
			r.online.Store(int64(len(r.clients)))
			log.Printf("room %d: user %d joined, online=%d",
				r.id, client.UserID, len(r.clients))

		case client := <-r.unregister:
			// 先判断存在性，防止重复注销触发重复 close(client.send) panic
			if _, ok := r.clients[client]; ok {
				delete(r.clients, client)
				r.online.Store(int64(len(r.clients)))

				// 关闭权唯一收口在此处：close(client.send) 后，WritePump 读到 ok==false 自动优雅退出
				close(client.send)

				if dropped := client.Dropped(); dropped > 0 {
					log.Printf("room %d: user %d left (dropped=%d), online=%d",
						r.id, client.UserID, dropped, len(r.clients))
				} else {
					log.Printf("room %d: user %d left, online=%d",
						r.id, client.UserID, len(r.clients))
				}

				// 最后一个观众离开：先 close(done) 阻止新人继续注册到旧房间，再通知 Hub 删除索引并退出协程
				if len(r.clients) == 0 {
					close(r.done)
					if r.onEmpty != nil {
						r.onEmpty(r.id, r)
					}
					log.Printf("room %d: empty, closed", r.id)
					return
				}
			}

		case msg := <-r.broadcast:
			if !batching {
				r.fanout(newStaticFrame(msg))
				continue
			}
			batch = append(batch, msg)
			if len(batch) >= r.maxBatchSize {
				// 攒满一批立即提前刷出，不等 100ms 窗口到期
				flush()
			} else if timerC == nil {
				// 本批第 1 条消息到达，懒启动/重置 100ms 倒计时
				if timer == nil {
					timer = time.NewTimer(r.batchWindow)
				} else {
					timer.Reset(r.batchWindow)
				}
				timerC = timer.C
			}

		case <-timerC:
			timerC = nil
			flush()
		}
	}
}

// TryRegister 尝试将客户端注册进房间：
// 若发送瞬间房间恰好空置退出（done 已关闭），立即返回 false，由 Hub.Join 重新获取/创建新房间重试
func (r *Room) TryRegister(c *Client) bool {
	select {
	case r.register <- c:
		return true
	case <-r.done:
		return false
	}
}

// Unregister 请求房间注销客户端（select 监听 done，防止房间已退出时永久阻塞）
func (r *Room) Unregister(c *Client) {
	select {
	case r.unregister <- c:
	case <-r.done:
	}
}

// Broadcast 向房间投递待广播弹幕（select 监听 done，防止向已关闭房间发送阻塞）
func (r *Room) Broadcast(msg []byte) {
	select {
	case r.broadcast <- msg:
	case <-r.done:
	}
}

// OnlineCount 返回当前房间实时在线人数（原子读取，并发安全）
func (r *Room) OnlineCount() int64 {
	return r.online.Load()
}
