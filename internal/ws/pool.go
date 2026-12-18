package ws

import (
	"sync"
	"sync/atomic"
)

const (
	// defaultFrameBufCap 池化批量帧初始容量（16KB，可容纳常规 64 条弹幕而无需扩容）
	defaultFrameBufCap = 16 * 1024
	// maxPoolFrameBufCap 允许归还 sync.Pool 的最大缓冲容量（64KB）；超大帧直接丢弃给 GC 防内存滞留
	maxPoolFrameBufCap = 64 * 1024
)

// Frame 封装一帧待下发给客户端的 WebSocket 文本负载，并通过原子引用计数实现 sync.Pool 安全复用：
//   - 池化批量帧（pooled=true）：由 acquireBatchFrame 从 sync.Pool 借出，初始 refs=1；
//     Room.fanout 投递给每个客户端前先 Retain(+1)，投递失败或分发循环结束后 Release(-1)；
//     各连接 WritePump 写完网卡后 Release(-1)；最后一个将 refs 减至 0 的协程将其清空并归还池中。
//   - 非池化单帧（pooled=false）：单条弹幕或系统提示零拷贝包装，Release 为空操作。
type Frame struct {
	buf    []byte       // 池化复用缓冲（归还时仅重置 len=0，保留 cap）
	data   []byte       // 对外只读负载视图（WritePump 只读不写）
	refs   atomic.Int32 // 原子引用计数
	pooled bool         // 是否归属于 batchFramePool
}

// batchFramePool 复用批量聚合帧对象及其底层 []byte，消除热点房间高频刷盘时的堆分配与 GC 压力
var batchFramePool = sync.Pool{
	New: func() any {
		return &Frame{
			buf: make([]byte, 0, defaultFrameBufCap),
		}
	},
}

// newStaticFrame 零拷贝包装单条消息或系统提示（不走 sync.Pool，不触碰原 payload 生命周期）
func newStaticFrame(payload []byte) *Frame {
	return &Frame{data: payload}
}

// acquireBatchFrame 将一批单条 JSON 弹幕组装为待广播帧：
//   - 仅 1 条时零拷贝返回单对象帧 {...}
//   - ≥ 2 条时从 sync.Pool 借出缓冲拼装 JSON 数组帧 [{...},{...}]，稳态下 0 堆分配
func acquireBatchFrame(batch [][]byte) *Frame {
	if len(batch) == 0 {
		return nil
	}
	if len(batch) == 1 {
		return newStaticFrame(batch[0])
	}

	// 预先计算精确总字节数：[ + ] + (n-1) 个逗号 + 所有单条长度
	total := 2 + (len(batch) - 1)
	for _, msg := range batch {
		total += len(msg)
	}

	f := batchFramePool.Get().(*Frame)
	if cap(f.buf) < total {
		f.buf = make([]byte, 0, total)
	} else {
		f.buf = f.buf[:0]
	}

	f.buf = append(f.buf, '[')
	for i, msg := range batch {
		if i > 0 {
			f.buf = append(f.buf, ',')
		}
		f.buf = append(f.buf, msg...)
	}
	f.buf = append(f.buf, ']')

	f.data = f.buf
	f.pooled = true
	f.refs.Store(1)
	return f
}

// Data 返回帧的只读字节负载（调用方禁止修改返回切片内容）
func (f *Frame) Data() []byte {
	if f == nil {
		return nil
	}
	return f.data
}

// Retain 增加一次引用计数（必须在将 Frame 投递给目标 goroutine 之前调用）
func (f *Frame) Retain() {
	if f != nil && f.pooled {
		f.refs.Add(1)
	}
}

// Release 减少一次引用计数；当计数归零且容量未超限时安全归还 sync.Pool
func (f *Frame) Release() {
	if f == nil || !f.pooled {
		return
	}
	if f.refs.Add(-1) == 0 {
		f.data = nil
		f.pooled = false
		if cap(f.buf) <= maxPoolFrameBufCap {
			f.buf = f.buf[:0]
			batchFramePool.Put(f)
		}
	}
}
