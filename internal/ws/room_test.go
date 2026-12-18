package ws

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// newTestClient 创建一个仅含内存 send 通道的轻量测试客户端（无需真实 TCP/WS 连接）
func newTestClient(roomID, userID int64) *Client {
	return &Client{
		RoomID: roomID,
		UserID: userID,
		send:   make(chan *Frame, clientSendBufSize),
	}
}

func TestRoomBatchSingleMessageSendsJSONObject(t *testing.T) {
	room := NewRoomWithBatch(1001, nil, nil, 40*time.Millisecond, 10)
	go room.Run()

	c := newTestClient(1001, 1)
	if !room.TryRegister(c) {
		t.Fatal("failed to register test client")
	}
	defer room.Unregister(c)

	single := []byte(`{"room_id":1001,"user_id":1,"content":"hello"}`)
	room.Broadcast(single)

	select {
	case frame := <-c.send:
		defer frame.Release()
		data := frame.Data()
		if len(data) == 0 || data[0] != '{' {
			t.Fatalf("expected single JSON object '{...}', got %s", data)
		}
		if string(data) != string(single) {
			t.Fatalf("expected exact payload %s, got %s", single, data)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for single-message batch flush")
	}
}

func TestRoomBatchMergesBurstIntoJSONArray(t *testing.T) {
	room := NewRoomWithBatch(1002, nil, nil, 60*time.Millisecond, 20)
	go room.Run()

	c := newTestClient(1002, 1)
	if !room.TryRegister(c) {
		t.Fatal("failed to register test client")
	}
	defer room.Unregister(c)

	const count = 8
	for i := 0; i < count; i++ {
		payload := fmt.Sprintf(`{"room_id":1002,"user_id":1,"content":"m-%d"}`, i)
		room.Broadcast([]byte(payload))
	}

	select {
	case frame := <-c.send:
		defer frame.Release()
		data := frame.Data()
		if len(data) == 0 || data[0] != '[' {
			t.Fatalf("expected JSON array batch frame '[...]', got %s", data)
		}
		var msgs []Message
		if err := json.Unmarshal(data, &msgs); err != nil {
			t.Fatalf("unmarshal batch array failed: %v (raw=%s)", err, data)
		}
		if len(msgs) != count {
			t.Fatalf("expected %d merged messages in 1 frame, got %d", count, len(msgs))
		}
		for i, m := range msgs {
			want := fmt.Sprintf("m-%d", i)
			if m.Content != want {
				t.Fatalf("msg[%d] expected %q, got %q", i, want, m.Content)
			}
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for merged batch frame")
	}

	// 确认不会有重复或多余帧
	select {
	case extra := <-c.send:
		extra.Release()
		t.Fatalf("unexpected extra frame: %s", extra.Data())
	case <-time.After(100 * time.Millisecond):
	}
}

func TestRoomBatchFlushesImmediatelyAtMaxBatchSize(t *testing.T) {
	// 故意把时间窗口设得很长（5s），验证攒满 maxBatchSize=5 时会立刻提前刷出
	room := NewRoomWithBatch(1003, nil, nil, 5*time.Second, 5)
	go room.Run()

	c := newTestClient(1003, 1)
	if !room.TryRegister(c) {
		t.Fatal("failed to register test client")
	}
	defer room.Unregister(c)

	start := time.Now()
	for i := 0; i < 5; i++ {
		room.Broadcast([]byte(fmt.Sprintf(`{"room_id":1003,"user_id":1,"content":"fast-%d"}`, i)))
	}

	select {
	case frame := <-c.send:
		defer frame.Release()
		elapsed := time.Since(start)
		if elapsed > 300*time.Millisecond {
			t.Fatalf("expected immediate flush on maxBatchSize, took %v", elapsed)
		}
		var msgs []Message
		if err := json.Unmarshal(frame.Data(), &msgs); err != nil || len(msgs) != 5 {
			t.Fatalf("expected 5 messages in immediate batch frame, err=%v len=%d", err, len(msgs))
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for maxBatchSize immediate flush")
	}
}

func TestRoomBatchDisabledSendsImmediately(t *testing.T) {
	room := NewRoomWithBatch(1004, nil, nil, 0, 0)
	go room.Run()

	c := newTestClient(1004, 1)
	if !room.TryRegister(c) {
		t.Fatal("failed to register test client")
	}
	defer room.Unregister(c)

	for i := 0; i < 3; i++ {
		room.Broadcast([]byte(fmt.Sprintf(`{"room_id":1004,"user_id":1,"content":"imm-%d"}`, i)))
	}

	for i := 0; i < 3; i++ {
		select {
		case frame := <-c.send:
			data := frame.Data()
			if data[0] != '{' {
				frame.Release()
				t.Fatalf("frame %d expected single JSON object when batching disabled, got %s", i, data)
			}
			frame.Release()
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("timed out waiting for immediate frame %d", i)
		}
	}
}

func TestFrameRefCountLifecycleAndOversizeDrop(t *testing.T) {
	batch := [][]byte{
		[]byte(`{"content":"a"}`),
		[]byte(`{"content":"b"}`),
	}
	f := acquireBatchFrame(batch)
	if !f.pooled || f.refs.Load() != 1 {
		t.Fatalf("expected pooled frame with refs=1, got pooled=%v refs=%d", f.pooled, f.refs.Load())
	}
	if string(f.Data()) != `[{"content":"a"},{"content":"b"}]` {
		t.Fatalf("unexpected batch json: %s", f.Data())
	}

	// 模拟 2 个客户端持有引用，提前 Release 不会清空正在读的数据
	f.Retain()
	f.Retain()
	f.Release() // 房间松手，剩余 2
	if f.refs.Load() != 2 || len(f.Data()) == 0 {
		t.Fatalf("frame released too early: refs=%d len=%d", f.refs.Load(), len(f.Data()))
	}
	f.Release() // 第 1 个客户端写完，剩余 1
	if f.refs.Load() != 1 || len(f.Data()) == 0 {
		t.Fatalf("frame released too early after 1st client: refs=%d", f.refs.Load())
	}
	f.Release() // 最后一个客户端写完，归零并安全归还池中
	f.Release() // 冗余调用应幂等安全不 panic

	// 超大帧（> 64KB）归零后不应滞留池中，且同样安全可释
	bigPayload := fmt.Sprintf(`{"content":"%s"}`, strings.Repeat("X", maxPoolFrameBufCap))
	big := acquireBatchFrame([][]byte{[]byte(bigPayload), []byte(bigPayload)})
	if cap(big.buf) <= maxPoolFrameBufCap {
		t.Fatalf("expected oversize frame cap > %d, got %d", maxPoolFrameBufCap, cap(big.buf))
	}
	big.Release()
}

func TestRoomBatchFanoutConcurrentPoolReuse(t *testing.T) {
	// 32 个异步客户端并发消费、200 条弹幕连续按 8 条/批刷出，验证池化复用绝不踩脏在途帧
	room := NewRoomWithBatch(1005, nil, nil, 5*time.Millisecond, 8)
	go room.Run()

	const (
		numClients = 32
		totalMsgs  = 200
	)
	clients := make([]*Client, numClients)
	var wg sync.WaitGroup
	errCh := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		c := newTestClient(1005, int64(i+1))
		if !room.TryRegister(c) {
			t.Fatalf("register client %d failed", i)
		}
		clients[i] = c
		wg.Add(1)
		go func(cli *Client) {
			defer wg.Done()
			got := 0
			for got < totalMsgs {
				select {
				case f, ok := <-cli.send:
					if !ok {
						errCh <- fmt.Errorf("client %d channel closed early at %d/%d", cli.UserID, got, totalMsgs)
						return
					}
					data := f.Data()
					if len(data) == 0 {
						f.Release()
						errCh <- fmt.Errorf("client %d got empty frame", cli.UserID)
						return
					}
					if data[0] == '[' {
						var list []Message
						if err := json.Unmarshal(data, &list); err != nil {
							f.Release()
							errCh <- fmt.Errorf("client %d corrupted batch json: %v (raw=%s)", cli.UserID, err, string(data))
							return
						}
						got += len(list)
					} else {
						var single Message
						if err := json.Unmarshal(data, &single); err != nil {
							f.Release()
							errCh <- fmt.Errorf("client %d corrupted single json: %v", cli.UserID, err)
							return
						}
						got++
					}
					f.Release()
				case <-time.After(3 * time.Second):
					errCh <- fmt.Errorf("client %d timed out at %d/%d", cli.UserID, got, totalMsgs)
					return
				}
			}
		}(c)
	}

	for i := 0; i < totalMsgs; i++ {
		room.Broadcast([]byte(fmt.Sprintf(`{"room_id":1005,"user_id":1,"content":"pool-msg-%03d"}`, i)))
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for _, c := range clients {
		room.Unregister(c)
	}
}

// encodeBatchNoPool 作为优化前（积木 6B）对照基线，用于 Benchmark 直观展示 sync.Pool 复用收益
func encodeBatchNoPool(batch [][]byte) []byte {
	total := 2 + (len(batch) - 1)
	for _, msg := range batch {
		total += len(msg)
	}
	out := make([]byte, 0, total)
	out = append(out, '[')
	for i, msg := range batch {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, msg...)
	}
	out = append(out, ']')
	return out
}

func makeSampleBatch64() [][]byte {
	batch := make([][]byte, 64)
	for i := range batch {
		batch[i] = []byte(fmt.Sprintf(`{"msg_id":"019c0000-0000-7000-8000-%012d","room_id":1001,"user_id":%d,"content":"主播这波操作太秀了666666","color":"#ffffff","created_at":1765692000000}`, i, 1000+i))
	}
	return batch
}

func BenchmarkEncodeBatch64_NoPool(b *testing.B) {
	batch := makeSampleBatch64()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := encodeBatchNoPool(batch)
		if len(out) == 0 {
			b.Fatal("empty batch")
		}
	}
}

func BenchmarkEncodeBatch64_WithPool(b *testing.B) {
	batch := makeSampleBatch64()
	// 预热池子，模拟稳态循环周转
	warm := acquireBatchFrame(batch)
	warm.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f := acquireBatchFrame(batch)
		if len(f.Data()) == 0 {
			b.Fatal("empty frame")
		}
		f.Release()
	}
}
