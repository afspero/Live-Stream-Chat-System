package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"Live-Stream-Chat-System/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func dialWS(t *testing.T, serverURL string, roomID, userID int64) *websocket.Conn {
	t.Helper()
	wsURL := fmt.Sprintf("ws%s/ws?room_id=%d&user_id=%d",
		strings.TrimPrefix(serverURL, "http"), roomID, userID)
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s failed: %v", wsURL, err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("expected 101 Switching Protocols, got %d", resp.StatusCode)
	}
	return conn
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", msg)
}

func TestRoomBroadcastAndIsolation(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(setupRouter(hub))
	defer srv.Close()

	clientA := dialWS(t, srv.URL, 1001, 101)
	defer clientA.Close()
	clientB := dialWS(t, srv.URL, 1001, 102)
	defer clientB.Close()
	clientC := dialWS(t, srv.URL, 1002, 103)
	defer clientC.Close()

	// 等待三个客户端都完成注册（房间 1001 满 2 人，房间 1002 满 1 人）
	waitUntil(t, 2*time.Second, func() bool {
		return hub.OnlineCount(1001) == 2 && hub.OnlineCount(1002) == 1
	}, "all 3 clients registered")

	// A 故意伪造 room_id 和 user_id，验证服务端强制覆盖
	forged := `{"room_id":9999,"user_id":8888,"content":"  hello room 1001  ","color":"#ff0000","sent_at":12345}`
	if err := clientA.WriteMessage(websocket.TextMessage, []byte(forged)); err != nil {
		t.Fatalf("clientA write failed: %v", err)
	}

	// A 和 B 均应收到服务端校正后的弹幕
	for name, conn := range map[string]*websocket.Conn{"A": clientA, "B": clientB} {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client %s failed to read broadcast: %v", name, err)
		}
		var got ws.Message
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("client %s unmarshal failed: %v", name, err)
		}
		if got.RoomID != 1001 || got.UserID != 101 {
			t.Fatalf("client %s got forged identity: room=%d user=%d", name, got.RoomID, got.UserID)
		}
		if got.Content != "hello room 1001" {
			t.Fatalf("client %s expected trimmed content, got %q", name, got.Content)
		}
		if got.CreatedAt <= 0 || got.SentAt != 12345 {
			t.Fatalf("client %s invalid timestamps: sent=%d created=%d", name, got.SentAt, got.CreatedAt)
		}
	}

	// C 在 1002 房间，绝不应收到 1001 的消息
	_ = clientC.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, msg, err := clientC.ReadMessage(); err == nil {
		t.Fatalf("client C in room 1002 unexpectedly received: %s", msg)
	}
}

func TestSlowClientBackpressure(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(setupRouter(hub))
	defer srv.Close()

	// slowConn 连入后完全不调用 ReadMessage，模拟网络卡死/慢消费客户端
	slowConn := dialWS(t, srv.URL, 2001, 201)
	defer slowConn.Close()

	fastConn := dialWS(t, srv.URL, 2001, 202)
	defer fastConn.Close()

	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 1 }, "room 2001 created")

	const totalMsgs = 400
	padding := strings.Repeat("A", 512)

	// 正常客户端并发读写 400 条弹幕，验证不被慢客户端阻塞
	start := time.Now()
	errCh := make(chan error, 1)
	go func() {
		for i := 0; i < totalMsgs; i++ {
			payload := fmt.Sprintf(`{"content":"msg-%d-%s","color":"#ffffff"}`, i, padding)
			if err := fastConn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()

	received := 0
	_ = fastConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for received < totalMsgs {
		if _, _, err := fastConn.ReadMessage(); err != nil {
			t.Fatalf("fast client blocked/failed at msg %d/%d: %v", received, totalMsgs, err)
		}
		received++
	}
	if err := <-errCh; err != nil {
		t.Fatalf("fast client send error: %v", err)
	}
	t.Logf("fast client received all %d messages in %v despite slow client in same room", totalMsgs, time.Since(start))

	// 断开两个连接，确认空房间正常回收
	_ = slowConn.Close()
	_ = fastConn.Close()
	waitUntil(t, 3*time.Second, func() bool { return hub.RoomCount() == 0 }, "room 2001 cleaned up")
}

func TestConcurrentConnectDisconnectNoGoroutineLeak(t *testing.T) {
	hub := ws.NewHub()
	srv := httptest.NewServer(setupRouter(hub))
	defer srv.Close()

	// 先热身一次并稳定基线 Goroutine 数
	warm := dialWS(t, srv.URL, 9999, 1)
	_ = warm.Close()
	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 0 }, "warmup room cleaned")
	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	baseline := runtime.NumGoroutine()

	const (
		numRooms   = 5
		perRoom    = 10 // 共 50 个并发长连接（100 个 ReadPump/WritePump 协程 + 5 个 Room 协程）
		msgsPerCli = 5
	)

	var wg sync.WaitGroup
	for r := int64(1); r <= numRooms; r++ {
		for u := int64(1); u <= perRoom; u++ {
			wg.Add(1)
			go func(roomID, userID int64) {
				defer wg.Done()
				conn := dialWS(t, srv.URL, roomID, userID)
				defer conn.Close()

				// 后台消耗下行帧，避免客户端自身卡住
				readDone := make(chan struct{})
				go func() {
					defer close(readDone)
					for {
						if _, _, err := conn.ReadMessage(); err != nil {
							return
						}
					}
				}()

				for i := 0; i < msgsPerCli; i++ {
					msg := fmt.Sprintf(`{"content":"hi-%d-%d","color":"#00ff00"}`, userID, i)
					if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
						return
					}
				}
				_ = conn.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"),
				)
				_ = conn.Close()
				<-readDone
			}(3000+r, r*100+u)
		}
	}
	wg.Wait()

	waitUntil(t, 3*time.Second, func() bool { return hub.RoomCount() == 0 }, "all 5 rooms reclaimed")
	waitUntil(t, 3*time.Second, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	}, fmt.Sprintf("goroutines return to baseline (baseline=%d, current=%d)", baseline, runtime.NumGoroutine()))

	t.Logf("goroutine baseline=%d, after 50 concurrent clients=%d (no leak)", baseline, runtime.NumGoroutine())
}

func TestHeartbeatTimeoutDisconnectsDeadClient(t *testing.T) {
	hub := ws.NewHub()
	router := gin.New()
	router.GET("/ws", func(c *gin.Context) {
		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			return
		}
		client := ws.NewClient(conn, 4001, 401, nil)
		// 缩短心跳超时，250ms 未收到 Pong 即踢出
		client.SetTimeouts(100*time.Millisecond, 250*time.Millisecond)
		hub.Join(4001, client)
		go client.WritePump()
		client.ReadPump()
	})
	srv := httptest.NewServer(router)
	defer srv.Close()

	conn := dialWS(t, srv.URL, 4001, 401)
	defer conn.Close()

	// 故意忽略服务端的 Ping（不回复 Pong），模拟拔网线/僵死客户端
	conn.SetPingHandler(func(string) error { return nil })

	// 客户端需要驱动读取循环来消费帧（同时不回 Pong），直到服务端超时断连
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected server to disconnect unresponsive client via heartbeat timeout")
	}

	waitUntil(t, 2*time.Second, func() bool { return hub.RoomCount() == 0 }, "room 4001 cleaned after heartbeat kick")
}
