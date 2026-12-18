package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"Live-Stream-Chat-System/internal/api"
	"Live-Stream-Chat-System/internal/guard"
	"Live-Stream-Chat-System/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// serverStats 压测服务端进程实时指标快照（仅由 cmd/bench -mode=server 暴露，不影响生产代码）
type serverStats struct {
	Rooms        int    `json:"rooms"`
	Goroutines   int    `json:"goroutines"`
	TotalAllocMB float64 `json:"total_alloc_mb"`
	HeapAllocMB  float64 `json:"heap_alloc_mb"`
	Mallocs      uint64 `json:"mallocs"`
	NumGC        uint32 `json:"num_gc"`
	GCPauseMs    float64 `json:"gc_pause_ms"`
}

func main() {
	mode := flag.String("mode", "client", "运行模式：client（压测发压端）| server（独立被测 WS 节点）")
	addr := flag.String("addr", "127.0.0.1:18080", "server 模式监听地址")
	wsURL := flag.String("url", "ws://127.0.0.1:18080/ws", "client 模式目标 WebSocket 地址")
	statsURL := flag.String("stats-url", "", "可选：服务端 /debug/stats 地址（用于自动汇总服务端内存/GC/协程指标）")

	// server 模式参数
	batchWindow := flag.Duration("batch-window", ws.DefaultBatchWindow, "server 模式批量聚合窗口（0 关闭聚合）")
	batchSize := flag.Int("batch-size", ws.DefaultMaxBatchSize, "server 模式单帧最大聚合条数")
	enableFilter := flag.Bool("filter", true, "server 模式是否启用 AC 自动机敏感词过滤")

	// client 模式压测参数
	rooms := flag.Int("rooms", 5, "模拟房间数")
	clientsPerRoom := flag.Int("clients", 100, "每个房间的并发观众数")
	sendersPerRoom := flag.Int("senders", 5, "每个房间的并发发言人数（<= clients）")
	sendInterval := flag.Duration("interval", 20*time.Millisecond, "单个发言人的发送间隔")
	duration := flag.Duration("duration", 8*time.Second, "持续压测时长")
	dialConcurrency := flag.Int("dial-conc", 100, "建连最大并发度")
	pprofURL := flag.String("pprof-url", "", "可选：服务端 /debug/pprof 根地址（压测期间自动抓取 CPU 与 Heap Profile）")
	cpuOut := flag.String("cpu-out", "tmp/cpu.pprof", "CPU profile 输出路径")
	heapOut := flag.String("heap-out", "tmp/heap.pprof", "Heap profile 输出路径")
	flag.Parse()

	switch *mode {
	case "server":
		runBenchServer(*addr, *batchWindow, *batchSize, *enableFilter)
	case "client":
		runBenchClient(*wsURL, *statsURL, *pprofURL, *cpuOut, *heapOut, *rooms, *clientsPerRoom, *sendersPerRoom, *sendInterval, *duration, *dialConcurrency)
	default:
		log.Fatalf("unknown mode %q (want client or server)", *mode)
	}
}

func runBenchServer(addr string, batchWindow time.Duration, batchSize int, enableFilter bool) {
	gin.SetMode(gin.ReleaseMode)
	hub := ws.NewHub()
	hub.SetBatchConfig(batchWindow, batchSize)
	if enableFilter {
		hub.SetContentFilter(guard.NewSensitiveFilter(guard.DefaultSensitiveWords()))
	}

	router := api.NewRouter(hub, nil)
	router.GET("/debug/stats", func(c *gin.Context) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		c.JSON(http.StatusOK, serverStats{
			Rooms:        hub.RoomCount(),
			Goroutines:   runtime.NumGoroutine(),
			TotalAllocMB: float64(ms.TotalAlloc) / (1024 * 1024),
			HeapAllocMB:  float64(ms.HeapAlloc) / (1024 * 1024),
			Mallocs:      ms.Mallocs,
			NumGC:        ms.NumGC,
			GCPauseMs:    float64(ms.PauseTotalNs) / 1e6,
		})
	})

	srv := &http.Server{Addr: addr, Handler: router}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("bench server listening on %s (batch=%v/%d filter=%v)", addr, batchWindow, batchSize, enableFilter)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("bench server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

func fetchStats(url string) (*serverStats, error) {
	if url == "" {
		return nil, nil
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var s serverStats
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return nil, err
	}
	return &s, nil
}

func saveURLToFile(url, path string) error {
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func runBenchClient(
	wsURL, statsURL, pprofURL, cpuOut, heapOut string,
	rooms, clientsPerRoom, sendersPerRoom int,
	sendInterval, duration time.Duration,
	dialConc int,
) {
	if sendersPerRoom > clientsPerRoom {
		sendersPerRoom = clientsPerRoom
	}
	totalClients := rooms * clientsPerRoom

	beforeStats, _ := fetchStats(statsURL)

	// 1. 并发建连阶段
	type clientConn struct {
		roomID int64
		userID int64
		conn   *websocket.Conn
		sender bool
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   8192,
		WriteBufferSize:  4096,
	}

	conns := make([]*clientConn, 0, totalClients)
	var connsMu sync.Mutex
	var dialErrors atomic.Int64
	sem := make(chan struct{}, max(1, dialConc))
	var dialWG sync.WaitGroup

	dialStart := time.Now()
	for r := 0; r < rooms; r++ {
		roomID := int64(10001 + r)
		for c := 0; c < clientsPerRoom; c++ {
			userID := int64((r+1)*10000 + c + 1)
			isSender := c < sendersPerRoom
			dialWG.Add(1)
			go func(rid, uid int64, sender bool) {
				defer dialWG.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				target := fmt.Sprintf("%s?room_id=%d&user_id=%d", wsURL, rid, uid)
				conn, _, err := dialer.Dial(target, nil)
				if err != nil {
					dialErrors.Add(1)
					return
				}
				connsMu.Lock()
				conns = append(conns, &clientConn{roomID: rid, userID: uid, conn: conn, sender: sender})
				connsMu.Unlock()
			}(roomID, userID, isSender)
		}
	}
	dialWG.Wait()
	dialCost := time.Since(dialStart)

	if len(conns) == 0 {
		log.Fatalf("no connections established (dial_errors=%d)", dialErrors.Load())
	}

	// 2. 启动全员读协程（消费下行单条/批量弹幕帧并采样端到端延迟）
	var (
		sentMsgs     atomic.Int64
		recvMsgs     atomic.Int64
		recvFrames   atomic.Int64
		writeErrors  atomic.Int64
		decodeErrors atomic.Int64
	)

	// 每个读协程本地收集延迟样本（毫秒），结束后汇总排序算 P50/P95/P99，避免全局锁竞争
	latShards := make([][]int64, len(conns))
	var readWG sync.WaitGroup
	stopReading := make(chan struct{})

	for idx, cc := range conns {
		readWG.Add(1)
		go func(i int, c *clientConn) {
			defer readWG.Done()
			samples := make([]int64, 0, 512)
			for {
				_, raw, err := c.conn.ReadMessage()
				if err != nil {
					break
				}
				recvFrames.Add(1)
				nowMs := time.Now().UnixMilli()
				n, lats, ok := parseFrameLatencies(raw, nowMs)
				if !ok {
					decodeErrors.Add(1)
					continue
				}
				recvMsgs.Add(int64(n))
				// 抽样保存最多 2000 条/连接，防止超大规模压测 client 自身占用过多内存
				if len(samples) < 2000 {
					samples = append(samples, lats...)
				}
			}
			latShards[i] = samples
		}(idx, cc)
	}

	// 等房间注册稳定
	time.Sleep(200 * time.Millisecond)

	// 3. 启动发言协程持续压测
	sampleTexts := []string{
		"666666 主播这波操作太秀了！",
		"前排打卡围观，画面超流畅！",
		"别开外挂了SB，文明观赛！",
		"Go 高并发直播弹幕系统压测中 🚀",
		"这一波细节拉满，学到了！",
	}

	benchStart := time.Now()
	deadline := benchStart.Add(duration)

	var profWG sync.WaitGroup
	if pprofURL != "" {
		profWG.Add(1)
		go func() {
			defer profWG.Done()
			time.Sleep(1 * time.Second)
			secs := max(2, int(duration.Seconds())-2)
			if err := saveURLToFile(fmt.Sprintf("%s/profile?seconds=%d", strings.TrimRight(pprofURL, "/"), secs), cpuOut); err != nil {
				log.Printf("capture cpu profile failed: %v", err)
			}
			if err := saveURLToFile(fmt.Sprintf("%s/heap", strings.TrimRight(pprofURL, "/")), heapOut); err != nil {
				log.Printf("capture heap profile failed: %v", err)
			}
		}()
	}

	var sendWG sync.WaitGroup

	for _, cc := range conns {
		if !cc.sender {
			continue
		}
		sendWG.Add(1)
		go func(c *clientConn) {
			defer sendWG.Done()
			ticker := time.NewTicker(sendInterval)
			defer ticker.Stop()
			seq := 0
			for now := range ticker.C {
				if now.After(deadline) {
					return
				}
				txt := sampleTexts[seq%len(sampleTexts)]
				seq++
				payload := fmt.Sprintf(`{"content":%q,"color":"#38bdf8","sent_at":%d}`, txt, time.Now().UnixMilli())
				_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				if err := c.conn.WriteMessage(websocket.TextMessage, []byte(payload)); err != nil {
					writeErrors.Add(1)
					return
				}
				sentMsgs.Add(1)
			}
		}(cc)
	}

	sendWG.Wait()
	profWG.Wait()
	// 等待最后一批 100ms 窗口的在途弹幕全部送达
	time.Sleep(300 * time.Millisecond)
	benchElapsed := time.Since(benchStart) - 300*time.Millisecond
	if benchElapsed <= 0 {
		benchElapsed = duration
	}

	peakStats, _ := fetchStats(statsURL)

	// 4. 优雅断开所有客户端并校验服务端零泄漏
	close(stopReading)
	for _, cc := range conns {
		_ = cc.conn.Close()
	}
	readWG.Wait()

	// 等待服务端完成空房间回收与协程退出（大规模 2000+ 连接断开时 OS 投递 FIN 需要 1~2 秒）
	var afterStats *serverStats
	if statsURL != "" {
		waitDeadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(waitDeadline) {
			afterStats, _ = fetchStats(statsURL)
			if afterStats != nil && afterStats.Rooms == 0 && (beforeStats == nil || afterStats.Goroutines <= beforeStats.Goroutines+2) {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
	}

	// 5. 汇总延迟百分位
	totalSamples := 0
	for _, s := range latShards {
		totalSamples += len(s)
	}
	allLats := make([]int64, 0, totalSamples)
	for _, s := range latShards {
		allLats = append(allLats, s...)
	}
	slices.Sort(allLats)

	var avgLat float64
	if len(allLats) > 0 {
		var sum int64
		for _, v := range allLats {
			sum += v
		}
		avgLat = float64(sum) / float64(len(allLats))
	}

	sent := sentMsgs.Load()
	recv := recvMsgs.Load()
	frames := recvFrames.Load()
	expectedRecv := sent * int64(clientsPerRoom)
	deliveryRatio := 0.0
	if expectedRecv > 0 {
		deliveryRatio = float64(recv) * 100 / float64(expectedRecv)
	}
	msgsPerFrame := 0.0
	if frames > 0 {
		msgsPerFrame = float64(recv) / float64(frames)
	}

	fmt.Println("============================================================")
	fmt.Printf("Target           : %s\n", wsURL)
	fmt.Printf("Topology         : %d rooms x %d clients = %d conns (%d senders/room, interval=%v)\n",
		rooms, clientsPerRoom, len(conns), sendersPerRoom, sendInterval)
	fmt.Printf("Dial             : %d/%d ok (errors=%d) in %v\n", len(conns), totalClients, dialErrors.Load(), dialCost.Round(time.Millisecond))
	fmt.Printf("Duration         : %v\n", benchElapsed.Round(time.Millisecond))
	fmt.Printf("Upstream Sent    : %d msgs (%.0f msg/s, write_err=%d)\n", sent, float64(sent)/benchElapsed.Seconds(), writeErrors.Load())
	fmt.Printf("Fan-out Received : %d msgs (expected=%d, delivery=%.2f%%, decode_err=%d)\n", recv, expectedRecv, deliveryRatio, decodeErrors.Load())
	fmt.Printf("Delivery QPS     : %.0f msg/s\n", float64(recv)/benchElapsed.Seconds())
	fmt.Printf("WS Frames Recv   : %d frames (%.2f msgs/frame)\n", frames, msgsPerFrame)
	fmt.Printf("Latency (ms)     : avg=%.1f  P50=%d  P95=%d  P99=%d  max=%d (samples=%d)\n",
		avgLat, percentile(allLats, 50), percentile(allLats, 95), percentile(allLats, 99), percentile(allLats, 100), len(allLats))

	if beforeStats != nil && peakStats != nil && afterStats != nil {
		deltaAlloc := peakStats.TotalAllocMB - beforeStats.TotalAllocMB
		deltaMallocs := peakStats.Mallocs - beforeStats.Mallocs
		deltaGC := peakStats.NumGC - beforeStats.NumGC
		deltaPause := peakStats.GCPauseMs - beforeStats.GCPauseMs
		fmt.Println("-------------------- Server Metrics ------------------------")
		fmt.Printf("Server Alloc     : +%.2f MB (mallocs=+%d, peak_heap=%.2f MB)\n", deltaAlloc, deltaMallocs, peakStats.HeapAllocMB)
		fmt.Printf("Server GC        : +%d cycles (total_pause=+%.2f ms)\n", deltaGC, deltaPause)
		fmt.Printf("Server Rooms     : peak=%d -> after_close=%d\n", peakStats.Rooms, afterStats.Rooms)
		fmt.Printf("Server Goroutines: before=%d -> peak=%d -> after_close=%d\n",
			beforeStats.Goroutines, peakStats.Goroutines, afterStats.Goroutines)
	}
	fmt.Println("============================================================")
}

type latProbe struct {
	SentAt int64 `json:"sent_at"`
}

func parseFrameLatencies(raw []byte, nowMs int64) (int, []int64, bool) {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return 0, nil, false
	}
	if s[0] == '[' {
		var list []latProbe
		if err := json.Unmarshal([]byte(s), &list); err != nil {
			return 0, nil, false
		}
		lats := make([]int64, 0, len(list))
		for _, item := range list {
			if item.SentAt > 0 {
				d := nowMs - item.SentAt
				if d < 0 {
					d = 0
				}
				lats = append(lats, d)
			}
		}
		return len(list), lats, true
	}
	var single latProbe
	if err := json.Unmarshal([]byte(s), &single); err != nil {
		return 0, nil, false
	}
	if single.SentAt > 0 {
		d := nowMs - single.SentAt
		if d < 0 {
			d = 0
		}
		return 1, []int64{d}, true
	}
	return 1, nil, true
}

func percentile(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	idx := (len(sorted) - 1) * p / 100
	return sorted[idx]
}
