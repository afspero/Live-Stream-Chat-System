package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"Live-Stream-Chat-System/internal/cache"
	"Live-Stream-Chat-System/internal/guard"
	"Live-Stream-Chat-System/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type HistoryReader interface {
	Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error)
}

// handleWebSocket 通过闭包注入 hub，避免全局变量，方便单元测试
func handleWebSocket(hub *ws.Hub) gin.HandlerFunc {
	return func(c *gin.Context) {
		roomID, err := strconv.ParseInt(c.Query("room_id"), 10, 64)
		if err != nil || roomID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid room_id"})
			return
		}
		userID, err := strconv.ParseInt(c.Query("user_id"), 10, 64)
		if err != nil || userID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user_id"})
			return
		}

		conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
		if err != nil {
			log.Printf("WebSocket upgrade error: %v", err)
			return
		}

		client := ws.NewClient(conn, roomID, userID, nil)
		hub.Join(roomID, client)

		// 独立写协程负责发送消息与 Ping 心跳；当前请求协程直接作为读协程运行 ReadPump
		go client.WritePump()
		client.ReadPump()
	}
}

// handleHistory 返回指定房间最近的热弹幕（时间正序），供观众进房加载历史上下文
// 示例：GET /api/history?room_id=1001&limit=50
func handleHistory(history HistoryReader) gin.HandlerFunc {
	return func(c *gin.Context) {
		roomID, err := strconv.ParseInt(c.Query("room_id"), 10, 64)
		if err != nil || roomID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid room_id"})
			return
		}
		limit, err := strconv.ParseInt(c.DefaultQuery("limit", "50"), 10, 64)
		if err != nil || limit <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		if history == nil {
			c.JSON(http.StatusOK, gin.H{
				"room_id":  roomID,
				"count":    0,
				"messages": []json.RawMessage{},
			})
			return
		}

		byteList, err := history.Recent(c.Request.Context(), roomID, limit)
		if err != nil {
			log.Printf("room %d fetch history error: %v", roomID, err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load history"})
			return
		}

		// byteList[i] 本身已是合法 JSON 字节，用 json.RawMessage 原样嵌入，避免被当普通 []byte 做 Base64 编码
		messages := make([]json.RawMessage, 0, len(byteList))
		for _, item := range byteList {
			messages = append(messages, json.RawMessage(item))
		}

		c.JSON(http.StatusOK, gin.H{
			"room_id":  roomID,
			"count":    len(messages),
			"messages": messages,
		})
	}
}

// registerPprof 挂载标准库 pprof 端点，方便实时排查 Goroutine 泄漏与性能热点
// 观测 Goroutine 数量：http://localhost:8080/debug/pprof/goroutine?debug=1
func registerPprof(router *gin.Engine) {
	p := router.Group("/debug/pprof")
	{
		p.GET("/", gin.WrapF(pprof.Index))
		p.GET("/cmdline", gin.WrapF(pprof.Cmdline))
		p.GET("/profile", gin.WrapF(pprof.Profile))
		p.POST("/symbol", gin.WrapF(pprof.Symbol))
		p.GET("/symbol", gin.WrapF(pprof.Symbol))
		p.GET("/trace", gin.WrapF(pprof.Trace))
		p.GET("/allocs", gin.WrapH(pprof.Handler("allocs")))
		p.GET("/block", gin.WrapH(pprof.Handler("block")))
		p.GET("/goroutine", gin.WrapH(pprof.Handler("goroutine")))
		p.GET("/heap", gin.WrapH(pprof.Handler("heap")))
		p.GET("/mutex", gin.WrapH(pprof.Handler("mutex")))
		p.GET("/threadcreate", gin.WrapH(pprof.Handler("threadcreate")))
	}
}

func setupRouter(hub *ws.Hub, history HistoryReader) *gin.Engine {
	router := gin.Default()

	registerPprof(router)

	router.GET("/", func(c *gin.Context) {
		c.File("web/index.html")
	})
	router.GET("/ws", handleWebSocket(hub))
	router.GET("/api/history", handleHistory(history))

	return router
}

func main() {
	addr := flag.String("addr", ":8080", "服务监听地址")
	redisAddr := flag.String("redis", "localhost:6379", "Redis 地址")
	flag.Parse()

	rdb, err := cache.NewRedisClient(context.Background(), *redisAddr, "", 0)
	if err != nil {
		log.Fatalf("Redis 连接失败: %v", err)
	}
	defer rdb.Close()
	log.Printf("Redis connected: %s", *redisAddr)

	hub := ws.NewHub()
	store := cache.NewHistoryStore(rdb, 100)
	hub.SetHistorySaver(store)
	hub.SetRateLimiter(guard.NewRateLimiter(rdb, 5, 3*time.Second))
	hub.SetMessageBus(cache.NewPubSub(rdb))

	router := setupRouter(hub, store)
	if err := router.Run(*addr); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
