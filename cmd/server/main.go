package main

import (
	"log"
	"net/http"
	"net/http/pprof"
	"strconv"

	"Live-Stream-Chat-System/internal/ws"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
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

func setupRouter(hub *ws.Hub) *gin.Engine {
	router := gin.Default()

	registerPprof(router)

	router.GET("/", func(c *gin.Context) {
		c.File("web/index.html")
	})
	router.GET("/ws", handleWebSocket(hub))

	return router
}

func main() {
	hub := ws.NewHub()
	router := setupRouter(hub)

	if err := router.Run(":8080"); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
