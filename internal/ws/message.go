package ws

// Day 2 手搓任务 1/4：定义弹幕消息结构体
//
// TODO 1: 定义 Message 结构体，字段与 web/index.html 的 JSON 模式对齐：
//         - RoomID  int64  `json:"room_id"`
//         - UserID  int64  `json:"user_id"`
//         - Content string `json:"content"`
//         - Color   string `json:"color"`
//         - SentAt  int64  `json:"sent_at"`
//         （可选）也可以先加上 CreatedAt int64，方便服务端统一打时间戳
//
// 提示：Day 2 你可以先做两件事之一：
//   方案 A（推荐）：服务端 json.Unmarshal 解析后校验 Content 非空、强制覆盖 RoomID/UserID（防客户端伪造），再 json.Marshal 广播
//   方案 B（极简）：先原样转发 []byte，跑通房间隔离后再补 JSON 解析与校验

type Message struct {
	RoomID    int64  `json:"room_id"`
	UserID    int64  `json:"user_id"`
	Content   string `json:"content"`
	Color     string `json:"color"`
	SentAt    int64  `json:"sent_at,omitempty"`
	CreatedAt int64  `json:"created_at,omitempty"`
}
