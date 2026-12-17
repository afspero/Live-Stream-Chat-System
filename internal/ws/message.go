package ws

// Message 定义弹幕消息协议结构体，JSON tag 与 web/index.html 对齐
// 服务端统一强制覆盖 MsgID / RoomID / UserID / CreatedAt，防止客户端伪造
type Message struct {
	MsgID     string `json:"msg_id,omitempty"`
	RoomID    int64  `json:"room_id"`
	UserID    int64  `json:"user_id"`
	Content   string `json:"content"`
	Color     string `json:"color"`
	SentAt    int64  `json:"sent_at,omitempty"`
	CreatedAt int64  `json:"created_at,omitempty"`
}
