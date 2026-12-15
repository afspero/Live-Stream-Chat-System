package cache

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// PubSub 基于 Redis Pub/Sub 实现多节点弹幕实时同步
// 频道格式：danmaku:pubsub:room:{room_id}
type PubSub struct {
	rdb *redis.Client
}

func NewPubSub(rdb *redis.Client) *PubSub {
	return &PubSub{rdb: rdb}
}

func pubsubChannel(roomID int64) string {
	return fmt.Sprintf("danmaku:pubsub:room:%d", roomID)
}

// Publish 向指定房间频道发布弹幕，所有订阅该房间的节点（含本节点）都会收到
func (p *PubSub) Publish(ctx context.Context, roomID int64, payload []byte) error {
	return p.rdb.Publish(ctx, pubsubChannel(roomID), payload).Err()
}

// Subscribe 订阅指定房间频道并在独立协程中回调 onMsg：
// 1) 先等待一次 Receive 确认订阅生效，消除“刚进房发第一条消息丢失”的竞态
// 2) 监听 ctx.Done()，房间空置销毁时自动关闭订阅并退出协程，防止泄漏
func (p *PubSub) Subscribe(ctx context.Context, roomID int64, onMsg func([]byte)) error {
	ps := p.rdb.Subscribe(ctx, pubsubChannel(roomID))
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return err
	}

	go func() {
		defer ps.Close()
		ch := ps.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				onMsg([]byte(msg.Payload))
			}
		}
	}()
	return nil
}
