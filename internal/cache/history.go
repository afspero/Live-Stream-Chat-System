package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type HistoryStore struct {
	rdb     *redis.Client
	maxSize int64
	ttl     time.Duration
}

func NewHistoryStore(rdb *redis.Client, maxSize int64) *HistoryStore {
	if maxSize <= 0 {
		maxSize = 100
	}
	historystore := &HistoryStore{
		rdb:     rdb,
		maxSize: maxSize,
		ttl:     24 * time.Hour,
	}
	return historystore
}

func (s *HistoryStore) Save(ctx context.Context, roomID int64, payload []byte) error {
	pipe := s.rdb.Pipeline()
	pipe.LPush(ctx, historyKey(roomID), payload)
	pipe.LTrim(ctx, historyKey(roomID), 0, s.maxSize-1)
	pipe.Expire(ctx, historyKey(roomID), s.ttl)

	_, err := pipe.Exec(ctx)
	return err
}

func (s *HistoryStore) Recent(ctx context.Context, roomID int64, limit int64) ([][]byte, error) {

	if limit <= 0 {
		limit = 50
	}
	if limit > s.maxSize {
		limit = s.maxSize
	}

	rawList, err := s.rdb.LRange(ctx, historyKey(roomID), 0, limit-1).Result()
	if err != nil {
		return nil, err
	}
	n := len(rawList)
	res := make([][]byte, n)
	for i := 0; i < n; i++ {
		res[n-1-i] = []byte(rawList[i])
	}

	return res, nil
}

func historyKey(roomID int64) (historyKey string) {
	historyKey = fmt.Sprintf("danmaku:recent:%d", roomID)
	return historyKey
}
