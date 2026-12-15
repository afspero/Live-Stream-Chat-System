package cache

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// redisClient := redis.NewClient(&redis.Options {
// 	Addr: "127.0.0.1:6379",
// 	Password: "",
// 	DB: 0,
// })

const (
	DialTimeout        = 2 * time.Second
	ReadTimeout        = 2 * time.Second
	WriteTimeout       = 3 * time.Second
	RedisCancelTimeout = 3 * time.Second
)

func NewRedisClient(ctx context.Context, addr, password string, db int) (*redis.Client, error) {
	redisClient := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		DialTimeout:  DialTimeout,
		ReadTimeout:  ReadTimeout,
		WriteTimeout: WriteTimeout,
	})

	ctx, cancel := context.WithTimeout(ctx, RedisCancelTimeout)
	defer cancel()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		_ = redisClient.Close()
		return nil, err
	}
	return redisClient, nil
}
