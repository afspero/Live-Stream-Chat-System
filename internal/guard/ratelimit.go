package guard

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRateLimit  = 5
	defaultRateWindow = 3 * time.Second
)

// slidingWindowLua 基于 Redis ZSet 的原子滑动窗口限流脚本：
//
// KEYS[1]: 限流 Key，格式为 danmaku:ratelimit:{user_id}
// ARGV[1]: 当前毫秒时间戳 (now)
// ARGV[2]: 窗口大小，单位毫秒 (windowMs，如 3000 表示 3 秒)
// ARGV[3]: 窗口内允许的最大条数 (limit，如 5)
// ARGV[4]: 本次请求的唯一成员标识 (member，如 "1765692000123-1"，防同毫秒覆盖)
//
// 返回值：1 = 放行；0 = 触发限流拦截
const slidingWindowLua = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

-- 1. 清除滑动窗口之前的过期记录
redis.call("ZREMRANGEBYSCORE", key, 0, now - window)

-- 2. 统计当前窗口内已有条数，达到上限则拒绝
local count = redis.call("ZCARD", key)
if count >= limit then
	return 0
end

-- 3. 未超限：写入本次记录并刷新 Key 过期时间（毫秒），放行
redis.call("ZADD", key, now, member)
redis.call("PEXPIRE", key, window)
return 1
`

// RateLimiter 基于 Redis + Lua 实现单用户滑动窗口发言限流
type RateLimiter struct {
	rdb    *redis.Client
	limit  int           // 窗口内允许的最大发言条数
	window time.Duration // 滑动窗口时长
	script *redis.Script // 预编译 Lua 脚本（底层优先走 EVALSHA 缓存）
	seq    atomic.Uint64 // 原子自增序号，确保同一毫秒内的多条请求 member 唯一
}

// NewRateLimiter 创建滑动窗口限流器（默认规则：每 3 秒最多发 5 条）
func NewRateLimiter(rdb *redis.Client, limit int, window time.Duration) *RateLimiter {
	if limit <= 0 {
		limit = defaultRateLimit
	}
	if window <= 0 {
		window = defaultRateWindow
	}
	return &RateLimiter{
		rdb:    rdb,
		limit:  limit,
		window: window,
		script: redis.NewScript(slidingWindowLua),
	}
}

func rateLimitKey(userID int64) string {
	return fmt.Sprintf("danmaku:ratelimit:%d", userID)
}

// Allow 判断指定用户本次发言是否放行：
// true 表示放行，false 表示已超出当前滑动窗口限额
func (l *RateLimiter) Allow(ctx context.Context, userID int64) (bool, error) {
	now := time.Now().UnixMilli()
	windowMs := l.window.Milliseconds()
	member := fmt.Sprintf("%d-%d", now, l.seq.Add(1))

	res, err := l.script.Run(ctx, l.rdb, []string{rateLimitKey(userID)}, now, windowMs, l.limit, member).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}
