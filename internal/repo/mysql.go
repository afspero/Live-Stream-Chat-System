package repo

import (
	"context"
	"fmt"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	// DefaultMySQLDSN 本地开发默认连接串（对应 docker-compose.yml 中映射的 3307 端口）
	DefaultMySQLDSN = "root:root@tcp(localhost:3307)/live_house?charset=utf8mb4&parseTime=True&loc=Local"
)

// NewMySQLDB 初始化 GORM MySQL 连接、配置底层连接池并执行 Ping 探活
func NewMySQLDB(ctx context.Context, dsn string) (*gorm.DB, error) {
	if dsn == "" {
		dsn = DefaultMySQLDSN
	}

	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		// 仅打印慢查询与错误日志，避免高并发批量写入时刷屏
		Logger: logger.Default.LogMode(logger.Warn),
		// 批量插入本身已足够简单，关闭默认事务包裹减少一次 BEGIN/COMMIT 往返开销
		SkipDefaultTransaction: true,
	})
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("get sql.DB: %w", err)
	}

	// 连接池调优：限制最大连接数防止压测打满 MySQL max_connections，保持适量热连接复用
	sqlDB.SetMaxOpenConns(50)
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetConnMaxLifetime(30 * time.Minute)
	sqlDB.SetConnMaxIdleTime(5 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(pingCtx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}

	return db, nil
}
