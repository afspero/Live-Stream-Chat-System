package mq

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const DefaultTopic = "danmaku_events"

// Producer 基于 franz-go 的异步 Kafka 生产者（微批攒发，不阻塞实时广播）
type Producer struct {
	client *kgo.Client
	topic  string
}

// NewProducer 初始化 franz-go 异步生产者并 Ping 校验 Kafka 连通性
func NewProducer(ctx context.Context, brokers []string, topic string) (*Producer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("kafka brokers cannot be empty")
	}
	if topic == "" {
		topic = DefaultTopic
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
		kgo.ProducerLinger(20*time.Millisecond),  // 20ms 微批攒发
		kgo.RecordDeliveryTimeout(5*time.Second), // 单条投递超时上限
		kgo.RequiredAcks(kgo.AllISRAcks()),       // 等待所有 ISR 落盘确认
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping kafka %v: %w", brokers, err)
	}
	return &Producer{client: client, topic: topic}, nil
}

// PublishEvent 按 roomID 分区异步投递弹幕（同房间有序，失败仅记日志不阻塞主链路）
func (p *Producer) PublishEvent(ctx context.Context, roomID int64, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rec := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(strconv.FormatInt(roomID, 10)),
		Value: append([]byte(nil), payload...),
	}
	p.client.Produce(ctx, rec, func(r *kgo.Record, err error) {
		if err != nil {
			log.Printf("kafka produce error (topic=%s room=%d): %v", r.Topic, roomID, err)
		}
	})
	return nil
}

// Close 退出前先 Flush 内存缓冲再关闭连接
func (p *Producer) Close() {
	if p == nil || p.client == nil {
		return
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.client.Flush(flushCtx); err != nil {
		log.Printf("kafka producer flush error: %v", err)
	}
	p.client.Close()
}

// SplitBrokers 解析逗号分隔的 Broker 地址列表
func SplitBrokers(raw string) []string {
	var res []string
	for _, p := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(p); s != "" {
			res = append(res, s)
		}
	}
	return res
}
