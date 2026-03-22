package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"shortener/internal/cache"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/core/logx"
)

type Consumer struct {
	reader    *kafka.Reader
	cache     *cache.ShortUrlCache
	shutdown  chan struct{}
	isRunning int32
}

func NewConsumer(brokers []string, topic string, cache *cache.ShortUrlCache) (*Consumer, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("Kafka brokers are empty")
	}

	// 验证 Kafka 连接
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return nil, fmt.Errorf("Failed to connect to Kafka: %v", err)
	}
	defer conn.Close()

	// 检查主题是否存在
	partitions, err := conn.ReadPartitions()
	if err != nil {
		logx.Errorf("Failed to read partitions: %v", err)
		return nil, fmt.Errorf("Failed to read partitions: %v", err)
	}

	topicExists := false
	for _, p := range partitions {
		if p.Topic == topic {
			topicExists = true
			break
		}
	}

	if !topicExists {
		logx.Errorf("Kafka topic %s does not exist, it will be created automatically", topic)
	}

	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: "short_url_clicks",
		}),
		cache:     cache,
		shutdown:  make(chan struct{}),
		isRunning: 0,
	}, nil
}

func (c *Consumer) Start() error {
	if atomic.LoadInt32(&c.isRunning) == 1 {
		return fmt.Errorf("Consumer is already running")
	}

	atomic.StoreInt32(&c.isRunning, 1)

	go func() {
		logx.Info("Kafka consumer started")
		defer atomic.StoreInt32(&c.isRunning, 0)

		for {
			select {
			case <-c.shutdown:
				logx.Info("Kafka consumer received shutdown signal")
				return
			default:
				msg, err := c.reader.ReadMessage(context.Background())
				if err != nil {
					logx.Errorf("Failed to read message from Kafka: %v", err)
					time.Sleep(5 * time.Second)
					continue
				}

				var event ClickEvent
				if err := json.Unmarshal(msg.Value, &event); err != nil {
					logx.Errorf("Failed to unmarshal click event: %v", err)
					continue
				}

				// 处理点击事件
				if err := c.processClickEvent(event); err != nil {
					logx.Errorf("Failed to process click event: %v", err)
				}
			}
		}
	}()

	return nil
}

func (c *Consumer) processClickEvent(event ClickEvent) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 更新 Redis 点击量
	clickCount, err := c.cache.IncrementClick(ctx, event.ShortUrl)
	if err != nil {
		return err
	}

	logx.Infof("Processed click event for %s, total clicks: %d", event.ShortUrl, clickCount)
	return nil
}

func (c *Consumer) Stop() error {
	if atomic.LoadInt32(&c.isRunning) == 0 {
		return nil
	}

	close(c.shutdown)

	// 等待消费者停止
	timeout := time.After(10 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if atomic.LoadInt32(&c.isRunning) == 0 {
				if err := c.reader.Close(); err != nil {
					return fmt.Errorf("Failed to close Kafka reader: %v", err)
				}
				logx.Info("Kafka consumer stopped")
				return nil
			}
		case <-timeout:
			return fmt.Errorf("Timeout waiting for Kafka consumer to stop")
		}
	}
}

func (c *Consumer) IsRunning() bool {
	return atomic.LoadInt32(&c.isRunning) == 1
}
