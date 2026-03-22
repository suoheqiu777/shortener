package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/zeromicro/go-zero/core/logx"
)

type ClickEvent struct {
	ShortUrl  string    `json:"short_url"`
	Timestamp time.Time `json:"timestamp"`
}

// HealthEvent 链接健康检查失效事件
type HealthEvent struct {
	ShortUrl   string    `json:"short_url"`
	LongUrl    string    `json:"long_url"`
	StatusCode int       `json:"status_code"`
	Timestamp  time.Time `json:"timestamp"`
}

type Producer struct {
	writer *kafka.Writer
	topic  string
}

func NewProducer(brokers []string, topic string) (*Producer, error) {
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

	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
		},
		topic: topic,
	}, nil
}

func (p *Producer) SendClickEventWithRetry(shortUrl string, maxRetries int) error {
	if p == nil {
		return fmt.Errorf("Kafka producer is not initialized")
	}

	if p.writer == nil {
		logx.Errorf("Kafka producer writer is not initialized (writer is nil)")
		return fmt.Errorf("Kafka producer is not initialized")
	}

	event := ClickEvent{
		ShortUrl:  shortUrl,
		Timestamp: time.Now(),
	}

	eventJSON, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("Failed to marshal event: %v", err)
	}

	// 带重试的发送
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)

		err := p.writer.WriteMessages(ctx, kafka.Message{
			Value: eventJSON,
		})
		cancel()

		if err == nil {
			logx.Infof("Kafka message sent successfully for: %s", shortUrl)
			return nil
		}

		lastErr = err
		logx.Errorf("Kafka send failed (attempt %d): %v", i+1, err)

		if i < maxRetries-1 {
			time.Sleep(time.Duration(i+1) * time.Second)
		}
	}

	return fmt.Errorf("Failed to send Kafka message after %d attempts: %v", maxRetries, lastErr)
}

func (p *Producer) Close() error {
	if p == nil {
		return nil
	}
	if p.writer == nil {
		return nil
	}
	err := p.writer.Close()
	p.writer = nil
	if err != nil {
		logx.Errorf("Error closing Kafka producer: %v", err)
		return err
	}
	logx.Infof("Kafka producer for topic %s closed", p.topic)
	return nil
}

// SendHealthEvent 发送链接健康检查失效事件
func (p *Producer) SendHealthEvent(shortUrl, longUrl string, statusCode int) error {
	if p == nil || p.writer == nil {
		return fmt.Errorf("Kafka producer is not initialized")
	}

	event := HealthEvent{
		ShortUrl:   shortUrl,
		LongUrl:    longUrl,
		StatusCode: statusCode,
		Timestamp:  time.Now(),
	}
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return p.writer.WriteMessages(ctx, kafka.Message{Value: eventJSON})
}
