package main

import (
	"flag"
	"fmt"
	"github.com/zeromicro/go-zero/core/logx"
	"os"
	"os/signal"
	"shortener/internal/kafka"
	"shortener/pkg/base62"
	"syscall"
	"time"

	"shortener/internal/config"
	"shortener/internal/handler"
	"shortener/internal/svc"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/rest"
)

var configFile = flag.String("f", "etc/shortener-api.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)
	fmt.Printf("config = %v", c)

	// base62模块的初始化
	base62.MustInit(c.BaseString)

	server := rest.MustNewServer(c.RestConf)
	defer server.Stop()

	ctx := svc.NewServiceContext(c)

	// 启动 Kafka 消费者（独立初始化，避免循环依赖）
	var kafkaConsumer *kafka.Consumer
	if c.Kafka.Enabled && len(c.Kafka.Brokers) > 0 {
		var err error
		kafkaConsumer, err = kafka.NewConsumer(c.Kafka.Brokers, c.Kafka.Topic, ctx.ShortUrlCache)
		if err != nil {
			logx.Errorf("Failed to create Kafka consumer: %v", err)
		} else {
			if err := kafkaConsumer.Start(); err != nil {
				logx.Errorf("Failed to start Kafka consumer: %v", err)
			} else {
				logx.Info("Kafka consumer started successfully")
			}
		}
	}

	handler.RegisterHandlers(server, ctx)

	// 启动链接健康巡检器
	if ctx.Inspector != nil {
		ctx.Inspector.Start()
	}

	// 优雅关机处理
	setupGracefulShutdown(server, ctx, kafkaConsumer)

	fmt.Printf("Starting server at %s:%d...\n", c.Host, c.Port)
	server.Start()
}

func setupGracefulShutdown(server *rest.Server, svcCtx *svc.ServiceContext, kafkaConsumer *kafka.Consumer) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		logx.Infof("Received signal %s, starting graceful shutdown...", sig)

		// 1. 停止接收新 HTTP 请求
		logx.Info("Stopping HTTP server...")
		server.Stop()
		logx.Info("HTTP server stopped")

		// 2. 停止 Kafka 消费者（等待处理中的消息完成）
		if kafkaConsumer != nil && kafkaConsumer.IsRunning() {
			logx.Info("Stopping Kafka consumer...")
			if err := kafkaConsumer.Stop(); err != nil {
				logx.Errorf("Failed to stop Kafka consumer: %v", err)
			} else {
				logx.Info("Kafka consumer stopped")
			}
		}

		// 3. 停止链接健康巡检器
		if svcCtx.Inspector != nil {
			svcCtx.Inspector.Stop()
		}

		// 4. 关闭 Kafka 生产者（等待异步消息发送完成）
		if svcCtx.KafkaProducer != nil {
			logx.Info("Closing Kafka producer...")
			// 等待一段时间让异步消息发送完成
			time.Sleep(2 * time.Second)
			if err := svcCtx.KafkaProducer.Close(); err != nil {
				logx.Errorf("Failed to close Kafka producer: %v", err)
			} else {
				logx.Info("Kafka producer closed")
			}
		}

		logx.Info("Graceful shutdown completed")
		os.Exit(0)
	}()
}
