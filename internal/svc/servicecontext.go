package svc

import (
	"time"

	"github.com/zeromicro/go-zero/core/bloom"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"golang.org/x/sync/singleflight"
	"shortener/internal/cache"
	"shortener/internal/config"
	"shortener/internal/inspector"
	"shortener/internal/kafka"
	"shortener/model"
	"shortener/sequence"
)

type ServiceContext struct {
	Config            config.Config
	ShortUrlModel     model.ShortUrlMapModel
	Sequence          *sequence.MySQL
	ShortUrlBlackList map[string]struct{}
	RedisClient       *redis.Redis
	ShortUrlCache     *cache.ShortUrlCache
	Filter            *bloom.Filter
	SFGroup           singleflight.Group
	KafkaProducer     *kafka.Producer
	Inspector         *inspector.Inspector
}

func NewServiceContext(c config.Config) *ServiceContext {
	conn := sqlx.NewMysql(c.ShortUrlDB.DSN)
	redisClient := redis.MustNewRedis(c.CacheRedis[0].RedisConf)

	m := make(map[string]struct{}, len(c.ShortUrlBlackList))
	for _, v := range c.ShortUrlBlackList {
		m[v] = struct{}{}
	}

	store := redis.New(c.CacheRedis[0].Host, func(r *redis.Redis) {
		r.Type = redis.NodeType
	})
	filter := bloom.New(store, "bloom_filter", 20*(1<<20))
	shortUrlCache := cache.NewShortUrlCache(redisClient)
	shortUrlModel := model.NewShortUrlMapModel(conn, c.CacheRedis)

	var kafkaProducer *kafka.Producer
	if c.Kafka.Enabled && len(c.Kafka.Brokers) > 0 {
		var err error
		kafkaProducer, err = kafka.NewProducer(c.Kafka.Brokers, c.Kafka.Topic)
		if err != nil {
			logx.Errorf("Failed to create Kafka producer: %v", err)
		} else {
			logx.Info("Kafka producer initialized successfully")
		}
	}

	var ins *inspector.Inspector
	if c.Inspector.Enabled {
		intervalM := c.Inspector.IntervalM
		if intervalM <= 0 {
			intervalM = 10
		}
		batchSize := c.Inspector.BatchSize
		if batchSize <= 0 {
			batchSize = 100
		}
		ins = inspector.New(shortUrlModel, shortUrlCache, kafkaProducer, time.Duration(intervalM)*time.Minute, batchSize)
	}

	return &ServiceContext{
		Config:            c,
		ShortUrlModel:     shortUrlModel,
		Sequence:          sequence.NewMySQL(c.Sequence.DSN),
		ShortUrlBlackList: m,
		Filter:            filter,
		RedisClient:       redisClient,
		ShortUrlCache:     shortUrlCache,
		SFGroup:           singleflight.Group{},
		KafkaProducer:     kafkaProducer,
		Inspector:         ins,
	}
}
