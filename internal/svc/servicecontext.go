package svc

import (
	"github.com/zeromicro/go-zero/core/bloom"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"golang.org/x/sync/singleflight"

	"shortener/internal/cache"
	"shortener/internal/config"
	"shortener/intern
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
	//bloom filter
	Filter        *bloom.Filter
	SFGroup       singleflight.Group
	KafkaProducer *kafka.Producer
}

func NewServiceContext(c config.Config) *ServiceContext {
	// 初始化数据库连接
	conn := sqlx.NewMysql(c.ShortUrlDB.DSN)
	// 初始化Redis客户端
	redisClient := redis.MustNewRedis(c.CacheRedis[0].RedisConf)
	//把配置文件中的黑名单加载到map中，方便判断
	m := make(map[string]struct{}, len(c.ShortUrlBlackList))
	for _, v := range c.ShortUrlBlackList {
		m[v] = struct{}{}
	}
	//初始化布隆过滤器
	//初始化 redisBitSet
	store := redis.New(c.CacheRedis[0].Host, func(r *redis.Redis) {
		r.Type = redis.NodeType
	})
	//声明一个bitSet，key="test_key"名且bits是1024位
	filter := bloom.New(store, "bloom_filter", 20*(1<<20))
	shortUrlCache := cache.NewShortUrlCache(redisClient)

	// Kafka 生产者（带配置验证）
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

	return &ServiceContext{
		Config:            c,
		ShortUrlModel:     model.NewShortUrlMapModel(conn, c.CacheRedis),
		Sequence:          sequence.NewMySQL(c.Sequence.DSN),
		ShortUrlBlackList: m, //短链接黑名单map
		Filter:            filter,
		RedisClient:       redisClient,
		ShortUrlCache:     shortUrlCache,
		SFGroup:           singleflight.Group{},
		KafkaProducer:     kafkaProducer,
	}
}
