package config

import (
	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/rest"
)

type Config struct {
	rest.RestConf

	ShortUrlDB struct {
		DSN string
	}
	CacheRedis        cache.CacheConf
	ShortDomain       string
	BaseString        string
	ShortUrlBlackList []string
	Sequence          struct {
		DSN string
	}
	Kafka struct {
		Brokers []string
		Topic   string
		Enabled bool
	}
	Inspector struct {
		Enabled   bool
		IntervalM int // 巡检间隔（分钟），默认10
		BatchSize int // 每批巡检数量，默认100
	}
}
