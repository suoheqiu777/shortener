package cache

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	ShortUrlKeyPrefix = "shorturl:"
	ClickCountPrefix  = "clicks:"
	MD5MappingPrefix  = "md5:"
	SuspectDeadPrefix = "suspect_dead:"
	CacheExpiration   = 24 * time.Hour
	SuspectDeadExpiry = 72 * time.Hour // 疑似失效标记保留72小时
)

type ShortUrlCache struct {
	redisClient *redis.Redis
}

func NewShortUrlCache(redisClient *redis.Redis) *ShortUrlCache {
	return &ShortUrlCache{
		redisClient: redisClient,
	}
}

type CacheData struct {
	LongUrl string `json:"long_url"`
	MD5     string `json:"md5"`
}

// Get 根据短码获取缓存
func (c *ShortUrlCache) Get(ctx context.Context, shortCode string) (*CacheData, error) {
	key := ShortUrlKeyPrefix + shortCode
	data, err := c.redisClient.GetCtx(ctx, key)
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}
	if data == "" {
		return nil, nil
	}

	var cacheData CacheData
	if err := json.Unmarshal([]byte(data), &cacheData); err != nil {
		c.redisClient.DelCtx(ctx, key)
		return nil, err
	}

	return &cacheData, nil
}

// Set 设置短链接缓存
func (c *ShortUrlCache) Set(ctx context.Context, shortCode string, cacheData *CacheData) error {
	key := ShortUrlKeyPrefix + shortCode
	data, err := json.Marshal(cacheData)
	if err != nil {
		return err
	}
	return c.redisClient.SetexCtx(ctx, key, string(data), int(CacheExpiration.Seconds()))
}

// IncrementClick 增加点击量
func (c *ShortUrlCache) IncrementClick(ctx context.Context, shortCode string) (int64, error) {
	key := ClickCountPrefix + shortCode
	return c.redisClient.IncrCtx(ctx, key)
}

// GetClickCount 获取点击量
func (c *ShortUrlCache) GetClickCount(ctx context.Context, shortCode string) (int64, error) {
	key := ClickCountPrefix + shortCode
	data, err := c.redisClient.GetCtx(ctx, key)
	if err != nil {
		if err == redis.Nil {
			return 0, nil // 键不存在时返回0
		}
		return 0, err
	}
	// 将字符串转换为int64
	if data == "" {
		return 0, nil
	}
	count, err := strconv.ParseInt(data, 10, 64)
	if err != nil {
		return 0, err
	}
	return count, nil
}

// GetByMD5 根据MD5查询是否已存在长链接
func (c *ShortUrlCache) GetByMD5(ctx context.Context, md5 string) (string, error) {
	key := MD5MappingPrefix + md5
	shortCode, err := c.redisClient.GetCtx(ctx, key)
	if err == redis.Nil {
		return "", nil
	}
	return shortCode, err
}

// SetMD5Mapping 设置MD5到短码的映射
func (c *ShortUrlCache) SetMD5Mapping(ctx context.Context, md5, shortCode string) error {
	key := MD5MappingPrefix + md5
	return c.redisClient.SetexCtx(ctx, key, shortCode, int(CacheExpiration.Seconds()))
}

// GetClickCounts 批量获取点击量
func (c *ShortUrlCache) GetClickCounts(ctx context.Context, shortCodes []string) (map[string]int64, error) {
	counts := make(map[string]int64)

	for _, code := range shortCodes {
		count, err := c.GetClickCount(ctx, code)
		if err != nil {
			return nil, err
		}
		counts[code] = count
	}

	return counts, nil
}

// MarkSuspectDead 将短链接标记为疑似失效
func (c *ShortUrlCache) MarkSuspectDead(ctx context.Context, shortCode string, statusCode int) error {
	key := SuspectDeadPrefix + shortCode
	return c.redisClient.SetexCtx(ctx, key, strconv.Itoa(statusCode), int(SuspectDeadExpiry.Seconds()))
}

// IsSuspectDead 检查短链接是否被标记为疑似失效，返回状态码(0表示正常)
func (c *ShortUrlCache) IsSuspectDead(ctx context.Context, shortCode string) (int, error) {
	key := SuspectDeadPrefix + shortCode
	val, err := c.redisClient.GetCtx(ctx, key)
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if val == "" {
		return 0, nil
	}
	return strconv.Atoi(val)
}
