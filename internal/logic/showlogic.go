package logic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/zeromicro/go-zero/core/logx"
	"shortener/internal/cache"
	"shortener/internal/svc"
	"shortener/internal/types"
)

type ShowLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewShowLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ShowLogic {
	return &ShowLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *ShowLogic) Show(req *types.ShowRequest) (resp *types.ShowResponse, err error) {
	//查看短链接 -> 重定向到真实的链接
	//1. 根据短链接查询原始的长连接
	// 1. 布隆过滤器检查
	exist, err := l.svcCtx.Filter.Exists([]byte(req.ShortUrl))
	if err != nil {
		logx.Errorw("Filter.Exists failed", logx.LogField{Key: "err", Value: err.Error()})
		return nil, err
	}
	if !exist {
		return nil, errors.New("404")
	}

	// 2. 检查链接是否被标记为疑似失效
	statusCode, err := l.svcCtx.ShortUrlCache.IsSuspectDead(l.ctx, req.ShortUrl)
	if err != nil {
		logx.Errorw("IsSuspectDead check failed", logx.Field("shortUrl", req.ShortUrl), logx.Field("err", err.Error()))
	}
	if statusCode != 0 {
		return nil, fmt.Errorf("链接已失效(status=%d)", statusCode)
	}

	// 3. 使用singleflight保护
	key := "show:" + req.ShortUrl
	result, err, _ := l.svcCtx.SFGroup.Do(key, func() (interface{}, error) {
		// 使用请求上下文进行数据库和缓存操作
		return l.getLongUrl(l.ctx, req.ShortUrl)
	})

	if err != nil {
		return nil, err
	}

	// 4. 异步处理点击事件（使用独立上下文）
	go l.handleClickEvent(req.ShortUrl)

	return result.(*types.ShowResponse), nil
}

func (l *ShowLogic) getLongUrl(ctx context.Context, shortUrl string) (*types.ShowResponse, error) {
	// 先查缓存
	cacheData, err := l.svcCtx.ShortUrlCache.Get(ctx, shortUrl)
	if err != nil {
		logx.Errorw("Get cache failed", logx.Field("shortUrl", shortUrl), logx.Field("err", err.Error()))
	}

	if cacheData != nil && cacheData.LongUrl != "" {
		return &types.ShowResponse{LongUrl: cacheData.LongUrl}, nil
	}

	// 缓存未命中，查询数据库
	u, err := l.svcCtx.ShortUrlModel.FindOneBySurl(ctx, sql.NullString{String: shortUrl, Valid: true})
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, errors.New("404")
		}
		logx.Errorw("FindOneBySurl failed", logx.Field("shortUrl", shortUrl), logx.Field("err", err.Error()))
		return nil, err
	}

	longUrl := u.Lurl.String

	// 写入缓存
	newCacheData := &cache.CacheData{
		LongUrl: u.Lurl.String,
		MD5:     u.Md5.String,
	}
	if err := l.svcCtx.ShortUrlCache.Set(ctx, shortUrl, newCacheData); err != nil {
		logx.Errorw("Set cache failed", logx.Field("shortUrl", shortUrl), logx.Field("err", err.Error()))
	}

	return &types.ShowResponse{LongUrl: longUrl}, nil
}

func (l *ShowLogic) handleClickEvent(shortUrl string) {
	// 使用独立上下文进行异步操作
	ctx := context.Background()

	if l.svcCtx.KafkaProducer != nil {
		// 使用带重试的 Kafka 发送
		const maxRetries = 3
		err := l.svcCtx.KafkaProducer.SendClickEventWithRetry(shortUrl, maxRetries)
		if err != nil {
			logx.Errorw("Kafka send failed, fallback to direct update",
				logx.Field("err", err.Error()))
			// Kafka 失败时降级到直接更新 Redis
			l.updateClickCountDirectly(ctx, shortUrl)
		}
	} else {
		// 直接更新 Redis
		l.updateClickCountDirectly(ctx, shortUrl)
	}
}

func (l *ShowLogic) updateClickCountDirectly(ctx context.Context, shortUrl string) {
	_, err := l.svcCtx.ShortUrlCache.IncrementClick(ctx, shortUrl)
	if err != nil {
		logx.Errorw("Failed to increment click count", logx.Field("shortUrl", shortUrl), logx.Field("err", err.Error()))
	} else {
		logx.Infof("Click count updated for: %s", shortUrl)
	}
}
