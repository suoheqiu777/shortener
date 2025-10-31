package logic

import (
	"context"
	"database/sql"
	"errors"
	"shortener/internal/cache"
	"shortener/internal/svc"
	"shortener/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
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
	//1.0  布隆过滤器
	//不存在的缓存直接返回404，不需要后续处理
	//a. 基于内存版本,服务重启后就没了，所以每次重启都要加载一下已有的短链接（从数据库中查询）
	//b. 基于reids版本
	exist, err := l.svcCtx.Filter.Exists([]byte(req.ShortUrl))
	if err != nil {
		logx.Errorw("Filter.Exists failed", logx.LogField{Key: "err", Value: err.Error()})
		return nil, err
	}
	//不存在的短链接直接返回
	if !exist {
		return nil, errors.New("404")
	}
	//1.1 查询数据库之前可增加缓存层
	// 2. 先查Redis缓存
	cacheData, err := l.svcCtx.ShortUrlCache.Get(l.ctx, req.ShortUrl)
	if err != nil {
		logx.Errorw("Get cache failed", logx.Field("err", err.Error()))
	}
	var longUrl string
	if cacheData != nil && cacheData.LongUrl != "" {
		longUrl = cacheData.LongUrl
		// 缓存命中，异步更新点击量
		// 异步更新点击量（使用background context避免上下文取消）
		go l.incrementClickCount(context.Background(), req.ShortUrl)
	} else {
		// 3. 缓存未命中，查询数据库
		u, err := l.svcCtx.ShortUrlModel.FindOneBySurl(l.ctx, sql.NullString{req.ShortUrl, true})
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, errors.New("404")
			}
			logx.Errorw("FindOneBySurl failed", logx.Field("err", err.Error()))
			return nil, err
		}

		longUrl = u.Lurl.String

		// 4. 将查询结果写入缓存
		newCacheData := &cache.CacheData{
			LongUrl: u.Lurl.String,
			MD5:     u.Md5.String,
		}
		if err := l.svcCtx.ShortUrlCache.Set(l.ctx, req.ShortUrl, newCacheData); err != nil {
			logx.Errorw("Set cache failed", logx.Field("err", err.Error()))
		}
		// 异步更新点击量
		go l.incrementClickCount(context.Background(), req.ShortUrl)

		return &types.ShowResponse{LongUrl: longUrl}, nil
	}
	//go-zero的缓存支持singleflight
	u, err := l.svcCtx.ShortUrlModel.FindOneBySurl(l.ctx, sql.NullString{req.ShortUrl, true})
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, errors.New("404")
		}
		logx.Errorw("ShortUrlModel.FindOneBySurl failed", logx.LogField{Key: "err", Value: err.Error()})
		return nil, err
	}

	//2. 返回查询到的长连接，在调用handler的时候进行重定向
	return &types.ShowResponse{
		LongUrl: u.Lurl.String,
	}, nil
}

// loadDataToBloomFilter 加载已有的短链接数据到布隆过滤器
func loadDataToBloomFilter() {

}
func (l *ShowLogic) incrementClickCount(ctx context.Context, shortCode string) {
	_, err := l.svcCtx.ShortUrlCache.IncrementClick(ctx, shortCode)
	if err != nil {
		logx.Errorw("IncrementClick failed", logx.Field("shortCode", shortCode), logx.Field("err", err.Error()))
	}
}
