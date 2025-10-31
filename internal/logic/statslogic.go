package logic

import (
	"context"
	"shortener/internal/svc"
	"shortener/internal/types"

	"github.com/zeromicro/go-zero/core/logx"
)

type StatsLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewStatsLogic(ctx context.Context, svcCtx *svc.ServiceContext) *StatsLogic {
	return &StatsLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *StatsLogic) Stats(req *types.StatsRequest) (resp *types.StatsResponse, err error) {
	clicks, err := l.svcCtx.ShortUrlCache.GetClickCount(l.ctx, req.ShortUrl)
	if err != nil {
		logx.Errorw("Get click count failed", logx.Field("err", err.Error()))
		clicks = 0
	}

	cacheData, _ := l.svcCtx.ShortUrlCache.Get(l.ctx, req.ShortUrl)
	longUrl := ""
	if cacheData != nil {
		longUrl = cacheData.LongUrl
	}

	return &types.StatsResponse{
		ShortUrl: req.ShortUrl,
		LongUrl:  longUrl,
		Clicks:   clicks,
	}, nil
}
