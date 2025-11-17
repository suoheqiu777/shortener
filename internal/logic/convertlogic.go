package logic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
	"shortener/internal/cache"
	"shortener/model"
	"shortener/pkg/base62"
	"shortener/pkg/urltool"

	"shortener/internal/svc"
	"shortener/internal/types"
	"shortener/pkg/connect"
	"shortener/pkg/md5"

	"github.com/zeromicro/go-zero/core/logx"
)

type ConvertLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewConvertLogic(ctx context.Context, svcCtx *svc.ServiceContext) *ConvertLogic {
	return &ConvertLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

// Convert 转链业务逻辑：输入一个长链接 -->转为短链接
func (l *ConvertLogic) Convert(req *types.ConvertRequest) (resp *types.ConvertResponse, err error) {
	//1. 校验输入的数据
	//1.1 数据不能为空
	//if req.LongUrl == "" {
	//	return nil, types.ParamError
	//}
	//使用validator包来做参数校验
	//1.2 输入的长链接能请求通的网址
	if !connect.Get(req.LongUrl) {
		return nil, errors.New("无效的链接")
	}
	//1.3 判断之前是否已经转链过
	//1.3.1 给长链接生成MD5值
	md5Value := md5.Sum([]byte(req.LongUrl)) //这里是项目中封装的md5方法
	//1.3.2 拿md5去数据库查是否存在
	//使用singleflight保护
	key := "convert:" + md5Value
	result, err, _ := l.svcCtx.SFGroup.Do(key, func() (interface{}, error) {
		u, err := l.svcCtx.ShortUrlModel.FindOneByMd5(l.ctx, sql.NullString{md5Value, true})
		if err != sqlx.ErrNotFound {
			if err == nil {
				return nil, fmt.Errorf("该链接已被转为%s", u.Surl.String)
			}
			logx.Errorw("ShortUrlModel.FindOneByMd5 failed", logx.LogField{Key: "err", Value: err.Error()})
			return nil, err
		}
		//1.4输入的不能是一个短链接
		//输入的是一个完整的url
		basePath, err := urltool.GetBasePath(req.LongUrl)
		if err != nil {
			logx.Errorw("urltool.GetBasePath failed", logx.LogField{Key: "lurl", Value: req.LongUrl}, logx.LogField{Key: "err", Value: err.Error()})
			return nil, err
		}
		_, err = l.svcCtx.ShortUrlModel.FindOneBySurl(l.ctx, sql.NullString{basePath, true})
		if err != sqlx.ErrNotFound {
			if err == nil {
				return nil, fmt.Errorf("该链接已经是短链了")
			}
			logx.Errorw("ShortUrlModel.FindOneBySurl failed", logx.LogField{Key: "err", Value: err.Error()})
			return nil, err
		}
		var short string
		for {
			//2. 取号 基于MySQL实现的发号器
			//来一个转链请求，使用 REPLACE INFO语句王sequence表插入一条数据，并且取出主键id作为号码
			seq, err := l.svcCtx.Sequence.Next()
			if err != nil {
				logx.Errorw("l.svcCtx.Sequence.Next failed", logx.LogField{Key: "err", Value: err.Error()})
				return nil, err
			}
			//3. 号码转短链
			//3.1 安全性
			//3.2 短域名避免某些特殊词比如 api fuck ass等
			short = base62.Int2String(seq)
			if _, ok := l.svcCtx.ShortUrlBlackList[short]; !ok {
				break // 生成不在黑名单的短链接就跳出循环
			}
		}
		//4. 存储长短链接映射关系
		if _, err := l.svcCtx.ShortUrlModel.Insert(l.ctx, &model.ShortUrlMap{
			Md5:  sql.NullString{md5Value, true},
			Lurl: sql.NullString{req.LongUrl, true},
			Surl: sql.NullString{short, true},
		}); err != nil {
			logx.Errorw("ShortUrlModel.Insert failed", logx.LogField{Key: "err", Value: err.Error()})
		}
		//将生成的短链接加入到布隆过滤器中
		if err := l.svcCtx.Filter.Add([]byte(short)); err != nil {
			logx.Errorw("BloomFilter.Add failed", logx.LogField{Key: "err", Value: err.Error()})
		}

		//5.设置缓存
		cacheData := &cache.CacheData{
			LongUrl: req.LongUrl,
			MD5:     md5Value,
		}

		if err := l.svcCtx.ShortUrlCache.Set(l.ctx, short, cacheData); err != nil {
			logx.Errorw("Set cache failed", logx.Field("err", err.Error()))
		}

		if err := l.svcCtx.ShortUrlCache.SetMD5Mapping(l.ctx, md5Value, short); err != nil {
			logx.Errorw("Set MD5 mapping failed", logx.Field("err", err.Error()))
		}
		//6. 返回响应
		// 6.1 返回短域名+短链接
		shortUrl := l.svcCtx.Config.ShortDomain + "/" + short
		return &types.ConvertResponse{
			ShortUrl: shortUrl,
		}, nil
	})

	if err != nil {
		return nil, err
	}

	// 安全的类型转换
	if response, ok := result.(*types.ConvertResponse); ok {
		return response, nil
	}

	return nil, errors.New("内部错误：返回类型不正确")
}
