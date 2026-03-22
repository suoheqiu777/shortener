package model

import (
	"context"
	"fmt"

	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

var _ ShortUrlMapModel = (*customShortUrlMapModel)(nil)

type (
	// ShortUrlMapModel is an interface to be customized, add more methods here,
	// and implement the added methods in customShortUrlMapModel.
	ShortUrlMapModel interface {
		shortUrlMapModel
		FindBatch(ctx context.Context, limit int, offset uint64) ([]*ShortUrlMap, error)
	}

	customShortUrlMapModel struct {
		*defaultShortUrlMapModel
	}
)

// NewShortUrlMapModel returns a model for the database table.
func NewShortUrlMapModel(conn sqlx.SqlConn, c cache.CacheConf, opts ...cache.Option) ShortUrlMapModel {
	return &customShortUrlMapModel{
		defaultShortUrlMapModel: newShortUrlMapModel(conn, c, opts...),
	}
}

// FindBatch 分页查询所有未删除的短链接记录，用于健康巡检
func (m *customShortUrlMapModel) FindBatch(ctx context.Context, limit int, offset uint64) ([]*ShortUrlMap, error) {
	query := fmt.Sprintf("select %s from %s where `is_del` = 0 limit ? offset ?", shortUrlMapRows, m.table)
	var rows []*ShortUrlMap
	err := m.QueryRowsNoCacheCtx(ctx, &rows, query, limit, offset)
	return rows, err
}
