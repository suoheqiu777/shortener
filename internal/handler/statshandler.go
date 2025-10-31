package handler

import (
	"net/http"

	"github.com/zeromicro/go-zero/rest/httpx"
	"shortener/internal/logic"
	"shortener/internal/svc"
	"shortener/internal/types"
)

func StatsHandler(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.StatsRequest
		if err := httpx.Parse(r, &req); err != nil {
			httpx.Error(w, err)
			return
		}

		l := logic.NewStatsLogic(r.Context(), svcCtx)
		resp, err := l.Stats(&req)
		if err != nil {
			httpx.Error(w, err)
		} else {
			httpx.OkJson(w, resp)
		}
	}
}
