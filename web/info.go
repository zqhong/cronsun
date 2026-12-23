package web

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/shunfei/cronsun"
)

type Info struct{}

func (inf *Info) Overview(ctx *Context) {
	overview := struct {
		TotalJobs        int64                   `json:"totalJobs"`
		JobExecuted      *cronsun.StatExecuted   `json:"jobExecuted"`
		JobExecutedDaily []*cronsun.StatExecuted `json:"jobExecutedDaily"`
	}{}

	const days = 7

	stat, err := cronsun.JobLogStat()
	if err != nil && !errors.Is(err, cronsun.ErrNotFound) {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	overview.JobExecuted = stat
	end := time.Now()
	begin := end.AddDate(0, 0, 1-days)
	statList, err := cronsun.JobLogDailyStat(begin, end)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	statByDate := make(map[string]*cronsun.StatExecuted, len(statList))
	for _, se := range statList {
		if se != nil {
			statByDate[se.Date] = se
		}
	}
	list := make([]*cronsun.StatExecuted, days)
	cur := begin

	for i := range days {
		date := cur.Format("2006-01-02")
		if se, ok := statByDate[date]; ok {
			list[i] = se
		} else {
			list[i] = &cronsun.StatExecuted{Date: date}
		}
		cur = cur.AddDate(0, 0, 1)
	}

	overview.JobExecutedDaily = list
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}
	total, err := repo.Jobs.Count(context.Background())
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	overview.TotalJobs = total

	outJSON(ctx.W, overview)
}

const (
	healthStatusKey      = "status"
	healthErrorKey       = "error"
	healthStatusOK       = "ok"
	healthStatusNotReady = "not ready"
)

// readyzHandler 检查 SQL 依赖可用性，并附带当前心跳活跃节点数，供就绪探针判断。
func readyzHandler(w http.ResponseWriter, r *http.Request) {
	storage := cronsun.GetSQLStorage()
	if storage == nil || storage.DB() == nil {
		outJSONWithCode(w, http.StatusServiceUnavailable, map[string]string{
			healthStatusKey: healthStatusNotReady,
			healthErrorKey:  "sql storage is not initialized",
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := storage.DB().PingContext(ctx); err != nil {
		outJSONWithCode(w, http.StatusServiceUnavailable, map[string]string{
			healthStatusKey: healthStatusNotReady,
			healthErrorKey:  err.Error(),
		})
		return
	}
	nodesAlive := 0
	if repo := cronsun.DefaultRepository(); repo != nil && repo.Nodes != nil {
		nodes, err := repo.Nodes.List(ctx)
		if err != nil {
			outJSONWithCode(w, http.StatusServiceUnavailable, map[string]string{
				healthStatusKey: healthStatusNotReady,
				healthErrorKey:  err.Error(),
			})
			return
		}
		now := time.Now().UTC()
		for _, n := range nodes {
			if n != nil && n.Alived && n.ExpireAt.After(now) {
				nodesAlive++
			}
		}
	}
	outJSONWithCode(w, http.StatusOK, map[string]any{healthStatusKey: healthStatusOK, "nodesAlive": nodesAlive})
}
