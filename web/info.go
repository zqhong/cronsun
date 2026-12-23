package web

import (
	"context"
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

	overview.JobExecuted, _ = cronsun.JobLogStat()
	end := time.Now()
	begin := end.AddDate(0, 0, 1-days)
	statList, _ := cronsun.JobLogDailyStat(begin, end)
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
	if repo != nil && repo.Jobs != nil {
		if total, err := repo.Jobs.Count(context.Background()); err == nil {
			overview.TotalJobs = total
		}
	}

	outJSON(ctx.W, overview)
}
