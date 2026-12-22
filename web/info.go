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

	const day = 24 * time.Hour
	days := 7

	overview.JobExecuted, _ = cronsun.JobLogStat()
	end := time.Now()
	begin := end.Add(time.Duration(1-days) * day)
	statList, _ := cronsun.JobLogDailyStat(begin, end)
	list := make([]*cronsun.StatExecuted, days)
	cur := begin

	for i := range days {
		date := cur.Format("2006-01-02")
		var se *cronsun.StatExecuted

		for j := range statList {
			if statList[j].Date == date {
				se = statList[j]
				statList = statList[1:]
				break
			}
		}

		if se != nil {
			list[i] = se
		} else {
			list[i] = &cronsun.StatExecuted{Date: date}
		}

		cur = cur.Add(day)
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
