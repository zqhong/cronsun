package web

import (
	"errors"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/mux"

	"github.com/shunfei/cronsun"
)

func EnsureJobLogIndex() {
	_ = cronsun.EnsureJobLogIndex()
}

type JobLog struct{}

func (jl *JobLog) GetDetail(ctx *Context) {
	vars := mux.Vars(ctx.R)
	id := strings.TrimSpace(vars["id"])
	if id == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "empty log id.")
		return
	}

	logDetail, err := cronsun.GetJobLogByID(id)
	if err != nil {
		if errors.Is(err, cronsun.ErrInvalidID) {
			outJSONWithCode(ctx.W, http.StatusBadRequest, "invalid ObjectId.")
			return
		}
		statusCode := http.StatusInternalServerError
		if errors.Is(err, cronsun.ErrNotFound) {
			statusCode = http.StatusNotFound
			err = nil
		}
		if err != nil {
			outJSONWithCode(ctx.W, statusCode, err.Error())
		} else {
			outJSONWithCode(ctx.W, statusCode, nil)
		}
		return
	}

	outJSON(ctx.W, logDetail)
}

func (jl *JobLog) GetList(ctx *Context) {
	hostnames := getStringArrayFromQuery("hostnames", ctx.R)
	ips := getStringArrayFromQuery("ips", ctx.R)
	names := getStringArrayFromQuery("names", ctx.R)
	ids := getStringArrayFromQuery("ids", ctx.R)
	begin := getTime(ctx.R.FormValue("begin"))
	end := getTime(ctx.R.FormValue("end"))
	page := getPage(ctx.R.FormValue("page"))
	failedOnly := ctx.R.FormValue("failedOnly") == "true"
	pageSize := getPageSize(ctx.R.FormValue("pageSize"))

	filter := cronsun.JobLogFilter{
		Hostnames:  hostnames,
		Names:      names,
		IPs:        ips,
		JobIDs:     ids,
		Begin:      begin,
		FailedOnly: failedOnly,
	}
	if !end.IsZero() {
		filter.EndExclusive = end.Add(time.Hour * 24)
	}
	opts := cronsun.LogListOptions{
		Page:     page,
		PageSize: pageSize,
		Order:    cronsun.SortDesc,
	}

	var pager struct {
		Total int               `json:"total"`
		List  []*cronsun.JobLog `json:"list"`
	}
	var err error
	if ctx.R.FormValue("latest") == "true" {
		var latestLogList []*cronsun.JobLatestLog
		latestLogList, pager.Total, err = cronsun.GetJobLatestLogList(filter, opts)
		for i := range latestLogList {
			if latestLogList[i].ID == "" {
				latestLogList[i].ID = latestLogList[i].RefLogID
			}
			pager.List = append(pager.List, &latestLogList[i].JobLog)
		}
	} else {
		pager.List, pager.Total, err = cronsun.GetJobLogList(filter, opts)
	}
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	pager.Total = int(math.Ceil(float64(pager.Total) / float64(pageSize)))
	outJSON(ctx.W, pager)
}
