package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gorilla/mux"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

type Job struct{}

func (j *Job) GetJob(ctx *Context) {
	vars := mux.Vars(ctx.R)
	job, err := cronsun.GetJob(vars["group"], vars["id"])
	var statusCode int
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			statusCode = http.StatusNotFound
		} else {
			statusCode = http.StatusInternalServerError
		}
		outJSONWithCode(ctx.W, statusCode, err.Error())
		return
	}

	outJSON(ctx.W, job)
}

func (j *Job) DeleteJob(ctx *Context) {
	vars := mux.Vars(ctx.R)
	err := cronsun.DeleteJob(vars["group"], vars["id"])
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}

func (j *Job) ChangeJobStatus(ctx *Context) {
	job := &cronsun.Job{}
	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&job)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	vars := mux.Vars(ctx.R)
	job, err = j.updateJobStatus(vars["group"], vars["id"], job.Pause)
	if err != nil {
		outJSONWithCode(ctx.W, updateJobErrorStatus(err), err.Error())
		return
	}

	outJSON(ctx.W, job)
}

func (j *Job) updateJobStatus(group, id string, isPause bool) (*cronsun.Job, error) {
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil {
		return nil, cronsun.ErrNotInitialized
	}

	originJob, err := repo.Jobs.Get(context.Background(), group, id)
	if err != nil {
		return nil, err
	}

	if originJob.Pause == isPause {
		return originJob, nil
	}

	rev := originJob.Version
	originJob.Pause = isPause
	if err := repo.Jobs.Update(context.Background(), originJob, rev); err != nil {
		return nil, err
	}

	return originJob, nil
}

func (j *Job) BatchChangeJobStatus(ctx *Context) {
	var jobIDs []string
	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&jobIDs)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	vars := mux.Vars(ctx.R)
	op := vars["op"]
	var isPause bool
	switch op {
	case "pause":
		isPause = true
	case "start":
	default:
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Unknow batch operation.")
		return
	}

	var updated int
	var failures []string
	for i := range jobIDs {
		id := strings.Split(jobIDs[i], "/") // [Group, ID]
		if len(id) != 2 || id[0] == "" || id[1] == "" {
			failures = append(failures, jobIDs[i]+" (invalid id format)")
			continue
		}

		_, err = j.updateJobStatus(id[0], id[1], isPause)
		if err != nil {
			failures = append(failures, fmt.Sprintf("%s/%s (%s)", id[0], id[1], err.Error()))
			continue
		}
		updated++
	}

	message := fmt.Sprintf("%d of %d updated.", updated, len(jobIDs))
	if len(failures) > 0 {
		message += " failed: " + strings.Join(failures, "; ")
	}
	outJSON(ctx.W, message)
}

func (j *Job) UpdateJob(ctx *Context) {
	job := &struct {
		*cronsun.Job
		OldGroup string `json:"oldGroup"`
	}{}

	decoder := json.NewDecoder(ctx.R.Body)
	err := decoder.Decode(&job)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}
	_ = ctx.R.Body.Close()

	if err = job.Check(); err != nil {
		outJSONWithCode(ctx.W, http.StatusBadRequest, err.Error())
		return
	}

	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	isCreate := job.ID == ""
	successCode := http.StatusOK
	if isCreate {
		successCode = http.StatusCreated
		job.ID = cronsun.NextID()
	} else {
		job.OldGroup = strings.TrimSpace(job.OldGroup)
		if job.OldGroup == "" {
			job.OldGroup = job.Group
		}
	}

	switch {
	case isCreate:
		err = repo.Jobs.Put(context.Background(), job.Job)
	case job.OldGroup != job.Group:
		err = repo.Jobs.Move(context.Background(), job.Job, job.OldGroup, job.Version)
	case job.Version > 0:
		err = repo.Jobs.Update(context.Background(), job.Job, job.Version)
	default:
		err = repo.Jobs.Put(context.Background(), job.Job)
	}
	if err != nil {
		outJSONWithCode(ctx.W, updateJobErrorStatus(err), err.Error())
		return
	}

	outJSONWithCode(ctx.W, successCode, nil)
}

func updateJobErrorStatus(err error) int {
	switch {
	case errors.Is(err, cronsun.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, cronsun.ErrValueMayChanged), cronsun.IsUniqueViolation(err):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

func (j *Job) GetGroups(ctx *Context) {
	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	groupList, err := repo.Jobs.ListGroups(context.Background())
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}
	if groupList == nil {
		groupList = []string{}
	}
	sort.Strings(groupList)
	outJSON(ctx.W, groupList)
}

func (j *Job) GetList(ctx *Context) {
	group := getStringVal("group", ctx.R)
	node := getStringVal("node", ctx.R)

	type jobStatus struct {
		*cronsun.Job
		LatestStatus *cronsun.JobLatestLog `json:"latestStatus"`
		NextRunTime  string                `json:"nextRunTime"`
	}

	repo := cronsun.DefaultRepository()
	if repo == nil || repo.Jobs == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	jobs, err := repo.Jobs.List(context.Background(), group)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	var nodeGroupMap map[string]*cronsun.Group
	if node != "" {
		nodeGrouplist, err := cronsun.GetNodeGroups()
		if err != nil {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
			return
		}
		nodeGroupMap = map[string]*cronsun.Group{}
		for i := range nodeGrouplist {
			nodeGroupMap[nodeGrouplist[i].ID] = nodeGrouplist[i]
		}
	}

	jobList := make([]*jobStatus, 0, len(jobs))
	jobRefs := make([]cronsun.JobRef, 0, len(jobs))
	for _, job := range jobs {
		if node != "" && !job.IsRunOn(node, nodeGroupMap) {
			continue
		}
		jobList = append(jobList, &jobStatus{Job: job})
		jobRefs = append(jobRefs, cronsun.JobRef{Group: job.Group, ID: job.ID})
	}

	m, err := cronsun.GetJobLatestLogListByJobs(jobRefs)
	if err != nil {
		log.Errorf("GetJobLatestLogListByJobs error: %s", err.Error())
	} else {
		for i := range jobList {
			jobList[i].LatestStatus = m[cronsun.JobRef{Group: jobList[i].Group, ID: jobList[i].ID}.Key()]
		}
	}
	for i := range jobList {
		nt := jobList[i].GetNextRunTime()
		if nt.IsZero() {
			jobList[i].NextRunTime = "NO!!"
		} else {
			jobList[i].NextRunTime = nt.Format("2006-01-02 15:04:05")
		}
	}

	outJSON(ctx.W, jobList)
}

func (j *Job) GetJobNodes(ctx *Context) {
	vars := mux.Vars(ctx.R)
	job, err := cronsun.GetJob(vars["group"], vars["id"])
	var statusCode int
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			statusCode = http.StatusNotFound
		} else {
			statusCode = http.StatusInternalServerError
		}
		outJSONWithCode(ctx.W, statusCode, err.Error())
		return
	}

	var nodes []string
	var exNodes []string
	groups, err := cronsun.GetGroups("")
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	for i := range job.Rules {
		inNodes := append([]string{}, job.Rules[i].NodeIDs...)
		for _, gid := range job.Rules[i].GroupIDs {
			if g, ok := groups[gid]; ok {
				inNodes = append(inNodes, g.NodeIDs...)
			}
		}
		exNodes = job.Rules[i].ExcludeNodeIDs
		inNodes = SubtractStringArray(inNodes, exNodes)
		nodes = append(nodes, inNodes...)
	}

	outJSON(ctx.W, UniqueStringArray(nodes))
}

func (j *Job) JobExecute(ctx *Context) {
	vars := mux.Vars(ctx.R)
	group := strings.TrimSpace(vars["group"])
	id := strings.TrimSpace(vars["id"])
	if group == "" || id == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Invalid job id or group.")
		return
	}

	node := getStringVal("node", ctx.R)
	err := cronsun.PutOnce(group, id, node)
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	outJSONWithCode(ctx.W, http.StatusNoContent, nil)
}

func (j *Job) GetExecutingJob(ctx *Context) {
	opt := &ProcFetchOptions{
		Groups:  getStringArrayFromQuery("groups", ctx.R),
		NodeIDs: getStringArrayFromQuery("nodes", ctx.R),
		JobIDs:  getStringArrayFromQuery("jobs", ctx.R),
	}

	coord := cronsun.DefaultCoordinator()
	if coord == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	queryCtx, cancel := context.WithTimeout(ctx.R.Context(), 5*time.Second)
	defer cancel()
	procs, err := coord.ListProcs(queryCtx, "")
	if err != nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		return
	}

	// 一次性加载任务名称，避免按执行中进程逐条 Get 造成 N+1 查询。
	jobNames := make(map[string]string)
	if repo := cronsun.DefaultRepository(); repo != nil && repo.Jobs != nil {
		if jobs, listErr := repo.Jobs.List(queryCtx, ""); listErr == nil {
			for _, job := range jobs {
				if job == nil {
					continue
				}
				jobNames[cronsun.JobRef{Group: job.Group, ID: job.ID}.Key()] = job.Name
			}
		}
	}

	list := make([]*processInfo, 0, len(procs))
	for _, proc := range procs {
		if !opt.Match(proc) {
			continue
		}

		procInfo := &processInfo{
			Process: proc,
		}
		key := cronsun.JobRef{Group: proc.Group, ID: proc.JobID}.Key()
		if name, ok := jobNames[key]; ok {
			procInfo.JobName = name
		} else {
			procInfo.JobName = proc.JobID
		}
		list = append(list, procInfo)
	}

	sort.Sort(ByProcTime(list))
	outJSON(ctx.W, list)
}

func (j *Job) KillExecutingJob(ctx *Context) {
	proc := &cronsun.Process{
		ID:     getStringVal("pid", ctx.R),
		JobID:  getStringVal("job", ctx.R),
		Group:  getStringVal("group", ctx.R),
		NodeID: getStringVal("node", ctx.R),
	}

	if proc.ID == "" || proc.JobID == "" || proc.Group == "" || proc.NodeID == "" {
		outJSONWithCode(ctx.W, http.StatusBadRequest, "Invalid process info.")
		return
	}

	coord := cronsun.DefaultCoordinator()
	if coord == nil {
		outJSONWithCode(ctx.W, http.StatusInternalServerError, cronsun.ErrNotInitialized.Error())
		return
	}

	got, err := coord.GetProc(context.Background(), proc)
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "Porcess not found")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}
	if got.Killed {
		outJSONWithCode(ctx.W, http.StatusOK, "Killing process")
		return
	}

	got.Killed = true
	if err = coord.MarkProcKilled(context.Background(), got); err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			outJSONWithCode(ctx.W, http.StatusNotFound, "Porcess not found")
		} else {
			outJSONWithCode(ctx.W, http.StatusInternalServerError, err.Error())
		}
		return
	}

	outJSONWithCode(ctx.W, http.StatusOK, "Killing process")
}

type ProcFetchOptions struct {
	Groups  []string
	NodeIDs []string
	JobIDs  []string
}

func (opt *ProcFetchOptions) Match(proc *cronsun.Process) bool {
	if len(opt.Groups) > 0 && !InStringArray(proc.Group, opt.Groups) {
		return false
	}

	if len(opt.JobIDs) > 0 && !InStringArray(proc.JobID, opt.JobIDs) {
		return false
	}

	if len(opt.NodeIDs) > 0 && !InStringArray(proc.NodeID, opt.NodeIDs) {
		return false
	}

	return true
}

type processInfo struct {
	*cronsun.Process
	JobName string `json:"jobName"`
}

type ByProcTime []*processInfo

func (a ByProcTime) Len() int           { return len(a) }
func (a ByProcTime) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByProcTime) Less(i, j int) bool { return a[i].Time.After(a[j].Time) }
