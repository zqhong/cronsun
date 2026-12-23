package node

import (
	"github.com/shunfei/cronsun"
)

type Groups map[string]*cronsun.Group

type jobLink struct {
	gname string
	jobID string
	// rule id
	rules map[string]bool
}

// map[group id]map[任务组合 key group/jobID]*jobLink
// 用于 group 发生变化的时候修改相应的 job
type link map[string]map[string]*jobLink

func newLink(size int) link {
	return make(link, size)
}

// jobKey 返回节点内存中标识任务的组合 key，包含 job 自身分组，避免跨组同名 job.ID 冲突。
func jobKey(group, id string) string {
	return group + "/" + id
}

func jobRuntimeKey(job *cronsun.Job) string {
	if job == nil {
		return ""
	}
	return jobKey(job.Group, job.ID)
}

func (l link) add(gid, jid, rid, gname string) {
	js, ok := l[gid]
	if !ok {
		js = make(map[string]*jobLink, 4)
		l[gid] = js
	}

	key := jobKey(gname, jid)
	j, ok := js[key]
	if !ok {
		j = &jobLink{
			gname: gname,
			jobID: jid,
			rules: make(map[string]bool),
		}
		js[key] = j
	} else if gname != "" {
		j.gname = gname
		j.jobID = jid
	}

	j.rules[rid] = true
}

func (l link) addJob(job *cronsun.Job) {
	if job == nil {
		return
	}
	for _, r := range job.Rules {
		if r == nil {
			continue
		}
		for _, gid := range r.GroupIDs {
			l.add(gid, job.ID, r.ID, job.Group)
		}
	}
}

func (l link) delJob(job *cronsun.Job) {
	if job == nil {
		return
	}
	key := jobRuntimeKey(job)
	for _, r := range job.Rules {
		if r == nil {
			continue
		}
		for _, gid := range r.GroupIDs {
			l.delGroupJob(gid, key)
		}
	}
}

func (l link) hasJob(key string) bool {
	for _, js := range l {
		if _, ok := js[key]; ok {
			return true
		}
	}
	return false
}

func (l link) delGroupJob(gid, key string) {
	js, ok := l[gid]
	if !ok {
		return
	}

	delete(js, key)
	if len(js) == 0 {
		delete(l, gid)
	}
}

func (l link) delJobID(key string) {
	for gid, js := range l {
		delete(js, key)
		if len(js) == 0 {
			delete(l, gid)
		}
	}
}

func (l link) delGroup(gid string) {
	delete(l, gid)
}
