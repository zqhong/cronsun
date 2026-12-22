package cronsun

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	client "go.etcd.io/etcd/client/v3"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
)

// etcdJobStore 是 JobStore 的 etcd 实现。
type etcdJobStore struct {
	client *Client
}

func newEtcdJobStore(c *Client) *etcdJobStore {
	return &etcdJobStore{client: c}
}

func marshalJobValue(job *Job) (string, error) {
	cp := *job
	cp.Version = 0
	b, err := json.Marshal(&cp)
	return string(b), err
}

func (s *etcdJobStore) Get(ctx context.Context, group, id string) (*Job, error) {
	resp, err := s.client.GetCtx(ctx, JobKey(group, id))
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}
	kv := resp.Kvs[0]
	return parseJobValue(kv.Key, kv.Value, kv.ModRevision)
}

func (s *etcdJobStore) List(ctx context.Context, group string) ([]*Job, error) {
	prefix := conf.Config.Cmd
	if group != "" {
		prefix = JobKey(group, "")
	}

	resp, err := s.client.GetCtx(ctx, prefix, client.WithPrefix(),
		client.WithSort(client.SortByKey, client.SortAscend))
	if err != nil {
		return nil, err
	}

	jobs := make([]*Job, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		job, err := parseJobValue(kv.Key, kv.Value, kv.ModRevision)
		if err != nil {
			log.Warnf("job[%s] parse err: %s", string(kv.Key), err.Error())
			continue
		}
		if group != "" && job.Group != group {
			continue
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

func (s *etcdJobStore) Put(ctx context.Context, job *Job) error {
	val, err := marshalJobValue(job)
	if err != nil {
		return err
	}
	resp, err := s.client.PutCtx(ctx, job.Key(), val)
	if err != nil {
		return err
	}
	job.Version = resp.Header.Revision
	return nil
}

func (s *etcdJobStore) Update(ctx context.Context, job *Job, version int64) error {
	if version == 0 {
		return s.Put(ctx, job)
	}
	val, err := marshalJobValue(job)
	if err != nil {
		return err
	}
	resp, err := s.client.PutWithModRevCtx(ctx, job.Key(), val, version)
	if err != nil {
		return err
	}
	job.Version = putResponseRevision(resp, version+1)
	return nil
}

func putResponseRevision(resp *client.PutResponse, fallback int64) int64 {
	if resp != nil && resp.Header != nil && resp.Header.Revision > 0 {
		return resp.Header.Revision
	}
	return fallback
}

func (s *etcdJobStore) Delete(ctx context.Context, group, id string) error {
	_, err := s.client.DeleteCtx(ctx, JobKey(group, id))
	return err
}

func (s *etcdJobStore) Count(ctx context.Context) (int64, error) {
	resp, err := s.client.GetCtx(ctx, conf.Config.Cmd,
		client.WithPrefix(), client.WithCountOnly())
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

func (s *etcdJobStore) ListGroups(ctx context.Context) ([]string, error) {
	resp, err := s.client.GetCtx(ctx, conf.Config.Cmd,
		client.WithPrefix(), client.WithKeysOnly())
	if err != nil {
		return nil, err
	}

	prefixLen := len(conf.Config.Cmd)
	seen := make(map[string]bool, 8)
	groups := make([]string, 0, 8)
	for _, kv := range resp.Kvs {
		key := string(kv.Key)
		if len(key) <= prefixLen {
			continue
		}
		rel := key[prefixLen:]
		group, _, ok := strings.Cut(rel, "/")
		if !ok || group == "" || seen[group] {
			continue
		}
		seen[group] = true
		groups = append(groups, group)
	}
	sort.Strings(groups)
	return groups, nil
}

// etcdGroupStore 是 GroupStore 的 etcd 实现。
type etcdGroupStore struct {
	client *Client
}

func newEtcdGroupStore(c *Client) *etcdGroupStore {
	return &etcdGroupStore{client: c}
}

func marshalGroupValue(group *Group) (string, error) {
	cp := *group
	cp.Version = 0
	b, err := json.Marshal(&cp)
	return string(b), err
}

func (s *etcdGroupStore) Get(ctx context.Context, id string) (*Group, error) {
	resp, err := s.client.GetCtx(ctx, GroupKey(id))
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}
	kv := resp.Kvs[0]
	return parseGroupValue(kv.Key, kv.Value, kv.ModRevision)
}

func (s *etcdGroupStore) List(ctx context.Context) ([]*Group, error) {
	resp, err := s.client.GetCtx(ctx, conf.Config.Group, client.WithPrefix(),
		client.WithSort(client.SortByKey, client.SortAscend))
	if err != nil {
		return nil, err
	}

	groups := make([]*Group, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		group, err := parseGroupValue(kv.Key, kv.Value, kv.ModRevision)
		if err != nil {
			log.Warnf("group[%s] parse err: %s", string(kv.Key), err.Error())
			continue
		}
		groups = append(groups, group)
	}
	return groups, nil
}

func (s *etcdGroupStore) Put(ctx context.Context, group *Group) error {
	val, err := marshalGroupValue(group)
	if err != nil {
		return err
	}
	resp, err := s.client.PutCtx(ctx, group.Key(), val)
	if err != nil {
		return err
	}
	group.Version = resp.Header.Revision
	return nil
}

func (s *etcdGroupStore) Update(ctx context.Context, group *Group, version int64) error {
	if version == 0 {
		return s.Put(ctx, group)
	}
	val, err := marshalGroupValue(group)
	if err != nil {
		return err
	}
	resp, err := s.client.PutWithModRevCtx(ctx, group.Key(), val, version)
	if err != nil {
		return err
	}
	group.Version = putResponseRevision(resp, version+1)
	return nil
}

func (s *etcdGroupStore) Delete(ctx context.Context, id string) error {
	_, err := s.client.DeleteCtx(ctx, GroupKey(id))
	return err
}

func (s *etcdGroupStore) Count(ctx context.Context) (int64, error) {
	resp, err := s.client.GetCtx(ctx, conf.Config.Group,
		client.WithPrefix(), client.WithCountOnly())
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

// etcdSessionStore 是 SessionStore 的 etcd 实现，用租约实现会话过期。
type etcdSessionStore struct {
	client *Client

	mu     sync.Mutex
	leases map[string]client.LeaseID
}

func newEtcdSessionStore(c *Client) *etcdSessionStore {
	return &etcdSessionStore{
		client: c,
		leases: make(map[string]client.LeaseID),
	}
}

func (s *etcdSessionStore) Get(ctx context.Context, key string) ([]byte, error) {
	resp, err := s.client.GetCtx(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}
	data := make([]byte, len(resp.Kvs[0].Value))
	copy(data, resp.Kvs[0].Value)
	return data, nil
}

func (s *etcdSessionStore) Put(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	secs := int64(math.Ceil(ttl.Seconds()))
	if secs <= 0 {
		secs = 1
	}

	s.mu.Lock()
	lid, hasLease := s.leases[key]
	s.mu.Unlock()

	if hasLease {
		if _, err := s.client.PutCtx(ctx, key, string(data), client.WithLease(lid)); err == nil {
			if _, err := s.client.KeepAliveOnceCtx(ctx, lid); err == nil {
				return nil
			}
		}
	}

	resp, err := s.client.GrantCtx(ctx, secs)
	if err != nil {
		return err
	}
	if _, err := s.client.PutCtx(ctx, key, string(data), client.WithLease(resp.ID)); err != nil {
		_, _ = s.client.RevokeCtx(ctx, resp.ID)
		return err
	}
	_, _ = s.client.KeepAliveOnceCtx(ctx, resp.ID)

	s.mu.Lock()
	s.leases[key] = resp.ID
	s.mu.Unlock()
	return nil
}

func (s *etcdSessionStore) Delete(ctx context.Context, key string) error {
	_, err := s.client.DeleteCtx(ctx, key)
	s.mu.Lock()
	lid, ok := s.leases[key]
	delete(s.leases, key)
	s.mu.Unlock()
	if ok {
		_, _ = s.client.RevokeCtx(ctx, lid)
	}
	return err
}

// etcdCoordinator 是 Coordinator 的 etcd 实现。
type etcdCoordinator struct {
	client *Client
}

func newEtcdCoordinator(c *Client) *etcdCoordinator {
	return &etcdCoordinator{client: c}
}

type etcdLease struct {
	client *Client
	id     client.LeaseID
}

func (l *etcdLease) KeepAlive(ctx context.Context) error {
	_, err := l.client.KeepAliveOnceCtx(ctx, l.id)
	return err
}

func (l *etcdLease) Revoke(ctx context.Context) error {
	_, err := l.client.RevokeCtx(ctx, l.id)
	return err
}

type etcdLock struct {
	lease *etcdLease
}

func (l *etcdLock) KeepAlive(ctx context.Context) error {
	return l.lease.KeepAlive(ctx)
}

func (l *etcdLock) Unlock(ctx context.Context) error {
	return l.lease.Revoke(ctx)
}

func (c *etcdCoordinator) GrantLease(ctx context.Context, ttl time.Duration) (Lease, error) {
	secs := int64(math.Ceil(ttl.Seconds()))
	if secs <= 0 {
		return nil, errors.New("lease ttl must be positive")
	}
	resp, err := c.client.GrantCtx(ctx, secs)
	if err != nil {
		return nil, err
	}
	return &etcdLease{client: c.client, id: resp.ID}, nil
}

func (c *etcdCoordinator) Acquire(ctx context.Context, key string, ttl time.Duration) (Lock, bool, error) {
	lease, err := c.GrantLease(ctx, ttl)
	if err != nil {
		return nil, false, err
	}
	el, ok := lease.(*etcdLease)
	if !ok {
		return nil, false, errors.New("lease is not managed by etcd coordinator")
	}
	locked, err := c.client.GetLockCtx(ctx, key, el.id)
	if err != nil {
		_ = lease.Revoke(ctx)
		return nil, false, err
	}
	if !locked {
		_ = lease.Revoke(ctx)
		return nil, false, nil
	}
	return &etcdLock{lease: el}, true, nil
}

func leaseIDOf(lease Lease) (client.LeaseID, bool) {
	if lease == nil {
		return 0, false
	}
	el, ok := lease.(*etcdLease)
	if !ok {
		return 0, false
	}
	return el.id, true
}

func emitEvent[T any](ctx context.Context, ch chan<- T, ev T) bool {
	select {
	case ch <- ev:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *etcdCoordinator) WatchJobs(ctx context.Context) (<-chan JobEvent, error) {
	out := make(chan JobEvent, 16)
	rch := c.client.WatchCtx(ctx, conf.Config.Cmd, client.WithPrefix())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch jobs err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				switch {
				case ev.IsCreate(), ev.IsModify():
					job, err := parseJobValue(ev.Kv.Key, ev.Kv.Value, ev.Kv.ModRevision)
					if err != nil {
						log.Warnf("err: %s, kv: %s", err.Error(), ev.Kv.String())
						continue
					}
					typ := EventModify
					if ev.IsCreate() {
						typ = EventCreate
					}
					if !emitEvent(ctx, out, JobEvent{Type: typ, Job: job}) {
						return
					}
				case ev.Type == client.EventTypeDelete:
					if !emitEvent(ctx, out, JobEvent{Type: EventDelete, ID: GetIDFromKey(string(ev.Kv.Key))}) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchGroups(ctx context.Context) (<-chan GroupEvent, error) {
	out := make(chan GroupEvent, 16)
	rch := c.client.WatchCtx(ctx, conf.Config.Group, client.WithPrefix(), client.WithPrevKV())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch groups err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				switch {
				case ev.IsCreate(), ev.IsModify():
					group, err := parseGroupValue(ev.Kv.Key, ev.Kv.Value, ev.Kv.ModRevision)
					if err != nil {
						log.Warnf("err: %s, kv: %s", err.Error(), ev.Kv.String())
						continue
					}
					typ := EventModify
					if ev.IsCreate() {
						typ = EventCreate
					}
					if !emitEvent(ctx, out, GroupEvent{Type: typ, Group: group}) {
						return
					}
				case ev.Type == client.EventTypeDelete:
					if !emitEvent(ctx, out, GroupEvent{Type: EventDelete, ID: GetIDFromKey(string(ev.Kv.Key))}) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchOnce(ctx context.Context) (<-chan OnceEvent, error) {
	out := make(chan OnceEvent, 16)
	rch := c.client.WatchCtx(ctx, conf.Config.Once, client.WithPrefix())
	go func() {
		defer close(out)
		prefix := conf.Config.Once
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch once err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				if !ev.IsCreate() && !ev.IsModify() {
					continue
				}
				rel := strings.TrimPrefix(string(ev.Kv.Key), prefix)
				group, jobID, ok := strings.Cut(rel, "/")
				if !ok || group == "" || jobID == "" {
					log.Warnf("invalid once key: %s", string(ev.Kv.Key))
					continue
				}
				evt := OnceEvent{
					Group:  group,
					JobID:  jobID,
					NodeID: string(ev.Kv.Value),
				}
				if !emitEvent(ctx, out, evt) {
					return
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchCsctl(ctx context.Context) (<-chan CsctlEvent, error) {
	out := make(chan CsctlEvent, 8)
	rch := c.client.WatchCtx(ctx, conf.Config.Csctl, client.WithPrefix())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch csctl err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				if !ev.IsCreate() && !ev.IsModify() {
					continue
				}
				cmd := &CsctlCmd{}
				if err := json.Unmarshal(ev.Kv.Value, cmd); err != nil {
					log.Warnf("invalid csctl command[%s] value[%s], err: %s",
						string(ev.Kv.Key), string(ev.Kv.Value), err.Error())
					continue
				}
				if !emitEvent(ctx, out, CsctlEvent{Cmd: cmd}) {
					return
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchProcs(ctx context.Context, nodeID string) (<-chan ProcEvent, error) {
	out := make(chan ProcEvent, 16)
	prefix := conf.Config.Proc
	if nodeID != "" {
		prefix += nodeID + "/"
	}
	rch := c.client.WatchCtx(ctx, prefix, client.WithPrefix())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch procs err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				switch {
				case ev.IsCreate(), ev.IsModify():
					proc, err := GetProcFromKey(string(ev.Kv.Key))
					if err != nil {
						log.Warnf("err: %s, kv: %s", err.Error(), ev.Kv.String())
						continue
					}
					pv := &ProcessVal{}
					if err := json.Unmarshal(ev.Kv.Value, pv); err != nil {
						log.Warnf("proc[%s] unmarshal err: %s", string(ev.Kv.Key), err.Error())
						continue
					}
					proc.ProcessVal = *pv
					typ := EventModify
					if ev.IsCreate() {
						typ = EventCreate
					}
					if !emitEvent(ctx, out, ProcEvent{Type: typ, Process: proc}) {
						return
					}
				case ev.Type == client.EventTypeDelete:
					proc, err := GetProcFromKey(string(ev.Kv.Key))
					if err != nil {
						continue
					}
					if !emitEvent(ctx, out, ProcEvent{Type: EventDelete, Process: proc}) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchNode(ctx context.Context) (<-chan NodeEvent, error) {
	out := make(chan NodeEvent, 16)
	rch := c.client.WatchCtx(ctx, conf.Config.Node, client.WithPrefix())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch node err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				id := GetIDFromKey(string(ev.Kv.Key))
				switch {
				case ev.IsCreate(), ev.IsModify():
					typ := EventModify
					if ev.IsCreate() {
						typ = EventCreate
					}
					if !emitEvent(ctx, out, NodeEvent{Type: typ, ID: id, PID: string(ev.Kv.Value)}) {
						return
					}
				case ev.Type == client.EventTypeDelete:
					if !emitEvent(ctx, out, NodeEvent{Type: EventDelete, ID: id}) {
						return
					}
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) WatchNotices(ctx context.Context) (<-chan *Message, error) {
	out := make(chan *Message, 16)
	rch := c.client.WatchCtx(ctx, conf.Config.Noticer, client.WithPrefix())
	go func() {
		defer close(out)
		for wresp := range rch {
			if err := wresp.Err(); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warnf("watch notices err: %s", err.Error())
			}
			for _, ev := range wresp.Events {
				if !ev.IsCreate() && !ev.IsModify() {
					continue
				}
				msg := new(Message)
				if err := json.Unmarshal(ev.Kv.Value, msg); err != nil {
					log.Warnf("msg[%s] umarshal err: %s", string(ev.Kv.Value), err.Error())
					continue
				}
				if !emitEvent(ctx, out, msg) {
					return
				}
			}
		}
	}()
	return out, nil
}

func (c *etcdCoordinator) PutOnce(ctx context.Context, group, jobID, nodeID string) error {
	_, err := c.client.PutCtx(ctx, conf.Config.Once+group+"/"+jobID, nodeID)
	return err
}

func (c *etcdCoordinator) PutCsctl(ctx context.Context, cmd *CsctlCmd) error {
	if cmd == nil || NodeCmdMax <= cmd.Cmd || cmd.Cmd <= NodeCmdUnknown {
		return ErrInvalidNodeCmd
	}
	params, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.client.PutCtx(ctx, conf.Config.Csctl+NodeCmds[cmd.Cmd], string(params))
	return err
}

func (c *etcdCoordinator) Notify(ctx context.Context, nodeID string, msg *Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = c.client.PutCtx(ctx, conf.Config.Noticer+nodeID, string(data))
	return err
}

func (c *etcdCoordinator) PutNodePresence(ctx context.Context, nodeID, pid string, lease Lease) error {
	var opts []client.OpOption
	if lease != nil {
		lid, ok := leaseIDOf(lease)
		if !ok {
			return errors.New("lease is not managed by etcd coordinator")
		}
		opts = append(opts, client.WithLease(lid))
	}
	_, err := c.client.PutCtx(ctx, conf.Config.Node+nodeID, pid, opts...)
	return err
}

func (c *etcdCoordinator) GetNodePresence(ctx context.Context, nodeID string) (pid string, exists bool, err error) {
	resp, err := c.client.GetCtx(ctx, conf.Config.Node+nodeID)
	if err != nil {
		return "", false, err
	}
	if len(resp.Kvs) == 0 {
		return "", false, nil
	}
	return string(resp.Kvs[0].Value), true, nil
}

func (c *etcdCoordinator) DeleteNodePresence(ctx context.Context, nodeID string) error {
	_, err := c.client.DeleteCtx(ctx, conf.Config.Node+nodeID)
	return err
}

func (c *etcdCoordinator) ListConnectedNodes(ctx context.Context) ([]string, error) {
	resp, err := c.client.GetCtx(ctx, conf.Config.Node,
		client.WithPrefix(), client.WithKeysOnly())
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		if id := GetIDFromKey(string(kv.Key)); id != "" {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (c *etcdCoordinator) GetProc(ctx context.Context, proc *Process) (*Process, error) {
	if proc == nil {
		return nil, errors.New("nil process")
	}
	resp, err := c.client.GetCtx(ctx, proc.Key())
	if err != nil {
		return nil, err
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}
	got, err := GetProcFromKey(string(resp.Kvs[0].Key))
	if err != nil {
		return nil, err
	}
	pv := new(ProcessVal)
	if err := json.Unmarshal(resp.Kvs[0].Value, pv); err != nil {
		return nil, err
	}
	got.ProcessVal = *pv
	return got, nil
}

func (c *etcdCoordinator) ListProcs(ctx context.Context, nodeID string) ([]*Process, error) {
	prefix := conf.Config.Proc
	if nodeID != "" {
		prefix += nodeID + "/"
	}
	resp, err := c.client.GetCtx(ctx, prefix, client.WithPrefix())
	if err != nil {
		return nil, err
	}
	procs := make([]*Process, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		proc, err := GetProcFromKey(string(kv.Key))
		if err != nil {
			log.Warnf("err: %s, kv: %s", err.Error(), kv.String())
			continue
		}
		pv := new(ProcessVal)
		if err := json.Unmarshal(kv.Value, pv); err != nil {
			log.Warnf("proc[%s] unmarshal err: %s", string(kv.Key), err.Error())
			continue
		}
		proc.ProcessVal = *pv
		procs = append(procs, proc)
	}
	return procs, nil
}

func (c *etcdCoordinator) PutProc(ctx context.Context, proc *Process, lease Lease) error {
	if proc == nil {
		return errors.New("nil process")
	}
	val, err := proc.Val()
	if err != nil {
		return err
	}
	var opts []client.OpOption
	if lease != nil {
		lid, ok := leaseIDOf(lease)
		if !ok {
			return errors.New("lease is not managed by etcd coordinator")
		}
		opts = append(opts, client.WithLease(lid))
	}
	_, err = c.client.PutCtx(ctx, proc.Key(), val, opts...)
	return err
}

func (c *etcdCoordinator) DeleteProc(ctx context.Context, proc *Process) error {
	if proc == nil {
		return nil
	}
	_, err := c.client.DeleteCtx(ctx, proc.Key())
	return err
}

func (c *etcdCoordinator) CountRunning(ctx context.Context, nodeID, group, jobID string) (int64, error) {
	prefix := conf.Config.Proc + nodeID + "/" + group + "/" + jobID + "/"
	resp, err := c.client.GetCtx(ctx, prefix,
		client.WithPrefix(), client.WithCountOnly())
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}
