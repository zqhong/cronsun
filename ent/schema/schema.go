package schema

import (
	"time"

	"entgo.io/ent"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

// Job 存储定时任务定义。Rules 与 To 以 JSON 文本保存，便于跨方言迁移。
type Job struct {
	ent.Schema
}

func (Job) Fields() []ent.Field {
	return []ent.Field{
		field.String("job_group").MaxLen(128).NotEmpty(),
		field.String("job_id").MaxLen(128).NotEmpty(),
		field.String("name").Default(""),
		field.Text("command").Optional(),
		field.String("run_user").Default(""),
		field.Text("rules").Optional(),
		field.Bool("pause").Default(false),
		field.Int64("timeout").Default(0),
		field.Int64("parallels").Default(0),
		field.Int("retry").Default(0),
		field.Int("retry_interval").Default(0),
		field.Int("kind").Default(0),
		field.Int64("avg_time").Default(0),
		field.Bool("fail_notify").Default(false),
		field.Text("to").Optional(),
		field.Int("log_expiration").Default(0),
		field.Int64("version").Default(1),
		field.Time("created_at").Default(time.Now).Immutable(),
		field.Time("updated_at").Default(time.Now).UpdateDefault(time.Now),
	}
}

func (Job) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("job_group", "job_id").Unique(),
		index.Fields("job_group"),
	}
}

// NodeGroup 存储节点分组。NodeIDs 以 JSON 文本保存。
type NodeGroup struct {
	ent.Schema
}

func (NodeGroup) Fields() []ent.Field {
	return []ent.Field{
		field.String("group_id").MaxLen(128).NotEmpty(),
		field.String("name").Default(""),
		field.Text("node_ids").Optional(),
		field.Int64("version").Default(1),
		field.Time("created_at").Default(time.Now).Immutable(),
		field.Time("updated_at").Default(time.Now).UpdateDefault(time.Now),
	}
}

func (NodeGroup) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("group_id").Unique(),
	}
}

// Node 存储节点元信息。
type Node struct {
	ent.Schema
}

func (Node) Fields() []ent.Field {
	return []ent.Field{
		field.String("node_id").MaxLen(128).NotEmpty(),
		field.String("pid").Default(""),
		field.String("ip").MaxLen(64).Default(""),
		field.String("hostname").MaxLen(255).Default(""),
		field.String("node_version").Default(""),
		field.Time("up_time").Optional().Nillable(),
		field.Time("down_time").Optional().Nillable(),
		field.Bool("alived").Default(false),
		field.Time("created_at").Default(time.Now).Immutable(),
		field.Time("updated_at").Default(time.Now).UpdateDefault(time.Now),
	}
}

func (Node) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("node_id").Unique(),
	}
}

// JobLog 存储任务执行历史日志。
type JobLog struct {
	ent.Schema
}

func (JobLog) Fields() []ent.Field {
	return []ent.Field{
		field.String("log_id").MaxLen(128).NotEmpty(),
		field.String("job_id").MaxLen(128).Default(""),
		field.String("job_group").MaxLen(128).Default(""),
		field.String("run_user").Default(""),
		field.String("name").Default(""),
		field.String("node_id").MaxLen(128).Default(""),
		field.String("hostname").MaxLen(255).Default(""),
		field.String("ip").MaxLen(64).Default(""),
		field.Text("command").Optional(),
		field.Text("output").Optional(),
		field.Bool("success").Default(false),
		field.Time("begin_time"),
		field.Time("end_time"),
		field.Time("cleanup").Optional().Nillable(),
	}
}

func (JobLog) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("log_id").Unique(),
		index.Fields("begin_time"),
		index.Fields("end_time"),
		index.Fields("hostname"),
		index.Fields("ip"),
		index.Fields("job_id"),
		index.Fields("cleanup"),
	}
}

// JobLatestLog 存储每个节点上每个任务的最新执行日志。
type JobLatestLog struct {
	ent.Schema
}

func (JobLatestLog) Fields() []ent.Field {
	return []ent.Field{
		field.String("log_id").MaxLen(128).NotEmpty(),
		field.String("ref_log_id").MaxLen(128).Default(""),
		field.String("job_id").MaxLen(128).Default(""),
		field.String("job_group").MaxLen(128).Default(""),
		field.String("run_user").Default(""),
		field.String("name").Default(""),
		field.String("node_id").MaxLen(128).Default(""),
		field.String("hostname").MaxLen(255).Default(""),
		field.String("ip").MaxLen(64).Default(""),
		field.Text("command").Optional(),
		field.Text("output").Optional(),
		field.Bool("success").Default(false),
		field.Time("begin_time"),
		field.Time("end_time"),
		field.Time("cleanup").Optional().Nillable(),
	}
}

func (JobLatestLog) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("log_id").Unique(),
		index.Fields("node_id", "hostname", "ip", "job_id", "job_group"),
		index.Fields("begin_time"),
		index.Fields("job_id"),
	}
}

// Account 存储管理后台账号。
type Account struct {
	ent.Schema
}

func (Account) Fields() []ent.Field {
	return []ent.Field{
		field.String("account_id").MaxLen(128).NotEmpty(),
		field.Int("role").Default(0),
		field.String("email").MaxLen(255).NotEmpty(),
		field.String("password").Default(""),
		field.String("salt").Default(""),
		field.Int("status").Default(0),
		field.String("session").Default(""),
		field.Bool("unchangeable").Default(false),
		field.Time("create_time").Default(time.Now),
	}
}

func (Account) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("account_id").Unique(),
		index.Fields("email").Unique(),
	}
}

// Stat 存储任务执行统计。
type Stat struct {
	ent.Schema
}

func (Stat) Fields() []ent.Field {
	return []ent.Field{
		field.String("name").MaxLen(64).NotEmpty(),
		field.String("date").MaxLen(32).Default(""),
		field.Int64("total").Default(0),
		field.Int64("successed").Default(0),
		field.Int64("failed").Default(0),
	}
}

func (Stat) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("name", "date").Unique(),
	}
}

// Session 存储 Web 会话数据与过期时间。
type Session struct {
	ent.Schema
}

func (Session) Fields() []ent.Field {
	return []ent.Field{
		field.String("session_key").MaxLen(255).NotEmpty(),
		field.Bytes("data").Optional(),
		field.Time("expire_at"),
	}
}

func (Session) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("session_key").Unique(),
		index.Fields("expire_at"),
	}
}

// JobLock 存储分布式锁及其过期时间。
type JobLock struct {
	ent.Schema
}

func (JobLock) Fields() []ent.Field {
	return []ent.Field{
		field.String("lock_key").MaxLen(255).NotEmpty(),
		field.String("owner").MaxLen(128).NotEmpty(),
		field.Time("expire_at"),
	}
}

func (JobLock) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("lock_key").Unique(),
		index.Fields("expire_at"),
	}
}

// NodePresence 存储节点在线状态（带过期时间）。
type NodePresence struct {
	ent.Schema
}

func (NodePresence) Fields() []ent.Field {
	return []ent.Field{
		field.String("node_id").MaxLen(128).NotEmpty(),
		field.String("pid").Default(""),
		field.Time("expire_at").Optional().Nillable(),
	}
}

func (NodePresence) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("node_id").Unique(),
		index.Fields("expire_at"),
	}
}

// Proc 存储执行中的任务信息。
type Proc struct {
	ent.Schema
}

func (Proc) Fields() []ent.Field {
	return []ent.Field{
		field.String("node_id").MaxLen(128).NotEmpty(),
		field.String("job_group").MaxLen(128).NotEmpty(),
		field.String("job_id").MaxLen(128).NotEmpty(),
		field.String("proc_id").MaxLen(64).NotEmpty(),
		field.Time("start_time"),
		field.Bool("killed").Default(false),
		field.Time("expire_at").Optional().Nillable(),
	}
}

func (Proc) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("node_id", "job_group", "job_id", "proc_id").Unique(),
		index.Fields("node_id"),
		index.Fields("expire_at"),
	}
}

// Change 记录所有需要被 Watch 消费的变更事件，自增 ID 充当全局 revision。
type Change struct {
	ent.Schema
}

func (Change) Fields() []ent.Field {
	return []ent.Field{
		field.String("topic").MaxLen(64).NotEmpty(),
		field.String("entity_key").Default(""),
		field.Int("event_type").Default(0),
		field.Text("payload").Optional(),
		field.Time("created_at").Default(time.Now).Immutable(),
	}
}

func (Change) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("topic"),
		index.Fields("created_at"),
	}
}

// NodeAlert 用于多 Web 实例下节点掉线告警去重。
type NodeAlert struct {
	ent.Schema
}

func (NodeAlert) Fields() []ent.Field {
	return []ent.Field{
		field.String("node_id").MaxLen(128).NotEmpty(),
		field.Time("created_at").Default(time.Now).Immutable(),
	}
}

func (NodeAlert) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("node_id").Unique(),
	}
}
