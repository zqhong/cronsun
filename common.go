package cronsun

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/shunfei/cronsun/conf"
)

// defaultDBTimeout 为后台协调/日志写库调用的默认超时，避免单次 DB 卡死阻塞调度路径。
const defaultDBTimeout = 5 * time.Second

func dbContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), defaultDBTimeout)
}

// jobLockKey 是任务分布式锁的组合 key，包含分组以避免跨组相同 job.ID 碰撞。
func jobLockKey(group, id string) string {
	return group + "/" + id
}

var (
	initialized bool
	initMu      sync.Mutex

	_Uid int
)

// InitConfig 仅加载配置并初始化进程级基础信息，不打开数据库连接。
// 供通过控制面 API 访问数据的 node 进程使用。
func InitConfig(baseConfFile string, watchConfiFile bool) (err error) {
	initMu.Lock()
	defer initMu.Unlock()
	if initialized {
		return
	}

	// init id creator
	if err = initID(); err != nil {
		return fmt.Errorf("Init UUID Generator failed: %w", err)
	}

	// init config
	if err = conf.Init(baseConfFile, watchConfiFile); err != nil {
		return fmt.Errorf("Init Config failed: %w", err)
	}

	_Uid = os.Getuid()
	initialized = true
	return
}

// ResetInit 清除进程初始化标记并清理默认仓储/协调器引用，供存储层关闭后重新初始化使用。
func ResetInit() {
	initMu.Lock()
	defer initMu.Unlock()
	SetRepository(nil)
	SetCoordinator(nil)
	initialized = false
}

const (
	// maxEntityKeyLen 与 ent schema 中 job_group/job_id/group_id 的 MaxLen(128) 保持一致。
	maxEntityKeyLen = 128
	// maxJobLockKeyLen 与 ent schema 中 job_locks.lock_key 的 MaxLen(255) 保持一致。
	maxJobLockKeyLen = 255
)

// IsValidAsKeyPath 判断字符串是否可作为 key 路径片段。
func IsValidAsKeyPath(s string) bool {
	return !strings.ContainsAny(s, "/\\")
}
