package cronsun

import (
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/shunfei/cronsun/conf"
)

var (
	initialized bool
	initMu      sync.Mutex

	_Uid int

	sqlStorage *SQLStorage
)

func Init(baseConfFile string, watchConfiFile bool) (err error) {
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

	// init SQL storage
	sqlCfg := conf.Get().SQL
	if sqlStorage, err = OpenSQL(sqlCfg); err != nil {
		// 允许修正配置后重试 Init，需要清除配置初始化标记以便重新加载。
		conf.Reset()
		return fmt.Errorf("connect to SQL %s failed: %w",
			sqlCfg.Driver, err)
	}

	// 组装仓储与协调器实现，业务层仅依赖接口。
	SetRepository(sqlStorage.Repository())
	SetCoordinator(sqlStorage.Coordinator())

	_Uid = os.Getuid()

	initialized = true
	return
}

// GetSQLStorage 返回当前 SQL 存储实例。
func GetSQLStorage() *SQLStorage {
	initMu.Lock()
	defer initMu.Unlock()
	return sqlStorage
}

// StartSweeper 启动当前 SQL 存储的过期清理任务，仅 web 进程需要调用。
func StartSweeper() {
	if s := GetSQLStorage(); s != nil {
		s.StartSweeper()
	}
}

// CloseSQL 关闭当前 SQL 存储实例并清理默认仓储/协调器引用。
func CloseSQL() error {
	initMu.Lock()
	defer initMu.Unlock()
	if sqlStorage == nil {
		return nil
	}
	err := sqlStorage.Close()
	sqlStorage = nil
	SetRepository(nil)
	SetCoordinator(nil)
	conf.Reset()
	initialized = false
	return err
}

// IsValidAsKeyPath 判断字符串是否可作为 key 路径片段。
func IsValidAsKeyPath(s string) bool {
	return !strings.ContainsAny(s, "/\\")
}
