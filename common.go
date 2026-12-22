package cronsun

import (
	"fmt"
	"os"
	"strings"

	"github.com/shunfei/cronsun/conf"
)

var (
	initialized bool

	_Uid int

	sqlStorage *SQLStorage
)

func Init(baseConfFile string, watchConfiFile bool) (err error) {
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
	if sqlStorage, err = OpenSQL(conf.Config.SQL); err != nil {
		return fmt.Errorf("connect to SQL %s failed: %w",
			conf.Config.SQL.Driver, err)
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
	return sqlStorage
}

// CloseSQL 关闭当前 SQL 存储实例并清理默认仓储/协调器引用。
func CloseSQL() error {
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
