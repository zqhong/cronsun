package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
)

// InitOptions 控制存储层初始化行为。
type InitOptions struct {
	// Migrate 为 true 时执行 schema 迁移与内部元数据初始化。
	// 仅控制面（web / 本地管理命令）应开启；通过 API 访问数据的 node 不应导入本包。
	Migrate bool
}

var (
	defaultMu      sync.RWMutex
	defaultStorage *SQLStorage
)

// Init 加载配置、打开 SQL 存储并注入默认仓储与协调器（默认执行迁移）。
func Init(baseConfFile string, watchConfiFile bool) error {
	return InitWithOptions(baseConfFile, watchConfiFile, InitOptions{Migrate: true})
}

// InitWithOptions 按指定选项加载配置并打开 SQL 存储。
func InitWithOptions(baseConfFile string, watchConfiFile bool, opts InitOptions) error {
	if GetStorage() != nil {
		return nil
	}
	if err := cronsun.InitConfig(baseConfFile, watchConfiFile); err != nil {
		return err
	}
	sqlCfg := conf.Get().SQL
	if sqlCfg == nil {
		conf.Reset()
		cronsun.ResetInit()
		return errors.New("sql config is required")
	}
	s, err := OpenSQLWithOptions(sqlCfg, SQLOpenOptions(opts))
	if err != nil {
		conf.Reset()
		cronsun.ResetInit()
		return fmt.Errorf("connect to SQL %s failed: %w", sqlCfg.Driver, err)
	}
	defaultMu.Lock()
	defaultStorage = s
	defaultMu.Unlock()

	cronsun.SetRepository(s.Repository())
	cronsun.SetCoordinator(s.Coordinator())
	return nil
}

// GetStorage 返回当前进程默认的 SQL 存储实例。
func GetStorage() *SQLStorage {
	defaultMu.RLock()
	s := defaultStorage
	defaultMu.RUnlock()
	return s
}

// StartSweeper 启动默认存储实例的过期清理任务，仅 web 进程需要调用。
func StartSweeper() {
	if s := GetStorage(); s != nil {
		s.StartSweeper()
	}
}

// Close 关闭默认存储实例并清理默认仓储/协调器引用。
func Close() error {
	defaultMu.Lock()
	s := defaultStorage
	defaultStorage = nil
	defaultMu.Unlock()
	if s == nil {
		cronsun.ResetInit()
		return nil
	}
	err := s.Close()
	cronsun.ResetInit()
	conf.Reset()
	return err
}

// Ping 检查默认存储的数据库连接是否可用。
func Ping(ctx context.Context) error {
	s := GetStorage()
	if s == nil || s.DB() == nil {
		return cronsun.ErrNotInitialized
	}
	return s.DB().PingContext(ctx)
}

// AppendMetrics 追加 SQL 存储相关指标到 Prometheus 文本输出。
func AppendMetrics(ctx context.Context, b *strings.Builder) {
	s := GetStorage()
	if s == nil {
		return
	}
	writeGauge := func(name, help string, v int64) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	writeCounter := func(name, help string, v int64) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	if db := s.DB(); db != nil {
		st := db.Stats()
		writeGauge("cronsun_db_open_connections", "Number of open SQL connections.", int64(st.OpenConnections))
		writeGauge("cronsun_db_in_use_connections", "Number of SQL connections in use.", int64(st.InUse))
		writeGauge("cronsun_db_idle_connections", "Number of idle SQL connections.", int64(st.Idle))
		writeCounter("cronsun_db_wait_total", "Total number of connections waited for.", st.WaitCount)
		writeCounter("cronsun_db_wait_duration_ms_total", "Total time blocked waiting for connections in milliseconds.", st.WaitDuration.Milliseconds())
	}
	if client := s.Client(); client != nil {
		qctx, cancel := context.WithTimeout(ctx, time.Second)
		n, err := client.Instruction.Query().Count(qctx)
		cancel()
		if err == nil {
			writeGauge("cronsun_instructions_stored", "Number of instruction rows retained.", int64(n))
		}
	}
}
