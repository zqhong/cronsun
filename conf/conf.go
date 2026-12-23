package conf

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/go-gomail/gomail"
	"github.com/gofrs/uuid"

	"github.com/shunfei/cronsun/event"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
)

var (
	config      atomic.Pointer[Conf]
	initialized bool
	confMu      sync.Mutex

	watcher     *fsnotify.Watcher
	watcherStop chan struct{}
	watcherMu   sync.Mutex

	exitChan = make(chan struct{})
	exitMu   sync.Mutex
	exited   bool
)

func init() {
	config.Store(new(Conf))
}

// Get 返回当前配置快照；热加载通过原子替换指针发布新快照。
func Get() *Conf {
	return config.Load()
}

// Set 原子替换当前配置快照，供初始化恢复与测试隔离使用。
func Set(c *Conf) {
	if c == nil {
		c = new(Conf)
	}
	config.Store(c)
}

func stopWatcher() {
	watcherMu.Lock()
	w, stop := watcher, watcherStop
	watcher, watcherStop = nil, nil
	watcherMu.Unlock()
	if stop != nil {
		close(stop)
	}
	if w != nil {
		_ = w.Close()
	}
}

// Reset 重置初始化标记，并停止旧的配置监听，主要供测试与重连场景使用。
func Reset() {
	stopWatcher()
	exitMu.Lock()
	if exited {
		exitChan = make(chan struct{})
		exited = false
	}
	exitMu.Unlock()
	confMu.Lock()
	initialized = false
	confMu.Unlock()
}

func Init(confFile string, watchConfiFile bool) error {
	confMu.Lock()
	defer confMu.Unlock()
	if initialized {
		return nil
	}

	cf := new(Conf)
	if err := cf.parse(confFile); err != nil {
		return err
	}
	config.Store(cf)

	if watchConfiFile {
		if err := cf.watch(confFile); err != nil {
			return err
		}
	}

	initialized = true
	return nil
}

type Conf struct {
	Node    string // node 进程路径
	Proc    string // 当前执行任务路径
	Cmd     string // cmd 路径
	Once    string // 马上执行任务路径
	Csctl   string // csctl 发送执行命令的路径
	Lock    string // job lock 路径
	Group   string // 节点分组
	Noticer string // 通知

	PIDFile  string
	UUIDFile string

	TTL        int64 `json:"Ttl"` // 节点超时时间，单位秒
	ReqTimeout int   // 请求超时时间，单位秒
	// 执行任务信息过期时间，单位秒
	// 0 为不过期
	ProcTTL int64 `json:"ProcTtl"`
	// 记录任务执行中的信息的执行时间阀值，单位秒
	// 0 为不限制
	ProcReq int64
	// 单机任务锁过期时间，单位秒
	// 默认 300
	LockTTL int64 `json:"LockTtl"`

	SQL *SQLConfig
	// Sql 是 SQL 的兼容别名，便于外部代码与配置访问。
	Sql  *SQLConfig `json:"-"` //nolint:revive // 保留 Sql 命名以兼容外部调用方
	Web  *webConfig
	Mail *MailConf

	// Cluster 表示是否为多节点集群部署；为 true 时禁止使用 sqlite3。
	Cluster bool

	Security *Security

	// Server 为 node 连接控制面内部 API 的配置（node 进程使用）。
	Server *NodeClientConfig
	// NodeAPI 为控制面（web）暴露给 node 的内部 API 配置（web 进程使用）。
	NodeAPI *NodeAPIConfig
}

// NodeClientConfig 描述 node 侧连接控制面 API 的配置。
type NodeClientConfig struct {
	Addr  string
	Token string
}

// NodeAPIConfig 描述控制面侧监听 node 内部 API 的配置。
type NodeAPIConfig struct {
	BindAddr string
	Token    string
}

const (
	sqlDriverSQLite3  = "sqlite3"
	sqlDriverMySQL    = "mysql"
	sqlDriverPostgres = "postgres"
)

// SQLConfig 描述 SQL 后端连接配置，支持 sqlite3/mysql/postgres 三种方言。
type SQLConfig struct {
	Driver   string // sqlite3 / mysql / postgres
	DSN      string // 完整 DSN，优先级高于分项配置
	Host     string
	Port     int
	User     string
	Password string
	Database string

	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime int64 // 单位秒

	normalized bool
}

// Normalize 校验配置并补齐默认值，返回标准化后的驱动名与 DSN。
func (c *SQLConfig) Normalize() (driver, dsn string, err error) {
	if c == nil {
		return "", "", errors.New("sql config is required")
	}
	if c.normalized {
		return c.Driver, c.DSN, nil
	}

	driver = strings.ToLower(strings.TrimSpace(c.Driver))
	switch driver {
	case "sqlite", sqlDriverSQLite3:
		driver = sqlDriverSQLite3
		dsn = strings.TrimSpace(c.DSN)
		if dsn == "" {
			dsn = strings.TrimSpace(c.Database)
		}
		if dsn == "" {
			dsn = "cronsun.db"
		}
	case sqlDriverMySQL:
		driver = sqlDriverMySQL
		dsn = strings.TrimSpace(c.DSN)
		if dsn != "" {
			lower := strings.ToLower(dsn)
			sep := "?"
			if strings.Contains(dsn, "?") {
				sep = "&"
			}
			if !strings.Contains(lower, "parsetime=") {
				dsn += sep + "parseTime=true"
				sep = "&"
			}
			if !strings.Contains(lower, "loc=") {
				dsn += sep + "loc=UTC"
			}
		}
		if dsn == "" {
			host := strings.TrimSpace(c.Host)
			if host == "" {
				host = "127.0.0.1"
			}
			port := c.Port
			if port <= 0 {
				port = 3306
			}
			dbName := strings.TrimSpace(c.Database)
			if dbName == "" {
				return "", "", errors.New("Sql.Database is required for mysql")
			}
			// 手工拼装与 mysql.Config.FormatDSN 等价的 DSN，避免 conf 包引入数据库驱动依赖。
			var auth string
			if c.User != "" {
				auth = c.User
				if c.Password != "" {
					auth += ":" + c.Password
				}
				auth += "@"
			}
			dsn = auth + "tcp(" + net.JoinHostPort(host, strconv.Itoa(port)) + ")/" +
				url.PathEscape(dbName) + "?charset=utf8mb4&loc=UTC&parseTime=true"
		}
	case sqlDriverPostgres, "postgresql", "pg":
		driver = sqlDriverPostgres
		dsn = strings.TrimSpace(c.DSN)
		if dsn == "" {
			host := strings.TrimSpace(c.Host)
			if host == "" {
				host = "127.0.0.1"
			}
			port := c.Port
			if port <= 0 {
				port = 5432
			}
			dbName := strings.TrimSpace(c.Database)
			if dbName == "" {
				return "", "", errors.New("Sql.Database is required for postgres")
			}
			u := &url.URL{
				Scheme: "postgres",
				Host:   host + ":" + strconv.Itoa(port),
				Path:   "/" + dbName,
			}
			if c.User != "" {
				if c.Password != "" {
					u.User = url.UserPassword(c.User, c.Password)
				} else {
					u.User = url.User(c.User)
				}
			}
			q := u.Query()
			q.Set("sslmode", "disable")
			u.RawQuery = q.Encode()
			dsn = u.String()
		}
	default:
		return "", "", fmt.Errorf("unsupported sql driver %q", c.Driver)
	}

	if c.MaxOpenConns <= 0 {
		if driver == sqlDriverSQLite3 {
			c.MaxOpenConns = 1
		} else {
			c.MaxOpenConns = 10
		}
	}
	if c.MaxIdleConns <= 0 {
		if driver == sqlDriverSQLite3 {
			c.MaxIdleConns = 1
		} else {
			c.MaxIdleConns = 5
		}
	}
	if c.ConnMaxLifetime <= 0 {
		c.ConnMaxLifetime = 3600
	}

	c.Driver = driver
	c.DSN = dsn
	c.normalized = true
	return driver, dsn, nil
}

type webConfig struct {
	BindAddr string
	Auth     struct {
		Enabled bool
	}
	Session    SessionConfig
	LogCleaner struct {
		EveryMinute    int
		ExpirationDays int
	}
}

type SessionConfig struct {
	Expiration      int
	CookieName      string
	StorePrefixPath string
}

type MailConf struct {
	Enable bool
	To     []string
	// 如果配置，则按 http api 方式发送，否则按 smtp 方式发送
	HTTPAPI string `json:"HttpAPI"`
	// 如果此时间段内没有邮件发送，则关闭 SMTP 连接，单位/秒
	Keepalive int64
	*gomail.Dialer
}

type Security struct {
	// 是不开启安全选项
	// true 开启
	// 所执行的命令只能是机器上的脚本，仅支持配置项里的扩展名
	// 执行用户只能选择配置里的用户
	// false 关闭，命令和用户可以用动填写
	Open bool `json:"open"`
	// 配置执行用户
	Users []string `json:"users"`
	// 支持的执行的脚本扩展名
	Ext []string `json:"ext"`
}

// 返回前后包含斜杆的 /a/b/ 的前缀
func cleanKeyPrefix(p string) string {
	p = path.Clean(p)
	if p[0] != '/' {
		p = "/" + p
	}

	p += "/"

	return p
}

var errUUIDFilePathRequired = errors.New("the UUIDFile file path is required, see base.json.sample")

func (c *Conf) UUID() (string, error) {
	c.UUIDFile = strings.TrimSpace(c.UUIDFile)
	if c.UUIDFile == "" {
		return "", errUUIDFilePathRequired
	}
	c.UUIDFile = path.Clean(c.UUIDFile)

	b, err := os.ReadFile(c.UUIDFile)
	if err == nil {
		if len(b) == 0 {
			return c.genUUID()
		}
		suid := strings.Join(strings.Fields(string(b)), "")
		return suid, nil
	}

	if !os.IsNotExist(err) {
		return "", err
	}

	return c.genUUID()
}

func (c *Conf) genUUID() (string, error) {
	u, err := uuid.NewV4()
	if err != nil {
		return "", err
	}

	uuidDir := path.Dir(c.UUIDFile)
	if err := os.MkdirAll(uuidDir, 0o750); err != nil {
		return "", fmt.Errorf("failed to write UUID to file: %w. you can change UUIDFile config in base.json", err)
	}

	err = os.WriteFile(c.UUIDFile, []byte(u.String()), 0o600)
	if err != nil {
		return "", fmt.Errorf("failed to write UUID to file: %w. you can change UUIDFile config in base.json", err)
	}

	return u.String(), nil
}

func (c *Conf) parse(confFile string) error {
	err := utils.LoadExtendConf(confFile, c)
	if err != nil {
		return err
	}

	if c.SQL == nil {
		c.SQL = c.Sql
	}
	// SQL 配置对通过控制面 API 工作的 node 不是必需的，仅在使用 SQL 存储的进程要求必填。
	if c.SQL != nil {
		if _, _, err := c.SQL.Normalize(); err != nil {
			return err
		}
		c.Sql = c.SQL
		if c.Cluster && c.SQL.Driver == sqlDriverSQLite3 {
			return errors.New("sqlite3 only supports single-node deployment; use mysql or postgres for cluster mode")
		}
	}

	if c.TTL <= 0 {
		c.TTL = 10
	}
	if c.LockTTL < 2 {
		c.LockTTL = 300
	}
	if c.Mail == nil {
		c.Mail = &MailConf{}
	}
	if c.Mail.Keepalive <= 0 {
		c.Mail.Keepalive = 30
	}

	if c.Web != nil {
		if c.Web.LogCleaner.EveryMinute < 0 {
			c.Web.LogCleaner.EveryMinute = 30
		}
		if c.Web.LogCleaner.ExpirationDays <= 0 {
			c.Web.LogCleaner.ExpirationDays = 1
		}
	}

	c.Node = cleanKeyPrefix(c.Node)
	c.Proc = cleanKeyPrefix(c.Proc)
	c.Cmd = cleanKeyPrefix(c.Cmd)
	c.Once = cleanKeyPrefix(c.Once)
	c.Csctl = cleanKeyPrefix(c.Csctl)
	c.Lock = cleanKeyPrefix(c.Lock)
	c.Group = cleanKeyPrefix(c.Group)
	c.Noticer = cleanKeyPrefix(c.Noticer)

	return nil
}

// confWatchDebounce 为配置文件变化后的防抖间隔，测试可覆盖。
var confWatchDebounce = 3 * time.Second

func matchConfEvent(confFile, eventPath string) bool {
	name := filepath.Base(eventPath)
	// Kubernetes ConfigMap 原子更新通过 ..data 符号链接切换，事件名以 ".." 开头。
	return name == filepath.Base(confFile) || strings.HasPrefix(name, "..")
}

func (c *Conf) watch(confFile string) error {
	stopWatcher()
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	// 监听父目录而非单个文件：vim/ConfigMap 等原子替换（rename/remove）会更换 inode，
	// 直接监听文件路径会丢失后续事件。
	dir := filepath.Dir(confFile)
	if err := w.Add(dir); err != nil {
		_ = w.Close()
		return err
	}
	stop := make(chan struct{})
	watcherMu.Lock()
	watcher = w
	watcherStop = stop
	watcherMu.Unlock()
	exitMu.Lock()
	exitCh := exitChan
	exitMu.Unlock()

	debounce := confWatchDebounce
	go func() {
		timer := time.NewTimer(debounce)
		if !timer.Stop() {
			<-timer.C
		}
		defer timer.Stop()
		pending := false
		arm := func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(debounce)
		}

		for {
			select {
			case <-exitCh:
				return
			case <-stop:
				return
			case ev, ok := <-w.Events:
				if !ok {
					return
				}
				if ev.Op&(fsnotify.Write|fsnotify.Chmod|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
					continue
				}
				if !matchConfEvent(confFile, ev.Name) {
					continue
				}
				pending = true
				arm()
			case <-timer.C:
				if !pending {
					continue
				}
				pending = false
				c.reload(confFile)
				event.Emit(event.WAIT, nil)
			case err, ok := <-w.Errors:
				if !ok {
					return
				}
				log.Warnf("config watcher err: %v", err)
			}
		}
	}()

	return nil
}

// 重新加载配置项
// 注：与系统资源相关的选项不生效，需重启程序
// Sql
// Web
func (c *Conf) reload(confFile string) {
	cf := new(Conf)
	if err := cf.parse(confFile); err != nil {
		log.Warnf("config file reload err: %s", err.Error())
		return
	}

	cur := Get()
	// key 前缀选项与 SQL 连接需要重启
	cf.Node, cf.Proc, cf.Cmd, cf.Once, cf.Csctl, cf.Lock, cf.Group, cf.Noticer = cur.Node, cur.Proc, cur.Cmd, cur.Once, cur.Csctl, cur.Lock, cur.Group, cur.Noticer
	cf.SQL = cur.SQL
	cf.Sql = cur.Sql

	config.Store(cf)
	log.Infof("config file[%s] reload success", confFile)
}

func Exit(i any) {
	stopWatcher()
	exitMu.Lock()
	if !exited {
		exited = true
		close(exitChan)
	}
	exitMu.Unlock()
}
