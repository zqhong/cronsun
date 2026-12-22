package cronsun

import (
	"fmt"
	"os"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/db"
)

var (
	initialized bool

	_Uid int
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

	// init etcd client
	if DefalutClient, err = NewClient(conf.Config); err != nil {
		return fmt.Errorf("connect to ETCD %s failed: %w",
			conf.Config.Etcd.Endpoints, err)
	}

	// init mongoDB
	mgoDB, err := db.NewMdb(conf.Config.Mgo)
	if err != nil {
		return fmt.Errorf("connect to MongoDB %s failed: %w",
			conf.Config.Mgo.Hosts, err)
	}

	// 组装仓储与协调器实现，业务层仅依赖接口。
	SetRepository(&Repository{
		Jobs:     newEtcdJobStore(DefalutClient),
		Groups:   newEtcdGroupStore(DefalutClient),
		Nodes:    newMongoNodeStore(mgoDB),
		JobLogs:  newMongoJobLogStore(mgoDB),
		Accounts: newMongoAccountStore(mgoDB),
		Sessions: newEtcdSessionStore(DefalutClient),
		Stats:    newMongoStatStore(mgoDB),
	})
	SetCoordinator(newEtcdCoordinator(DefalutClient))

	_Uid = os.Getuid()

	initialized = true
	return
}
