// node 服务
// 用于在所需要执行 cron 任务的机器启动服务，替代 cron 执行所需的任务
package main

import (
	"context"
	"flag"
	slog "log"
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/event"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/node"
	"github.com/shunfei/cronsun/nodeapi"
)

var (
	level    = flag.Int("l", 0, "log level, -1:debug, 0:info, 1:warn, 2:error")
	confFile = flag.String("conf", "conf/files/base.json", "config file path")
)

func main() {
	flag.Parse()

	lcf := zap.NewDevelopmentConfig()
	lcf.Level.SetLevel(zapcore.Level(*level)) //nolint:gosec // 日志级别参数限定在 -1~2
	lcf.Development = false
	lcf.DisableStacktrace = true
	logger, err := lcf.Build(zap.AddCallerSkip(1))
	if err != nil {
		slog.Fatalln("new log err:", err.Error())
	}
	log.SetLogger(logger.Sugar())

	if err = cronsun.InitConfig(*confFile, true); err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}
	cfg := conf.Get()
	if cfg.Server == nil || cfg.Server.Addr == "" || cfg.Server.Token == "" {
		log.Errorf("Server.Addr and Server.Token are required for cronnode (node no longer connects to SQL directly)")
		os.Exit(1)
	}
	apiClient := nodeapi.NewClientWithOptions(cfg.Server.Addr, cfg.Server.Token, nodeapi.ClientOptions{Batching: true})
	repo := apiClient.Repository()
	coord := apiClient.Coordinator()
	cronsun.SetRepository(repo)
	cronsun.SetCoordinator(coord)

	n, err := node.NewNodeWithServices(cfg, repo, coord)
	if err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}

	if err = n.Register(); err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}

	if err = n.Run(); err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}

	log.Infof("cronsun %s service started, Ctrl+C or send kill sign to exit", n.String())
	// 注册退出事件：先等待调度任务收尾并下线节点，再刷新待上报日志队列并关闭连接。
	_ = event.On(event.EXIT, n.Stop, conf.Exit, func(any) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		apiClient.Close(ctx)
	})
	// 监听退出信号
	event.Wait()
	// 处理退出事件
	event.Emit(event.EXIT, nil)
	log.Infof("exit success")
}
