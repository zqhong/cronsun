package main

import (
	"context"
	"errors"
	"flag"
	slog "log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/event"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/web"
)

var (
	level    = flag.Int("l", 0, "log level, -1:debug, 0:info, 1:warn, 2:error")
	confFile = flag.String("conf", "conf/files/base.json", "config file path")
	network  = flag.String("network", "", "network protocol of listen address: ipv4/ipv6, or empty use both")
)

func main() {
	flag.Parse()

	lcf := zap.NewDevelopmentConfig()
	lcf.Level.SetLevel(zapcore.Level(*level)) //nolint:gosec // 日志级别参数限定在 -1~2
	lcf.Development = false
	logger, err := lcf.Build(zap.AddCallerSkip(1))
	if err != nil {
		slog.Fatalln("new log err:", err.Error())
	}
	log.SetLogger(logger.Sugar())

	if err = cronsun.Init(*confFile, true); err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}
	web.EnsureJobLogIndex()
	cronsun.StartSweeper()
	cfg := conf.Get()

	l, err := net.Listen(checkNetworkProtocol(*network), cfg.Web.BindAddr)
	if err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}

	httpServer, err := web.InitServer()
	if err != nil {
		log.Errorf("%s", err.Error())
		os.Exit(1)
	}

	var stopNoticer func()
	if cfg.Mail.Enable {
		var noticer cronsun.Noticer

		if cfg.Mail.HTTPAPI != "" {
			noticer = &cronsun.HTTPAPI{}
		} else {
			mailer, err := cronsun.NewMail(30 * time.Second)
			if err != nil {
				log.Errorf("%s", err.Error())
				os.Exit(1)
			}
			noticer = mailer
		}
		nctx, cancelNoticer := context.WithCancel(context.Background())
		noticerDone := make(chan struct{})
		go func() {
			defer close(noticerDone)
			cronsun.StartNoticerContext(nctx, noticer)
		}()
		var once sync.Once
		stopNoticer = func() {
			once.Do(func() {
				cancelNoticer()
				select {
				case <-noticerDone:
				case <-time.After(5 * time.Second):
					log.Warnf("noticer stop timeout")
				}
			})
		}
	}

	period := int64(cfg.Web.LogCleaner.EveryMinute)
	var stopCleaner func()
	if period > 0 {
		stopCleaner = web.RunLogCleaner(time.Duration(period)*time.Minute, time.Duration(cfg.Web.LogCleaner.ExpirationDays)*time.Hour*24)
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		if err := httpServer.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Errorf("http serve err: %s", err.Error())
		}
	}()

	log.Infof("cronsun web server started on %s, Ctrl+C or send kill sign to exit", cfg.Web.BindAddr)
	// 注册退出事件：先优雅关闭 HTTP 服务，再停止配置监听并关闭数据库。
	shutdown := func(any) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			log.Warnf("http server shutdown err: %s", err.Error())
		}
		select {
		case <-serveDone:
		case <-ctx.Done():
		}
		if stopCleaner != nil {
			stopCleaner()
		}
		if stopNoticer != nil {
			stopNoticer()
		}
	}
	closeSQL := func(any) {
		if err := cronsun.CloseSQL(); err != nil {
			log.Warnf("close sql err: %s", err.Error())
		}
	}
	_ = event.On(event.EXIT, shutdown, conf.Exit, closeSQL)
	// 监听退出信号
	event.Wait()
	event.Emit(event.EXIT, nil)
	log.Infof("exit success")
}

func checkNetworkProtocol(p string) string {
	switch p {
	case "ipv4":
		return "tcp4"
	case "ipv6":
		return "tcp6"
	}

	return "tcp"
}
