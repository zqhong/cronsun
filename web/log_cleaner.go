package web

import (
	"sync"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

// RunLogCleaner 启动定期日志清理，返回幂等的停止函数；停止时会等待进行中的清理完成。
func RunLogCleaner(cleanPeriod, expiration time.Duration) (stop func()) {
	t := time.NewTicker(cleanPeriod)
	closeCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		defer t.Stop()
		for {
			select {
			case <-t.C:
				cleanupLogs(expiration)
			case <-closeCh:
				return
			}
		}
	})

	var once sync.Once
	return func() {
		once.Do(func() {
			close(closeCh)
			wg.Wait()
		})
	}
}

func cleanupLogs(expiration time.Duration) {
	if err := cronsun.CleanupJobLogs(time.Now(), expiration); err != nil {
		log.Errorf("[Cleaner] Failed to remove expired logs: %s", err.Error())
	}
}
