package web

import (
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

func RunLogCleaner(cleanPeriod, expiration time.Duration) (closeCh chan struct{}) {
	t := time.NewTicker(cleanPeriod)
	closeCh = make(chan struct{})
	go func() {
		for {
			select {
			case <-t.C:
				cleanupLogs(expiration)
			case <-closeCh:
				return
			}
		}
	}()

	return
}

func cleanupLogs(expiration time.Duration) {
	if err := cronsun.CleanupJobLogs(time.Now(), expiration); err != nil {
		log.Errorf("[Cleaner] Failed to remove expired logs: %s", err.Error())
	}
}
