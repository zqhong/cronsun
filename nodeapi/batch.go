package nodeapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/log"
)

const (
	defaultBatchSize     = 64
	defaultFlushInterval = time.Second
	defaultQueueSize     = 1024
)

type logBatcher struct {
	client    *Client
	batchSize int
	interval  time.Duration
	queueSize int
	mu        sync.Mutex
	entries   []cronsun.JobLogReport
	closed    bool
	dropped   atomic.Int64
	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
}

func newLogBatcher(client *Client, opts ClientOptions) *logBatcher {
	b := &logBatcher{
		client:    client,
		batchSize: opts.BatchSize,
		interval:  opts.FlushInterval,
		queueSize: opts.QueueSize,
		wake:      make(chan struct{}, 1),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	if b.batchSize <= 0 {
		b.batchSize = defaultBatchSize
	}
	if b.interval <= 0 {
		b.interval = defaultFlushInterval
	}
	if b.queueSize <= 0 {
		b.queueSize = defaultQueueSize
	}
	go b.run()
	return b
}

func (b *logBatcher) enqueue(entry cronsun.JobLogReport) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errors.New("nodeapi: report queue closed")
	}
	if len(b.entries) >= b.queueSize {
		b.dropped.Add(1)
		b.mu.Unlock()
		return fmt.Errorf("nodeapi: report queue full (capacity %d), dropped log", b.queueSize)
	}
	b.entries = append(b.entries, entry)
	shouldWake := len(b.entries) >= b.batchSize
	b.mu.Unlock()
	if shouldWake {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (b *logBatcher) run() {
	defer close(b.done)
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-ticker.C:
			b.flush(context.Background(), true)
		case <-b.wake:
			b.flush(context.Background(), false)
		}
	}
}

// flush 按批发送队列中的日志。force 为 true 时持续发送直到队列为空或失败；
// 发送失败会把本批放回队首等待下次重试，超出队列上限时丢弃队尾（较新的记录）。
func (b *logBatcher) flush(ctx context.Context, force bool) {
	for {
		b.mu.Lock()
		if len(b.entries) == 0 {
			b.mu.Unlock()
			return
		}
		if !force && len(b.entries) < b.batchSize {
			b.mu.Unlock()
			return
		}
		n := min(b.batchSize, len(b.entries))
		batch := make([]cronsun.JobLogReport, n)
		copy(batch, b.entries[:n])
		b.entries = b.entries[n:]
		if len(b.entries) == 0 {
			b.entries = nil
		}
		b.mu.Unlock()

		err := b.client.do(ctx, http.MethodPost, "/job_logs/report_batch", nil, buildReportBatch(batch), nil)
		if err != nil {
			b.mu.Lock()
			combined := make([]cronsun.JobLogReport, 0, len(batch)+len(b.entries))
			combined = append(combined, batch...)
			combined = append(combined, b.entries...)
			if len(combined) > b.queueSize {
				drop := len(combined) - b.queueSize
				b.dropped.Add(int64(drop))
				combined = combined[:b.queueSize]
			}
			b.entries = combined
			b.mu.Unlock()
			log.Warnf("nodeapi: report batch(%d) failed, will retry: %s", len(batch), err.Error())
			return
		}
	}
}

func (b *logBatcher) close(ctx context.Context) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	b.mu.Unlock()
	close(b.stop)
	select {
	case <-b.done:
	case <-ctx.Done():
	}
	b.flush(ctx, true)
	b.mu.Lock()
	if len(b.entries) > 0 {
		b.dropped.Add(int64(len(b.entries)))
		b.entries = nil
	}
	b.mu.Unlock()
}

func buildReportBatch(entries []cronsun.JobLogReport) ReportBatchRequest {
	reqEntries := make([]ReportJobLogRequest, 0, len(entries))
	for _, entry := range entries {
		if entry.Log == nil {
			continue
		}
		reqEntries = append(reqEntries, ReportJobLogRequest{
			Log:     entry.Log,
			Date:    entry.Date,
			Success: entry.Success,
		})
	}
	return ReportBatchRequest{Entries: reqEntries}
}
