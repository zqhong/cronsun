package cronsun

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

// runtimeMetrics 汇总关键运行时指标，供 /metrics 以 Prometheus 文本格式暴露。
type runtimeMetrics struct {
	jobRuns             atomic.Int64
	jobFailures         atomic.Int64
	lockAcquireFailures atomic.Int64
	lockKeepAliveFailed atomic.Int64
	reconcileAttempts   atomic.Int64
	reconcileFailures   atomic.Int64
	reconcileDurationMs atomic.Int64
	reconcileLastDurMs  atomic.Int64
}

var metrics runtimeMetrics

// RecordReconcile 记录一次节点对账的耗时与结果。
func RecordReconcile(d time.Duration, err error) {
	ms := d.Milliseconds()
	metrics.reconcileAttempts.Add(1)
	metrics.reconcileDurationMs.Add(ms)
	metrics.reconcileLastDurMs.Store(ms)
	if err != nil {
		metrics.reconcileFailures.Add(1)
	}
}

// PrometheusMetrics 返回 Prometheus 文本格式的运行时指标。
func PrometheusMetrics(ctx context.Context) string {
	var b strings.Builder
	writeCounter := func(name, help string, v int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	writeGauge := func(name, help string, v int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}

	writeCounter("cronsun_job_executions_total", "Total job executions recorded.", metrics.jobRuns.Load())
	writeCounter("cronsun_job_failures_total", "Total failed job executions.", metrics.jobFailures.Load())
	writeCounter("cronsun_lock_acquire_failures_total", "Total distributed lock acquisition failures.", metrics.lockAcquireFailures.Load())
	writeCounter("cronsun_lock_keepalive_failures_total", "Total distributed lock keepalive failures.", metrics.lockKeepAliveFailed.Load())
	writeCounter("cronsun_reconcile_attempts_total", "Total node reconcile attempts.", metrics.reconcileAttempts.Load())
	writeCounter("cronsun_reconcile_failures_total", "Total failed node reconcile attempts.", metrics.reconcileFailures.Load())
	writeCounter("cronsun_reconcile_duration_ms_total", "Total time spent in node reconcile in milliseconds.", metrics.reconcileDurationMs.Load())
	writeGauge("cronsun_reconcile_duration_ms_last", "Duration of the last node reconcile in milliseconds.", metrics.reconcileLastDurMs.Load())
	writeGauge("cronsun_goroutines", "Number of goroutines.", int64(runtime.NumGoroutine()))

	if s := GetSQLStorage(); s != nil {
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
	return b.String()
}
