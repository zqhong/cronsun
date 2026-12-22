package cronsun

import "context"

// PutOnce 马上执行 job 任务
// 注册到 /cronsun/once/group/<jobID>
// value
// 若执行单个结点，则值为 NodeID
// 若 job 所在的结点都需执行，则值为空 ""
func PutOnce(group, jobID, nodeID string) error {
	coord := DefaultCoordinator()
	if coord == nil {
		return ErrNotInitialized
	}
	return coord.PutOnce(context.Background(), group, jobID, nodeID)
}

// WatchOnce 监听马上执行任务的请求。
func WatchOnce(ctx context.Context) (<-chan OnceEvent, error) {
	coord := DefaultCoordinator()
	if coord == nil {
		return nil, ErrNotInitialized
	}
	return coord.WatchOnce(ctx)
}
