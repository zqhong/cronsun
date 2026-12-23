package cronsun

import (
	"errors"
	"strings"
)

var (
	ErrNotFound        = errors.New("record not found")
	ErrInvalidID       = errors.New("invalid record id")
	ErrValueMayChanged = errors.New("the value has been changed by others on this time")
	ErrNotInitialized  = errors.New("storage or coordinator is not initialized")
	ErrLockLost        = errors.New("job lock lost")

	ErrEmptyJobName         = errors.New("name of job is empty")
	ErrEmptyJobCommand      = errors.New("command of job is empty")
	ErrIllegalJobID         = errors.New("invalid id that includes illegal characters such as '/' '\\'")
	ErrIllegalJobGroupName  = errors.New("invalid job group name that includes illegal characters such as '/' '\\'")
	ErrJobIDTooLong         = errors.New("job id is too long (max 128)")
	ErrJobGroupTooLong      = errors.New("job group name is too long (max 128)")
	ErrLockKeyTooLong       = errors.New("job lock key is too long (max 255)")
	ErrJobParallelsNegative = errors.New("job parallels must not be negative")
	ErrJobTimeoutNegative   = errors.New("job timeout must not be negative")

	ErrEmptyNodeGroupName = errors.New("name of node group is empty")
	ErrIllegalNodeGroupID = errors.New("invalid node group id that includes illegal characters such as '/'")
	ErrNodeGroupIDTooLong = errors.New("node group id is too long (max 128)")

	ErrSecurityInvalidCmd  = errors.New("security error: the suffix of script file is not on the whitelist")
	ErrSecurityInvalidUser = errors.New("security error: the user is not on the whitelist")
	ErrNilRule             = errors.New("invalid job rule, empty timer")
)

// IsUniqueViolation 供上层把唯一约束冲突映射为 HTTP 409 等语义。
// 这里仅基于错误文本判断，避免根包引入数据库驱动依赖。
func IsUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "unique failed")
}
