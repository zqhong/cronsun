package cronsun

import (
	"github.com/shunfei/cronsun/db"
)

var mgoDB *db.Mdb

// GetDb 返回底层 MongoDB 连接，供历史集成测试与升级脚本兼容使用。
func GetDb() *db.Mdb {
	return mgoDB
}
