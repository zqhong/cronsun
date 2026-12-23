#!/bin/sh
# 使用本地 docker-compose 提供的 MySQL / PostgreSQL 运行存储与集成测试。
# 用法：先执行 `docker compose up -d --wait`，测试完成后 `docker compose down -v`。
set -eu

MYSQL_DSN=${TEST_MYSQL_DSN:-cronsun:cronsun@tcp(127.0.0.1:13306)/cronsun}
POSTGRES_DSN=${TEST_POSTGRES_DSN:-postgres://cronsun:cronsun@127.0.0.1:15432/cronsun?sslmode=disable}
GO_TEST_FLAGS=${GO_TEST_FLAGS:--count=1}

run_for() {
	driver=$1
	dsn=$2
	echo "==> running root storage tests with driver=${driver}"
	TEST_SQL_DRIVER="$driver" TEST_SQL_DSN="$dsn" go test $GO_TEST_FLAGS ./ -run '^Test(SQL|RetryUniqueWrite|IsSQLite)'
	echo "==> running web integration tests with driver=${driver}"
	TEST_SQL_DRIVER="$driver" TEST_SQL_DSN="$dsn" go test $GO_TEST_FLAGS -tags=integration ./web/...
}

run_for mysql "$MYSQL_DSN"
run_for postgres "$POSTGRES_DSN"
