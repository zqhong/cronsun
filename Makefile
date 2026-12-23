COMPOSE ?= $(shell docker compose version >/dev/null 2>&1 && echo "docker compose" || echo docker-compose)

.DEFAULT_GOAL := help

GOAMD64 ?= v3

.PHONY: help build ui release test test-race test-integration test-integration-sql db-up db-down vet lint lint-fix fmt clean

help: ## 显示可用命令
	@awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z_-]+:.*## / {printf "  %-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## 编译全部二进制到 dist/
	sh scripts/build.sh

ui: ## 构建前端并重新生成内嵌静态资源（web/static_assets.go）
	sh scripts/gen_bindata.sh

release: ## 构建 linux/amd64 并打包发布 zip 到 dist/（默认 GOAMD64=v3，可用 GOAMD64=v2 覆盖）
	GOAMD64=$(GOAMD64) sh scripts/release.sh $(VERSION)

test: ## 运行全部测试（开启竞态检测）
	go test -race ./...

test-race: ## 运行全部测试并开启竞态检测
	go test -race ./...

test-integration: ## 使用 SQLite 运行接口级集成测试（开启竞态检测）
	go test -race -tags=integration -count=1 ./web/...

db-up: ## 启动本地 MySQL/PostgreSQL 测试容器
	$(COMPOSE) up -d --wait

db-down: ## 关闭本地测试容器并清理数据
	$(COMPOSE) down -v

test-integration-sql: ## 使用本地 docker-compose 的 MySQL/PostgreSQL 运行方言测试（开启竞态检测）
	GO_TEST_FLAGS="-count=1 -race" sh scripts/test_sql.sh

cover: ## 运行全部测试并生成覆盖率报告（dist/cover.html）
	@mkdir -p dist
	go test ./... -coverprofile=dist/cover.out
	@go tool cover -func=dist/cover.out | tail -n 1
	go tool cover -html=dist/cover.out -o dist/cover.html

vet: ## 运行 go vet 静态检查
	go vet ./...

lint: ## 运行 golangci-lint 静态检查
	golangci-lint run ./...

lint-fix: ## 运行 golangci-lint 并自动修复可修复的问题
	golangci-lint run --fix ./...

fmt: ## 格式化 Go 代码
	gofmt -w .

clean: ## 清理构建产物
	rm -rf dist web/ui/dist
