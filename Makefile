.DEFAULT_GOAL := help

GOAMD64 ?= v3
DOCKER_COMPOSE ?= docker-compose

.PHONY: help build ui release test test-race test-integration cover vet lint lint-fix fmt clean

help: ## 显示可用命令
	@awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z_-]+:.*## / {printf "  %-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## 编译全部二进制到 dist/
	sh scripts/build.sh

ui: ## 构建前端并重新生成内嵌静态资源（web/static_assets.go）
	sh scripts/gen_bindata.sh

release: ## 构建 linux/amd64 并打包发布 zip 到 dist/（默认 GOAMD64=v3，可用 GOAMD64=v2 覆盖）
	GOAMD64=$(GOAMD64) sh scripts/release.sh $(VERSION)

test: ## 运行全部测试
	go test ./...

test-race: ## 运行全部测试并开启竞态检测
	go test -race ./...

test-integration: ## 启动 etcd/mongo 并运行接口级集成测试
	$(DOCKER_COMPOSE) up -d --wait
	go test -tags=integration -count=1 ./web/...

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
