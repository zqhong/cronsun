## 构建与测试

常用命令见 `Makefile`（`make help` 查看），脚本在 `scripts/`：

- `make build`：编译 `cronnode`、`cronweb`、`csctl` 到 `dist/`
- `make test` / `make test-race`：运行全部测试
- `make vet`：运行 `go vet` 静态检查
- `make lint` / `make lint-fix`：运行 golangci-lint 检查 / 自动修复
- `make ui`：构建前端并更新内嵌资源
- `make release VERSION=vX.Y.Z`：打包发布
- 单个测试：`go test ./... -run '^TestName$'`

## 架构概览

- 三个入口：`bin/node`（执行节点）、`bin/web`（HTTP API + 管理界面）、`bin/csctl`（运维工具）。
- 根包 `cronsun` 为核心模型与逻辑，`node/` 负责节点调度；`web/` 内嵌 `web/ui/src` 的 Vue 2 前端（产物为 `web/static_assets.go`）；etcd 存状态，MongoDB 存日志，配置样例在 `conf/files/`。

## 约束

- **TDD**：先写失败测试，再写最小实现，最后重构。
