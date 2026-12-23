# cronsun

`cronsun` 是一个分布式任务系统，单个节点和 `*nix` 机器上的 `crontab` 近似。
支持集中管理多台机器上的定时任务、任务失败告警，安装简单，使用方便。

## 特性

- 集中管理多台服务器上的定时任务，调度时间粒度支持到秒
- 任务失败自动重试，多节点故障自动转移
- Web 管理界面，支持任务日志查看
- 任务失败邮件告警，也支持自定义 HTTP 告警接口
- 登录认证与账号管理（默认账号/密码：`admin@admin.com` / `admin`）
- 可选安全限制：限定可执行用户与脚本扩展名

## 架构

```
                    [cronweb] ── [SQL: sqlite3/mysql/postgres]
                       │         （唯一持有数据库凭证、负责迁移）
                HTTP/JSON + SSE
                （NodeAPI，Token 认证）
           ┌───────────┼───────────┐
        [cronnode] [cronnode] [cronnode]
```

控制面 `cronweb` 是唯一连接数据库的进程，负责 schema 迁移、配置/指令推送（SSE 长连接）、锁与日志落库；
`cronnode` 不依赖任何数据库驱动，只通过 `NodeAPI` 获取裁剪后的任务快照、代理分布式锁并上报日志/心跳。

## 快速开始

1. 准备数据库：`sqlite3`（仅单机部署）或 `mysql` / `postgres`（多节点集群必须使用）。
2. 修改 `conf/sql.json`（参考 `conf/files/sql.json.sample`）；多节点集群需将 `conf/base.json` 中的 `Cluster` 设为 `true`。
3. 在 `conf/base.json` 配置内部 API：
   - `cronweb` 的 `NodeAPI.BindAddr` 与 `NodeAPI.Token`（监听给 node 的内部接口，token 不能为空）；
   - `cronnode` 的 `Server.Addr` 与 `Server.Token`（指向 cronweb 的 NodeAPI 地址并使用相同 token）；
   - node 侧不再需要 `Sql` 配置。
4. 启动服务（先启动 `cronweb` 完成迁移，再启动 `cronnode`）：

   ```bash
   ./cronweb -conf conf/base.json
   ./cronnode -conf conf/base.json
   ```

5. 访问 `http://127.0.0.1:7079/ui/`，使用 `admin@admin.com` / `admin` 登录。

其余配置见 `conf/files/*.json.sample`。

### 数据库权限与迁移

- 仅 `cronweb`（以及运行在控制面主机上的 `csctl` 运维命令，如 `csctl migrate`）需要数据库连接；
  这些进程需要 schema 迁移权限。
- `cronnode` 不再持有数据库凭证，无需为 node 分配任何数据库权限。
- `csctl node` 通过 `Server` 配置调用控制面 API；`backup`/`restore`/`import`/`upgrade`/`ls` 等维护命令需在控制面主机本地执行。

## 构建

要求 Go >= 1.27。

```bash
make build      # 编译 cronnode、cronweb、csctl 到 dist/
make test       # 运行全部测试
make lint       # 运行静态检查
make ui         # 构建前端并更新内嵌资源
make release VERSION=vX.Y.Z  # 打包发布
```

`csctl` 提供备份、恢复、导入、升级、节点查询等运维命令。
