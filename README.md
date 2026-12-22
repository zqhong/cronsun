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
                    [cronweb]
                       │
            [SQL: sqlite3/mysql/postgres]
                       │
           ┌───────────┼───────────┐
        [cronnode] [cronnode] [cronnode]
```

任务、节点等状态统一存储在 SQL 数据库中，`cronnode` 负责调度和执行任务。

## 快速开始

1. 准备数据库：`sqlite3`（仅单机部署）或 `mysql` / `postgres`（多节点集群必须使用）。
2. 修改 `conf/sql.json`（参考 `conf/files/sql.json.sample`）；多节点集群需将 `conf/base.json` 中的 `Cluster` 设为 `true`。
3. 启动服务：

   ```bash
   ./cronnode -conf conf/base.json
   ./cronweb -conf conf/base.json
   ```

4. 访问 `http://127.0.0.1:7079/ui/`，使用 `admin@admin.com` / `admin` 登录。

其余配置见 `conf/files/*.json.sample`。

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
