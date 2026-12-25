# Docker 镜像更新管理器 (`docker-updater`)

零第三方依赖的轻量级 Docker 镜像更新管理工具（仅使用 Python 3 标准库），提供 **Web 管理界面** 与 **CLI 命令行** 两种使用方式。

## 核心功能

- **自由选择关注范围**
  - 默认**白名单模式**：只关注手动勾选或命中规则的容器/镜像（也可切换为黑名单模式）。
  - 支持**单容器开关关注**，并可单独设置更新模式（`自动更新重建` / `仅检查通知`）与重建策略。
  - 支持**镜像通配符规则**（例如 `nginx:*`、`linuxserver/*`、`ghcr.io/myorg/*`），支持关注/忽略规则及实时匹配预览。
  - 优先级：`单容器手动配置 > 忽略规则 > 关注规则 > 全局默认策略`。
- **高效检测新版本**
  - 优先使用 **Docker Registry v2 HEAD** 对比远端 manifest digest，无更新时不浪费带宽拉取镜像。
  - 自动读取 `~/.docker/config.json` 私有仓库凭据；若 Registry 不支持 HEAD，可自动回退到 Docker Engine `/distribution` 或拉取检查。
  - 自动跳过固定 digest（`@sha256:...`）或直接引用镜像 ID 的容器。
- **安全重建容器与自动回滚**
  - 支持 **Docker Engine API 重建**（完整保留环境变量、端口映射、Bind/Volume 挂载、重启策略、多网络及别名、Labels、Capabilities 等）与 **Docker Compose 重建**（本地存在 compose 文件时自动使用 `--no-deps --force-recreate`）。
  - 先停止并备份原容器 → 创建并启动新容器 → 等待稳定观察及健康检查通过后才删除备份容器（绝不删除挂载卷）。
  - 若创建、启动或健康检查失败，**自动回滚**恢复并重新启动原容器。
  - 内置**自身保护**：自动识别并跳过 `docker-updater` 自身容器，避免更新中断。
- **自动删除老镜像**
  - 更新成功后自动检查是否还有其他容器（含已停止容器）引用旧镜像；确认无引用后才删除旧镜像，并记录释放的磁盘空间。
  - 支持一键或定时清理悬空镜像（Dangling Images）。
- **定时任务 & 通知 & 历史记录**
  - 支持按间隔（例如每 6 小时）或每天固定时间（例如 `03:30`）自动运行。
  - 支持 **Webhook**、**Telegram Bot**、**Bark** 通知。
  - SQLite 持久化记录全部更新、回滚、清理日志与磁盘释放统计。
  - 支持 **演练模式（Dry Run）** 与可选 **Web Basic Auth** 登录保护。

## 目录结构

```text
/root/docker-updater/
├── docker-updater          # 可执行入口脚本
├── app/
│   ├── config.py           # 配置与 SQLite 存储
│   ├── docker_client.py    # Docker Engine API 客户端（Unix Socket / TCP）
│   ├── registry.py         # 镜像解析、规则匹配、Registry v2 digest 检测
│   ├── updater.py          # 核心更新、重建、回滚、老镜像清理引擎
│   ├── scheduler.py        # 后台定时调度器
│   ├── notifier.py         # Webhook / Telegram / Bark 通知
│   ├── server.py           # HTTP REST API 与静态文件服务
│   ├── cli.py              # CLI 命令行入口
│   └── static/index.html   # 中文 Web 管理界面（零 CDN 依赖）
├── Dockerfile
├── docker-compose.yml
├── docker-updater.service
└── tests/
```

## 快速启动

### 方式 1：直接在宿主机运行（推荐）

```bash
chmod +x /root/docker-updater/docker-updater
/root/docker-updater/docker-updater serve --host 0.0.0.0 --port 8099
```

打开浏览器访问 `http://<服务器IP>:8099`。

> 如需后台常驻，可安装 systemd 服务：
> ```bash
> cp /root/docker-updater/docker-updater.service /etc/systemd/system/
> systemctl daemon-reload
> systemctl enable --now docker-updater
> ```

### 方式 2：使用 Docker Compose 部署

```bash
cd /root/docker-updater
docker compose up -d --build
```

> 说明：容器内运行且未挂载宿主机 compose 文件目录时，会自动使用 Docker Engine API 重建容器并支持自动回滚。

## CLI 常用命令

```bash
# 查看所有容器及关注状态
./docker-updater list

# 关注 / 取消关注容器
./docker-updater watch nginx
./docker-updater watch redis --mode notify
./docker-updater unwatch nginx

# 添加镜像匹配规则（支持通配符）
./docker-updater rules add "linuxserver/*" --action watch --mode auto
./docker-updater rules add "postgres:*" --action ignore
./docker-updater rules list
./docker-updater rules rm 1

# 检查更新
./docker-updater check
./docker-updater check --only-watched

# 执行更新（建议首次加 --dry-run 演练）
./docker-updater update --dry-run
./docker-updater update              # 处理所有已关注容器
./docker-updater update nginx        # 更新指定容器

# 查看历史与清理悬空镜像
./docker-updater history --limit 20
./docker-updater prune
```

## 安全建议

- 首次启用自动更新前，可在 Web 界面「系统设置」中先开启**演练模式（Dry Run）**验证目标容器。
- 如果将 Web 界面暴露到公网或非受信网络，请务必设置 **Web 访问密码**（或置于带鉴权的反向代理后）。
- 数据库和状态默认保存在 `./data/updater.db`（可通过 `UPDATER_DATA_DIR` 或 `--data-dir` 修改）。

## 运行测试

```bash
cd /root/docker-updater
python3 -m unittest discover -s tests -v
```
