# 订单监听 · Portfolio Watch

监听 Binance 合约公开带单对象的交易操作、带单余额和资金划转，提供中文管理页面、Telegram / Bark 通知。支持配置 U 本位合约 API 账号并按带单员的新成交自动提交市价跟单。跟单默认关闭，需要在账号关联中单独开启。

## Docker 部署

```sh
git clone https://github.com/zhshengjun/order-monitor.git
cd order-monitor
cp .env.example .env
openssl rand -hex 32
```

把生成的随机口令填入 `.env` 的 `ADMIN_TOKEN`，然后：

```sh
docker compose up -d --build
```

访问 <http://localhost:8080>，使用 `ADMIN_TOKEN` 登录。搜索“熬鹰”，选择“熬鹰资本”添加。组合 ID 为 `5075281354358777856`。

默认端口仅绑定服务器回环地址。远程访问可以通过 SSH 转发：

```sh
ssh -L 8080:127.0.0.1:8080 user@your-server
```

若需要公开访问，使用 HTTPS 反向代理并设置 `COOKIE_SECURE=1`。不要把访问口令或通知密钥提交到 Git。SQLite 数据卷含通知凭证，需要保护访问权限。

### 修改或重置登录 Token

登录后进入「通知与设置 → 登录 Token」，输入当前 Token 和新 Token。保存后需重新登录，其他已登录会话也会失效。新 Token 随 SQLite 数据卷保存。服务重启时请继续使用原来的 `ADMIN_TOKEN` 环境变量作为校验密钥。

如果忘记登录 Token，在服务器上将 `.env` 的 `ADMIN_TOKEN` 设置为新的随机口令后执行：

```sh
docker compose stop order-monitor
docker compose run --rm --no-deps order-monitor /app/order-monitor --reset-admin-token
docker compose up -d order-monitor
```

随后使用新设置的 `ADMIN_TOKEN` 登录。直接运行二进制时，停止服务后用相同的 `DATABASE_PATH` 和新的 `ADMIN_TOKEN` 执行 `order-monitor --reset-admin-token`，再重启服务。

### 使用自动构建镜像

`main` 分支 push 只发布 `linux/amd64`；`v*` tag 会同时发布 `linux/amd64` 和 `linux/arm64`。手动运行 Actions 默认按 amd64 发布。

`main` 分支 push 或手动运行 Actions 后会发布：

```text
ghcr.io/zhshengjun/order-monitor:latest
ghcr.io/zhshengjun/order-monitor:sha-<commit>
```

版本标签 `v*` 会生成对应镜像标签。确认 Actions 成功后，在 `.env` 设置 `MONITOR_IMAGE=ghcr.io/zhshengjun/order-monitor:latest`，执行：

```sh
docker compose pull
docker compose up -d --no-build
```

如果 GHCR 包为私有，先用具有 `read:packages` 权限的凭证执行 `docker login ghcr.io`。不要将凭证写入仓库。

## 本地运行

Go 1.22+ 可运行，Docker / CI 使用 Go 1.24。

```sh
export ADMIN_TOKEN='请替换为至少 11 个字符的随机口令'
go run ./cmd/order-monitor
```

默认 `127.0.0.1:8080`，数据库在 `data/monitor.db`。通知在前端“通知与设置”配置，未启用任何渠道时仅在页面记录。

## 网络配置

默认读取 `https://www.binance.com`，不带 App 登录令牌。以下是启动环境变量，不通过页面修改：

| 变量 | 默认值 | 作用 |
|---|---|---|
| `ADMIN_TOKEN` | 必填 | 管理页面访问口令，至少 11 个字符 |
| `BINANCE_BASE_URL` | `https://www.binance.com` | 上游 HTTPS 入口 |
| `HTTPS_PROXY` / `HTTP_PROXY` | 空 | 可选 HTTP CONNECT 代理，供 Binance 和通知请求使用 |
| `DATABASE_PATH` | 本地 `data/monitor.db` | SQLite 文件路径 |
| `HOST` / `PORT` | `127.0.0.1` / `8080` | 本地监听；容器内部为 `0.0.0.0:8080` |
| `COOKIE_SECURE` | `0` | HTTPS 部署设置为 `1` |

容器中的 `127.0.0.1` 是容器本身。代理地址需要能从容器访问，例如 Docker Desktop 上的 `http://host.docker.internal:7890`（端口以实际配置为准）。支持 HTTP / HTTPS 代理，不直接支持 SOCKS。程序不会修改系统代理或关闭证书校验。

## 监听与历史

- 在「带单员」添加监听对象。各带单员独立轮询，所有实时订单请求共享至少 2 秒的请求间隔，资金划转单独采集。Binance 网页接口可能延迟、限流或变更。
- 点击「更新历史」后，暂停所有带单员的实时订单轮询和资金划转查询，等待已开始的查询结束再回填。任意两次历史分页请求至少间隔 5 秒。前三次失败的本地退避为 3、5、10 秒，重试仍受分页间隔和共享冷却约束。所有回填任务结束后恢复实时订单轮询和资金划转查询。服务重启后需要重新发起历史更新。
- 历史回填用于估算带单员持仓，不触发跟单或通知。暂停期间的新成交可能错过跟单时效，恢复后仍按原来的 3 分钟窗口处理。
- Binance 限流（含业务码 `11012005`）会触发网页接口的共享冷却，时长优先采用 `Retry-After`。历史回填遇到 `11012005` 且无有效标头时，共享冷却为 3 秒。

## 自动跟单

在「跟单账户」添加合约 API 账号，进入账户「配置」关联带单员、设置倍数并开启跟单。支持 HMAC API Key 和 U 本位 USDT 合约，API 密钥存放在 SQLite。市价开仓按双方账户余额和跟单倍数换算数量，平仓按带单员减仓比例处理该关联的持仓归属。开关、价格偏离、保证金和交易所规则均会影响任务是否执行。

- 关闭跟单会取消未执行任务。对于提交结果未知的订单，系统只按原客户端订单号核对。页面「待确认」或风控告警需要核对 Binance 实际订单及持仓。
- API 异常或持仓对账超配可触发自动暂停，解除风险暂停后需手动开启跟单。平仓归属不足或虚拟仓位无法可信重放时会提示人工核对。
- 人工修改持仓后，可用 `POST /api/copy-position` 修正本地归属。该关联存在待执行或待确认任务时拒绝修正。

## 通知与排查

- 在「通知与设置」配置 Telegram Bot Token 和 Chat ID，或 Bark 服务地址和 Device Key。可按渠道测试发送和选择最低告警级别。
- 遇到 HTTP 451 或合约网络错误，在「通知与设置 → 合约网络」测试容器是否能访问 Binance。
- 使用 `GET /healthz` 检查进程。`GET /metrics` 提供 Prometheus 指标，部署时应限制访问。
- 应用日志在 `/data/logs`，容器启动失败可查 `docker compose logs order-monitor`。近期应用日志可用下方命令查看，跟单任务可按 `task=<ID>` 定位。

```sh
docker compose exec -T order-monitor sh -c 'cat /data/logs/monitor-*.log | tail -n 100'
```

## 从 Python 版迁移

可以直接让 Go 版打开旧数据库，启动时会自动做增量迁移：

- 表结构只新增表和列（`virtual_trust`、`copy_tasks.reconcile_attempts` 等），不删除旧数据；
- `leader_history` 按当前身份规则重建，`records` 中的订单会导入 `go_fill_baselines`，已见过的成交不会重复跟单；
- 旧 `copy_tasks` 中 `pending/submitted` 的任务会继续处理，`submitted` 仍按原订单号对账，不会重发；
- 旧绑定的虚拟仓位会标记为不可信；带单历史回填完成后，重新关闭再开启跟单即可重算；
- **迁移前请先处理完旧版本里的手动平仓**。Go 版不再运行手动平仓流程，未完成的 `manual_closes` 会显示在页面并继续占用预留数量/阻止更换密钥，只能人工处理。

迁移前建议停掉旧进程并备份整个数据库（含 `-wal`/`-shm`）。新表和列对回滚是增量的，但 `leader_history` 重建和基线导入不可逆，回滚前请用备份。

## 数据与备份

首次启动会自动建库建表，首次同步只取最近 5 条作为基线，之后按已保存记录增量拉取。无需提前导入数据或 SQL。

数据位于 Docker 命名卷 `monitor-data`。容器入口会修正 `/data` 目录及 SQLite 文件的所有者，然后降权为 UID/GID `10001` 运行服务；也支持 `./data:/data` 绑定挂载。若自行覆盖容器 `user`、使用只读挂载或不允许 chown 的网络文件系统，需要预先保证目录及文件对 `10001` 可写。不要删除数据卷来解决升级问题，否则会丢失增量同步位置。

停止容器后备份整个卷，或使用 SQLite 在线备份 API；不要在写入过程中只复制主 `.db` 文件而忽略 WAL。当前没有自动清理历史，部署时注意磁盘空间。只运行一个应用实例，不共享数据库给多个副本。

## 验证

```sh
go test ./...
go vet ./...
node --check internal/web/static/app.js
```
