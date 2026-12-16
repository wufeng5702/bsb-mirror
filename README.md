# BSB Mirror

用 Go 实现的 B 站视频分段跳过 API 镜像与独立节点。只依赖标准库和纯 Go 的 SQLite 驱动
（`modernc.org/sqlite`），**不需要 CGO**，编译结果是单个静态二进制。

本仓库不内建任何第三方上游地址。所有上游都由部署者通过环境变量指定；留空时以纯本地模式运行。

---

## 特性

- **零 CGO**：`CGO_ENABLED=0` 即可构建，可交叉编译到 Linux `amd64` / `arm64`。
- **按需回源 + 本地 SQLite 缓存**：默认不会扫描 65,536 个前缀；`local-first` 模式下另有后台 SWR。
- **上游不可用时自动降级**：熔断器打开后由本地 SQLite 继续提供查询。
- **离线写入**：上游离线时，提交和投票写入本地库并立即生效（可关闭）。
- **单文件 dump 同步**：对 `database.zip` 使用 `If-None-Match` / `If-Modified-Since` 条件请求。
- **离线灌库**：直接导入官方 `database.zip` 或 `sponsorTimes.csv` / `lockCategories.csv` 目录。
- **数据库兼容**：表结构和 `meta` 键与旧 Node 部署一致，可复用旧的 `data/bsb-mirror.sqlite`。

---

## 构建与运行

需要 Go 1.27+：

```bash
go build -o bsb-mirror ./cmd/bsb-mirror

# 纯本地模式
./bsb-mirror serve

# 对接上游
UPSTREAM_PRIMARY=https://your-upstream.example.com ./bsb-mirror serve
```

单个二进制包含三个子命令：

```bash
bsb-mirror serve                  # HTTP API（默认）
bsb-mirror sync --once            # 同步一轮（dump 或指定前缀范围）
bsb-mirror import database.zip    # 离线灌库
bsb-mirror version
```

`version` 会带上构建时注入的 commit：release 二进制输出如 `vX.Y.Z (1a2b3c4d5e6f)`；
本地构建默认是 `dev (unknown)`。

常用同步方式：

```bash
# 单文件 dump：每次只发一个条件请求，304 时不做任何事
bsb-mirror sync --dump-url https://example.com/database.zip

# 指定前缀范围（避免全库扫描）
bsb-mirror sync --upstream https://upstream.example.com --start 0000 --end 00ff

# 明确允许全库 65,536 前缀扫描
bsb-mirror sync --upstream https://upstream.example.com --full-crawl
```

不带 `--start/--end`、也不带 `--full-crawl` 时，CLI 会拒绝隐式全库扫描。

---

## 配置

所有配置都可以放在 `config.env` 中，由安装脚本加载；直接运行时读同名环境变量。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `HOST` | `::` | 监听地址；`::` 同时接受 IPv6 和 IPv4，主机无 IPv6 时自动退回 `0.0.0.0` |
| `PORT` | `9867` | HTTP 端口 |
| `DATA_DIR` | `./data` | 数据目录 |
| `DB_PATH` | `$DATA_DIR/bsb-mirror.sqlite` | SQLite 路径 |
| `LOG_LEVEL` | `info` | `error`、`warn`、`info`、`debug`、`silent` |
| `UPSTREAM_PRIMARY` | `""` | 上游地址；留空为纯本地模式 |
| `UPSTREAM_TIMEOUT_MS` | `5000` | 上游请求超时 |
| `SERVE_STRATEGY` | `upstream-first` | `upstream-first` 或 `local-first` |
| `CACHE_TTL_SEC` | `300` | 前缀快照后台刷新间隔 |
| `KV_TTL_SEC` | `300` | 统计类端点缓存刷新间隔 |
| `KV_MAX_ENTRIES` | `5000` | 带查询参数的统计缓存每个路径的上限 |
| `KV_MAX_ENTRIES_CONTENT_LABELS` | `50000` | `/api/contentLabels` 的每路径上限 |
| `SURVIVAL_WRITES` | `true` | 上游离线时是否允许本地提交/投票 |
| `SYNC_MODE` | 有 dump URL 时为 `dump`，否则 `on-demand` | `on-demand`、`dump`、`once`、`off` |
| `SYNC_DUMP_URL` | `""` | `database.zip` 地址 |
| `SYNC_ENABLED` | `dump`/`once` 时启用 | 后台同步开关 |
| `SYNC_RATE_PER_SEC` | `2` | 前缀同步限速 |
| `SYNC_CONCURRENCY` | `1` | 前缀同步并发（1–8） |
| `SYNC_INTERVAL_HOURS` | `24` | dump 条件检查间隔 |
| `SYNC_SUPPLEMENTARY` | `false` | 是否同步 `videoLabels`、`lockCategories`、`portVideo` |
| `MIN_FREE_DISK_MB` | `512` | 可用磁盘低于该值时暂停同步 |
| `SQLITE_CACHE_SIZE_KB` | `8000` | SQLite 页缓存上限 |
| `SQLITE_SYNCHRONOUS` | `NORMAL` | `OFF`、`NORMAL`、`FULL`、`EXTRA` |
| `SQLITE_WAL_AUTOCHECKPOINT` | `500` | WAL 自动 checkpoint 页数 |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | 等锁超时 |

---

## API

兼容端点：

- `/api/skipSegments`（`?videoID=` 与 `/:prefix`，4–32 位十六进制前缀）
- `/api/videoLabels`、`/api/lockCategories`、`/api/portVideo`
- `/api/overview`、`/api/communityStats`、`/api/leaderboard`、`/api/contentLabels`
- `/api/ready`、`/api/capabilities`、`/api/status`（含 `/api/status/uptime` 纯文本）
- `/mirror`

写入：

- `POST /api/skipSegments`
- `GET|POST /api/voteOnSponsorTime`
- `GET|POST /api/viewedVideoSponsorTime`

上游在线时写请求优先转发；离线且 `SURVIVAL_WRITES=true` 时写入本地 SQLite。
本地写入不会回推上游。

响应头中的 `X-BSB-Data-Source` 表示数据来源：`upstream-live`、`upstream-304`、
`local-sqlite`、`local-kv-fallback`、`local-survival` 等。

---

## 部署

### Docker Compose

```bash
cp compose.yaml.example compose.yaml
cp compose.env.example .env
mkdir -p data import
docker compose up -d

# 离线灌库
docker compose run --rm bsb-mirror import /import/database.zip
```

镜像为 `ghcr.io/wufeng5702/bsb-mirror:latest`，公开可匿名拉取，支持 `amd64` / `arm64`。
Compose 不映射宿主机端口，而是加入共享 bridge 网络，通过容器 IP 访问，例如
`http://172.16.45.2:9867`。

`./data` 必须可被 `.env` 中的 `PUID` / `PGID`（默认 `1000:1000`）写入。
`UPSTREAM_PRIMARY` 可以留空：服务会以纯本地模式启动，只读本地 SQLite，适合离线灌库或独立节点。

挂载的是 SQLite 所在目录（`/data`），不要只挂载 `.sqlite` 文件：WAL 模式会在数据库旁
生成 `-wal` / `-shm`，只挂文件会让这些文件留在容器临时层，容器删除时可能丢数据。

自行构建镜像时，可通过 `GOPROXY` / `GOSUMDB` 指定 Go 模块镜像源（默认官方源）：

```bash
docker build \
  --build-arg GOPROXY=https://goproxy.cn,direct \
  --build-arg GOSUMDB=sum.golang.google.cn \
  -t bsb-mirror .
```

版本信息可用 `VERSION` / `COMMIT` 构建参数注入。校验库优先用镜像
`sum.golang.google.cn`；只有代理完全无法访问校验库时才用 `GOSUMDB=off`。

### 安装脚本（Linux）

```bash
curl -fsSL https://raw.githubusercontent.com/wufeng5702/bsb-mirror/main/install.sh | sh
```

脚本会自动识别 systemd / OpenRC / 无 init 容器，并安装 `bsb-mirrorctl`：

```bash
bsb-mirrorctl status
bsb-mirrorctl logs
bsb-mirrorctl start | stop | restart
bsb-mirrorctl sync --once
bsb-mirrorctl import /path/database.zip
bsb-mirrorctl update
bsb-mirrorctl uninstall
```

安装脚本只从 GitHub Releases 下载预编译二进制，并用 `checksums.txt` 校验 SHA-256；
不会在目标机执行 `go build`。也可以用 `BSB_BINARY=/path/to/bsb-mirror` 安装本地二进制，
或通过 `BSB_BINARY_URL` 指向其他镜像。

发布新版本只需推送 `v*` tag，Release workflow 会自动构建 `linux-amd64` / `linux-arm64`
并上传二进制与校验文件；Docker Image workflow 同时发布 `ghcr.io/wufeng5702/bsb-mirror:vX.Y.Z`
和 `latest`。普通 commit 不生成镜像，`latest` 始终对应最新的 `v*` tag。

---

## 目录结构

```text
bsb-mirror/
├── cmd/bsb-mirror/          # CLI：serve / sync / import
├── internal/
│   ├── api/                 # HTTP 路由、SWR、熔断器、本地写入
│   ├── importer/            # CSV / ZIP 流式导入
│   ├── store/               # SQLite 持久层（纯 Go 驱动）
│   └── syncer/              # dump 条件同步、前缀同步、限速与断点
├── Dockerfile               # 多阶段构建，CGO_ENABLED=0
├── LICENSE                  # MIT
├── install.sh               # Linux 安装脚本（从 Releases 下载）
├── compose.yaml.example
├── compose.env.example
├── .github/workflows/       # CI、Release 与 Docker Image
├── go.mod
└── go.sum
```

---

## 测试

```bash
go test ./...
```

测试覆盖：SQLite 快照与 KV 清理、CSV/ZIP 导入、ETag 304 前缀同步、dump 条件同步、
独立模式、在线回源、缓存过滤、上游宕机后的本地降级、投票隐藏、启动时 KV 清理等。

---

## 从旧 Node 部署迁移

- SQLite 表结构与 `meta` 键保持不变，旧的 `data/bsb-mirror.sqlite` 可直接使用。
- 环境变量保持兼容；`NODE_*` 变量不再需要。
- 旧的 `server.mjs` / `sync.mjs` / `import-csv.mjs` 对应为 `bsb-mirror serve|sync|import`。
- 旧的 `bsb-mirrorctl` 命令保持不变（`sync`、`import` 等）。

---

## License

MIT
