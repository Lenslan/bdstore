# bdstore

基于 **CloudDrive2 / 百度网盘 FUSE 挂载** 与 **Alpine Linux** 的轻量级内容寻址永久文件库（单二进制，内置 HTTP 服务端、Web UI 与本地 CLI 客户端）。

上传任意文件即可获得基于 SHA-256 的永久直链，自动去重，支持断点续传（`Range`）、`ETag` 强缓存、内嵌 Web 拖拽/粘贴上传，以及 Windows/macOS/Linux 命令行一键上传复制链接。

---

## 项目简介与架构

```text
本地电脑 (CLI / Web 浏览器 / curl)
        │  HTTP (Tailscale / 内网 / 反向代理)
        ▼
┌───────────────────────────────────────────┐
│  Alpine 主机：bdstore serve               │
│  ├─ 本地数据目录 (--data-dir, 如 /var/lib/bdstore)
│  │   ├─ staging/     上传流式暂存与 SHA-256 计算
│  │   └─ index.db     SQLite 列表/搜索索引（随时可重建）
│  └─ 网盘存储目录 (--storage-dir, 如 /mnt/baidu/bdstore)
│      ├─ .bdstore-format          防掉挂载哨兵文件
│      └─ objects/ab/cd/
│          ├─ <sha256>.blob        不可变内容实体
│          └─ <sha256>.meta.json   元数据（文件名/大小/MIME/时间）
└───────────────────────────────────────────┘
        │  CloudDrive2 FUSE 挂载
        ▼
   百度网盘（唯一真相源）
```

核心设计特性：

- **百度网盘作为唯一真相源**：所有文件实体按 SHA-256 哈希前四位两级分片存储于 `objects/ab/cd/<hash>.blob`，并在同目录写入 `<hash>.meta.json`，相同内容自动去重。
- **本地零不可替代状态**：Alpine 本地 `--data-dir` 仅存放上传临时目录 `staging/` 与用于列表搜索分页的 SQLite `index.db`。即使删库重装也不丢失任何文件。
- **`.bdstore-format` 防掉挂载保护**：首次使用 `--init` 在网盘存储目录写入 `.bdstore-format` 哨兵标记。若 CloudDrive2 FUSE 意外掉挂载导致目录变空，所有写入与 `/healthz` 自动返回 `503 Service Unavailable`，防止把文件误写进本地根分区磁盘。

---

## 快速开始

### 1. Alpine 服务端部署

#### 方式 A：Docker 构建与运行（推荐）

在仓库根目录构建多阶段 Alpine 镜像（自动启用 `--no-default-features` 剔除桌面剪贴板依赖）：

```sh
docker build -t bdstore:latest .
```

**挂载原则（防止 `bdstore` 先启动把 CloudDrive2 挂载目录弄成非空）**：

`bdstore` 不需要关心网盘内部结构，只需要直接绑定 **CloudDrive2 挂载到宿主机的那个目录**（记为 `<宿主机挂载目录>`，即 CloudDrive2 `-v <宿主机挂载目录>:/CloudNAS:shared` 冒号左侧的路径）到容器内的 `/mnt/baidu`：

- `bdstore` 容器默认数据目录为 `/mnt/baidu/bdstore`（对应宿主机 `<宿主机挂载目录>/bdstore`）；如果你的实际目录在 `<宿主机挂载目录>` 下有不同名称，按需通过 `-e BDSTORE_STORAGE_DIR="/mnt/baidu/<子目录>"` 指定即可。

> **关键注意事项（CloudDrive2 + Docker）**：
> 1. **不要直接用 `-v <宿主机挂载目录>/bdstore:/mnt/baidu:rslave` 挂载子目录**。宿主机重启时若 `bdstore` 早于 CloudDrive2 启动，`-v` 会自动在宿主机上 `mkdir -p` 创建出 `bdstore` 子目录，导致 CloudDrive2 挂载点非空而启动失败。
> 2. **改为挂载已存在的 `<宿主机挂载目录>` 本身**，并用 `--mount type=bind,...,bind-propagation=rslave`（禁止 Docker 自动建宿主机目录，并确保 CloudDrive2 挂载后的 FUSE 自动传播进容器；Alpine 宿主机需确保该宿主机目录支持 `rshared` 传播）。
> 3. **日常常驻容器绝不要带 `--init`**；不带 `--init` 启动时，`bdstore` 找不到 `.bdstore-format` 只会返回 `503` 并等待挂载就绪，不会写入任何文件或目录。

**1) 首次一次性初始化 `.bdstore-format` 哨兵文件**

确认 CloudDrive2 已正常挂载后，用 `--rm -it` 临时运行一次 `serve --init`（看到 `bdstore listening` 后按 `Ctrl+C` 退出，临时容器会自动删除）：

```sh
docker run --rm -it \
  --mount type=bind,source=<宿主机挂载目录>,target=/mnt/baidu,bind-propagation=rslave \
  -v /var/lib/bdstore:/var/lib/bdstore \
  bdstore:latest serve --init
```

**2) 日常启动（无需 `--init`）**

```sh
docker run -d --name bdstore --restart unless-stopped \
  -p <宿主机端口>:8080 \
  --mount type=bind,source=<宿主机挂载目录>,target=/mnt/baidu,bind-propagation=rslave \
  -v /var/lib/bdstore:/var/lib/bdstore \
  -e BDSTORE_TOKEN="<custom token>" \
  -e BDSTORE_PUBLIC_URL="<文件链接的url>" \
  bdstore:latest
```

**3) Docker Compose 联合编排（让 `bdstore` 晚于 CloudDrive2 启动）**

仓库已提供模板 `deploy/docker-compose.yml`：通过给 `clouddrive` 配置检测 `.bdstore-format` 的 `healthcheck`，并让 `bdstore` 配置 `depends_on: { clouddrive: { condition: service_healthy } }`，在执行 `docker compose up -d` 时严格等待 CloudDrive2 挂载完成后再启动 `bdstore`；同时使用 `create_host_path: false` + `propagation: rslave` 挂载宿主机目录，保证**即使宿主机重启由 `dockerd` 并行恢复容器**也不会污染 CloudDrive2 挂载目录。

```sh
# 首次部署：先启动 clouddrive → 一次性初始化 → 拉起全部服务
CLOUDDRIVE_HOST_DIR=<宿主机挂载目录> \
docker compose -f deploy/docker-compose.yml up -d clouddrive

CLOUDDRIVE_HOST_DIR=<宿主机挂载目录> \
docker compose -f deploy/docker-compose.yml run --rm --no-deps bdstore serve --init

CLOUDDRIVE_HOST_DIR=<宿主机挂载目录> \
BDSTORE_TOKEN="<custom token>" \
BDSTORE_PUBLIC_URL="<文件链接的url>" \
docker compose -f deploy/docker-compose.yml up -d
```

---

#### 方式 B：原生二进制 + OpenRC 开机自启

**1) 获取 Alpine 二进制**

推荐使用 Docker 构建阶段导出静态 musl 二进制（或直接在 Alpine 3.21+ 安装 Rust 1.89+ 后执行 `cargo build --release --no-default-features`）：

```sh
docker build --target builder -t bdstore-builder .
docker create --name bdstore-tmp bdstore-builder
docker cp bdstore-tmp:/app/target/release/bdstore ./bdstore
docker rm bdstore-tmp
```

将二进制安装到 Alpine 主机：

```sh
install -m 0755 ./bdstore /usr/local/bin/bdstore
```

**2) 首次初始化存储目录**

确保 CloudDrive2 已挂载到 `/mnt/baidu` 后，执行一次 `--init` 写入 `.bdstore-format`（看到 `bdstore listening` 后按 `Ctrl+C` 退出即可）：

```sh
/usr/local/bin/bdstore serve \
  --storage-dir /mnt/baidu/bdstore \
  --data-dir /var/lib/bdstore \
  --init
```

**3) 安装 OpenRC 服务并设为开机自启**

```sh
install -m 0755 deploy/openrc/bdstore /etc/init.d/bdstore
install -m 0640 deploy/openrc/bdstore.confd /etc/conf.d/bdstore

# 按需编辑监听地址、存储路径、BDSTORE_PUBLIC_URL、BDSTORE_TOKEN 等
vi /etc/conf.d/bdstore

# 加入默认运行级别并启动
rc-update add bdstore default
rc-service bdstore start

# 查看状态与日志
rc-service bdstore status
tail -f /var/log/bdstore.log
```

---

### 2. 本地电脑（Windows / macOS / Linux）使用

#### 编译本地 CLI

本地客户端默认开启 `clipboard` 特性（支持 `--copy` 自动复制直链到系统剪贴板）：

```sh
cargo build --release
# 生成的二进制位于 target/release/bdstore（Windows 为 target\release\bdstore.exe）
```

将其放入 `PATH` 目录后即可全局使用 `bdstore`。

#### 配置与常用命令

配置默认服务端地址与可选 Token（保存在系统配置目录 `bdstore/config.toml`；优先级为 **CLI 参数 > 环境变量 `BDSTORE_URL` / `BDSTORE_TOKEN` > 配置文件**）：

```sh
# 保存配置
bdstore config --server http://<alpine-tailscale>:8080 --token <可选>

# 查看当前配置 / 清除 Token
bdstore config --show
bdstore config --clear-token
```

常用文件操作：

```sh
# 上传文件并将永久直链复制到剪贴板（stdout 仅输出 URL，便于管道组合）
bdstore put ./a.png --copy

# 自定义保存文件名 / 输出短链 (/f/<hash>)
bdstore put ./a.png --name diagram.png --short --copy

# 按 SHA-256 哈希或完整 /f/<hash> 直链下载（默认使用服务端安全文件名）
bdstore get <hash或URL>
bdstore get <hash或URL> -o ./output.png

# 列出或按关键字检索文件
bdstore ls
bdstore ls 架构图 --limit 20 --offset 0

# 删除文件（支持哈希或直链）
bdstore rm <hash或URL>

# 手动触发服务端后台重建 SQLite 索引
bdstore reindex
```

#### Web UI 访问

在浏览器中直接打开 `http://<alpine-tailscale>:8080`：

- 支持文件拖拽上传、点击选择上传、页面内 `Ctrl+V` 直接粘贴剪贴板图片上传；
- 实时上传进度条与多文件队列；
- 列表搜索与分页浏览，支持一键复制永久直链与 Markdown 图片/链接语法；
- 若服务端配置了 `--token` / `BDSTORE_TOKEN`，页面会自动提示输入 Bearer Token（保存在浏览器本地）。

#### 平台与安全注意事项

- **裸 X11 Linux 剪贴板说明**：在未运行剪贴板守护进程（如 `parcellite`、`clipit`、`copyq` 等）的纯 X11 Linux 环境下，`bdstore put --copy` 进程退出后 X11 剪贴板内容可能随之清空（X11 协议特性）。此类环境建议启用剪贴板管理器，或改用管道：`bdstore put ./a.png | xclip -selection clipboard`（Wayland 可用 `wl-copy`）。
- **浏览器访问建议开启 Token**：服务端内置宽松 CORS 策略以方便脚本与 Web 集成；只要会通过浏览器访问服务端（即使在 Tailscale 内网），强烈建议配置 `--token` / `BDSTORE_TOKEN`，防止恶意网页利用浏览器发起跨站上传或删除请求。

---

## HTTP API 与直链速查

### 永久直链（公开读取，无需 Token）

| 路径 | 说明 |
| --- | --- |
| `GET /f/{sha256}` | 按 SHA-256 读取文件（内联展示） |
| `GET /f/{sha256}/{filename}` | 带人类可读文件名的永久直链 |
| `HEAD /f/{sha256}` / `HEAD /f/{sha256}/{filename}` | 仅返回响应头（大小、MIME、ETag 等） |
| `?download=1` | 附加查询参数强制以附件形式下载（`Content-Disposition: attachment`） |

直链响应特性：

- 支持 `Range: bytes=start-end` 分片读取（返回 `206 Partial Content`，支持视频拖拽播放与断点续传）；
- 返回强 `ETag: "<sha256>"` 与 `Cache-Control: public, max-age=31536000, immutable`，配合 `If-None-Match` 返回 `304 Not Modified`；
- 附带安全响应头 `X-Content-Type-Options: nosniff` 与 `Content-Security-Policy: sandbox`，防止上传的 HTML/SVG 在同源上下文执行脚本。

### `curl` 上传示例

```sh
# 1. Multipart 表单上传（通用）
curl -F "file=@photo.png" \
  -H "Authorization: Bearer <可选Token>" \
  http://<alpine-tailscale>:8080/api/files

# 2. 原始二进制流式上传（适合超大文件，通过 X-Filename 指定文件名）
curl -X PUT --data-binary @big.zip \
  -H "X-Filename: big.zip" \
  -H "Authorization: Bearer <可选Token>" \
  http://<alpine-tailscale>:8080/api/files/raw
```

新文件上传返回 `201 Created`，命中去重返回 `200 OK`，响应 JSON 均包含 `hash`、`filename`、`size`、`mime`、`created_at`、`deduplicated`、`url` 与 `short_url`。

### 管理与健康检查接口

> 配置 `--token` / `BDSTORE_TOKEN` 后，所有 `/api/*` 接口均需携带请求头 `Authorization: Bearer <token>`；`/healthz` 始终免鉴权。

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/files` | `multipart/form-data` 上传（表单字段名 `file`） |
| `PUT /api/files/raw` | 原始请求体流式上传（通过 `X-Filename` 头指定文件名，支持 URL 编码） |
| `GET /api/files` | 分页检索文件列表（参数：`q`、`limit` 默认 50 最大 200、`offset`） |
| `GET /api/files/:hash` | 查询单个文件元数据与直链 |
| `DELETE /api/files/:hash` | 删除网盘对象与本地索引记录 |
| `POST /api/reindex` | 触发后台全量扫描网盘 `.meta.json` 并重建 SQLite 索引 |
| `GET /api/status` | 查询挂载状态、索引文件总数、总字节数与最近一次重建结果 |
| `GET /healthz` | 健康检查（挂载正常返回 `200 OK`，掉挂载返回 `503 Service Unavailable`） |

---

## 容灾迁移说明

当 Alpine 主机故障、重装系统或迁移到新机器时，无需备份本地 SQLite 数据库：

1. 在新主机挂载同一个百度网盘目录（CloudDrive2），指向原有 `--storage-dir`（目录中已包含 `.bdstore-format` 与 `objects/`）。
2. 直接启动 `bdstore serve`（无需再次传 `--init`），指向一个全新的本地 `--data-dir`。
3. **直链第 0 秒立即可用**：即使 `index.db` 尚为空，`/f/{sha256}` 与 `GET /api/files/:hash` 在索引未命中时会自动回退读取网盘 `objects/ab/cd/<hash>.blob` 与 `.meta.json`，外部已引用的永久直链零中断。
4. **后台自动重建列表索引**：服务端检测到挂载就绪且本地 `index.db` 为空时，会自动在后台扫描网盘 `.blob`/`.meta.json` 并回填索引（扫描期间新上传与删除的变更不会丢失），完成后 `GET /api/files` 与 Web UI 列表即刻恢复完整。任何时候也可执行 `bdstore reindex` 或 `POST /api/reindex` 手动同步索引。
