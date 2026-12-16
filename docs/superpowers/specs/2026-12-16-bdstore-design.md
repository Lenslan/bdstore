# `bdstore` 设计文档 — 基于百度网盘 (CloudDrive2) + Tailscale 的内容寻址文件数据库

- **日期**：2026-12-16
- **目标**：在运行于 Alpine Linux 且通过 CloudDrive2 挂载百度网盘的主机上，提供一套基于 SHA-256 内容寻址的永久直链文件存储服务与本地 CLI 工具。所有真实数据与元数据以自描述格式存储在百度网盘中，确保只要百度网盘目录存在，历史直链即可在任意主机上零数据丢失地永久访问。

---

## 1. 总体架构

`bdstore` 为单个 Rust 二进制（单一 crate），同时承担**服务端**与**本地客户端 CLI** 两种角色：

```text
+-----------------------------------+           Tailscale 内网            +-----------------------------------------------+
| 本地主机 (Windows / macOS / Linux) | ─────────────────────────────────► | Alpine 主机                                   |
|  - 浏览器访问 Web UI (GET /)       |      HTTP (流式上传 / 直链下载)      |  bdstore serve                                |
|  - 本地 CLI (bdstore put/get/...) |                                     |   ├─ 本地盘 <data_dir>/                       |
|  - 外部工具 (Markdown/curl/PicGo) |                                     |   │   ├─ staging/    (流式上传暂存+SHA256)    |
+-----------------------------------+                                     |   │   └─ index.db    (可重建 SQLite 索引)     |
                                                                          |   └─ CloudDrive2 FUSE <storage_dir>/        |
                                                                          |       ├─ .bdstore-format (防掉挂载标记)      |
                                                                          |       └─ objects/ab/cd/<hash>.blob          |
                                                                          |                         <hash>.meta.json    |
                                                                          +-----------------------------------------------+
```

### 核心设计原则
1. **网盘是唯一真相源（Single Source of Truth）**：所有文件内容（`.blob`）和元数据（`.meta.json`）均自描述地存放在百度网盘挂载目录中；Alpine 本地 SQLite 仅作查询加速缓存，可随时删除并无损重建。
2. **直链读取零数据库依赖**：`GET /f/{sha256}` 通过哈希分片路径 O(1) 定位网盘文件，即使在全新机器上刚启动、索引尚未重建完成，所有历史直链均可第 0 秒立即可用。
3. **规避 CloudDrive2 FUSE 陷阱**：不在 FUSE 挂载点上运行 SQLite、不做随机写；上传先流式落盘到 Alpine 本地 `staging/` 计算完整 SHA-256，确认去重与挂载状态后再顺序写入网盘并通过同目录 `rename` 原子生效。
4. **全程流式、低内存占用**：上传与下载均按块流式传输，内存占用与文件体积解耦，同时支持中小文件与 GB 级大文件。

---

## 2. 模块划分

```text
src/
├── main.rs          # CLI 入口（clap 子命令分发）
├── config.rs        # 服务端参数 + 客户端配置文件 (~/.config/bdstore/config.toml 或平台默认配置目录)
├── error.rs         # 统一错误类型与 HTTP JSON 错误映射
├── storage.rs       # CAS 存储引擎（挂载校验、分片路径、暂存+哈希、去重落盘、读取、删除、目录扫描）
├── index.rs         # Alpine 本地 SQLite 索引（建表、CRUD、关键词搜索、批量重建）
├── server/
│   ├── mod.rs       # Axum 应用装配、AppState、Bearer Token 鉴权中间件、公开 URL 拼接
│   ├── files.rs     # 直链处理（GET/HEAD /f/:hash 与 /f/:hash/:filename、Range、ETag、304）
│   ├── api.rs       # 管理与上传 API（multipart/raw 上传、列表、详情、删除、reindex、status、healthz）
│   └── ui.rs        # 内嵌单页 Web UI（编译期 include_str! 打包）
└── client.rs        # 本地 CLI HTTP 客户端（reqwest 流式上传/下载、进度条、可选剪贴板复制）
```

每个模块对外暴露清晰的边界：
- `storage::CasStorage` 只关心文件系统与哈希寻址，不依赖 HTTP 或 SQLite，可独立单测。
- `index::FileIndex` 只关心 SQLite 索引维护与查询，不依赖 HTTP 或网盘 FUSE，可独立单测。
- `server` 组合 `CasStorage` 与 `FileIndex`，负责 HTTP 协议、流式传输、Range 和鉴权。
- `client` 仅通过公开 HTTP API 与服务端通信。

---

## 3. 存储布局与数据格式

### 3.1 百度网盘挂载目录（`--storage-dir`，例如 `/mnt/baidu/bdstore`）

```text
<storage_dir>/
├── .bdstore-format
└── objects/
    └── <h[0..2]>/
        └── <h[2..4]>/
            ├── <sha256>.blob
            └── <sha256>.meta.json
```

- **`.bdstore-format`**：防止 CloudDrive2 意外掉挂载后服务往 Alpine 本地空挂载目录误写数据。
  ```json
  {
    "version": 1,
    "created_at": "2026-12-16T00:00:00Z"
  }
  ```
  - 首次使用需带 `--init` 参数启动：若 `.bdstore-format` 不存在则创建 `<storage_dir>/objects` 与 `.bdstore-format`；若已存在则直接复用。
  - 正常运行不带 `--init` 时：若启动瞬间 `.bdstore-format` 尚未出现（例如 Alpine 开机时 CloudDrive2 晚几秒完成挂载），服务打印告警日志但仍正常启动监听；在 `.bdstore-format` 缺失期间，`/healthz` 与所有写入/删除/重建索引接口均返回 `503 Service Unavailable`，待挂载恢复后自动恢复正常，无需重启服务。
- **`<sha256>.blob`**：不可变原始文件字节，命名严格为 64 位小写十六进制 SHA-256。
- **`<sha256>.meta.json`**：
  ```json
  {
    "hash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "filename": "architecture.png",
    "size": 142857,
    "mime": "image/png",
    "created_at": "2026-12-16T12:00:00Z"
  }
  ```
- **文件名清洗规则**：上传时去除路径分隔符（`/`、`\`）、控制字符和 `\0`，去除首尾空白；若清洗后为空则兜底为 `<hash前12位>.bin`。MIME 优先通过 `mime_guess::from_path` 根据扩展名推断，未知时兜底 `application/octet-stream`。

### 3.2 Alpine 本地工作目录（`--data-dir`，例如 `/var/lib/bdstore`）

```text
<data_dir>/
├── staging/         # 流式上传暂存目录 (<uuid>.tmp)，服务启动时自动清空残留
└── index.db         # 本地 SQLite 索引（rusqlite bundled 静态链接）
```

SQLite 表结构：
```sql
CREATE TABLE IF NOT EXISTS files (
    hash       TEXT PRIMARY KEY,
    filename   TEXT NOT NULL,
    size       INTEGER NOT NULL,
    mime       TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_files_created_at ON files(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_files_filename   ON files(filename);
```

---

## 4. HTTP 接口规范

### 4.1 永久直链接口（免鉴权）

| 方法与路径 | 说明 |
|---|---|
| `GET /f/{hash}` | 通过 64 位小写十六进制 SHA-256 读取文件 |
| `GET /f/{hash}/{filename}` | 带原始文件名的友好直链；底层仅按 `{hash}` 定位，忽略路径后缀是否与原名一致 |
| `HEAD /f/{hash}` / `HEAD /f/{hash}/{filename}` | 返回文件大小、ETag、Content-Type，不发送正文 |

直链响应行为：
- **输入校验**：`{hash}` 必须严格匹配 `^[0-9a-f]{64}$`，否则直接返回 `400 Bad Request`（杜绝路径穿越）。
- **缓存与条件请求**：
  - 响应携带 `ETag: "<hash>"` 与 `Cache-Control: public, max-age=31536000, immutable`。
  - 若请求头 `If-None-Match` 匹配 `"<hash>"`（含弱比较或逗号分隔列表）且 `.blob` 存在，直接返回 `304 Not Modified`。
- **预览与下载**：
  - 默认 `Content-Disposition: inline; filename="<ascii_fallback>"; filename*=UTF-8''<percent_encoded>`。
  - 带查询参数 `?download=1` 时转为 `attachment`。
- **元数据获取回退链**：优先查本地 SQLite -> 未命中则读网盘 `<hash>.meta.json` -> 仍不存在则使用默认 `application/octet-stream` 与 `<hash>` 文件名。
- **HTTP Range 支持**：
  - 响应携带 `Accept-Ranges: bytes`。
  - 支持标准单区间 `bytes=START-END`、`bytes=START-`、`bytes=-SUFFIX`，使用 `seek + take` 流式返回 `206 Partial Content` 和 `Content-Range: bytes start-end/total`。
  - 多区间请求回退为完整 `200 OK`；越界或非法区间返回 `416 Range Not Satisfiable`（带 `Content-Range: bytes */total`）。

### 4.2 管理与上传 API（配置 `--token` 时需 `Authorization: Bearer <token>`）

| 方法与路径 | 说明 |
|---|---|
| `POST /api/files` | `multipart/form-data` 流式上传（字段名 `file`） |
| `PUT /api/files/raw` | 原始二进制流上传，文件名通过 `X-Filename` 请求头（UTF-8 URL 编码）传递 |
| `GET /api/files?q=&limit=50&offset=0` | 分页列出与按文件名/哈希前缀搜索（`limit` 上限 200） |
| `GET /api/files/{hash}` | 查询单个文件元数据与直链 |
| `DELETE /api/files/{hash}` | 删除网盘 `.blob`、`.meta.json` 及本地索引记录 |
| `POST /api/reindex` | 触发后台全量扫描网盘重建本地索引（已在运行则返回 `already_running`） |
| `GET /api/status` | 返回挂载状态、重建索引状态、已索引文件总数与总字节数 |

### 4.3 公开辅助端点（免鉴权）

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 内嵌单页 Web UI |
| `GET /healthz` | 校验 `.bdstore-format` 存在性；正常返回 `200 OK`，掉挂载返回 `503 Service Unavailable` |

### 4.4 上传响应与错误格式

上传成功（新建 `201 Created` / 去重命中 `200 OK`）：
```json
{
  "hash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  "filename": "architecture.png",
  "size": 142857,
  "mime": "image/png",
  "created_at": "2026-12-16T12:00:00Z",
  "deduplicated": false,
  "url": "http://alpine:8080/f/9f86d081.../architecture.png",
  "short_url": "http://alpine:8080/f/9f86d081..."
}
```
> URL 前缀优先级：`--public-url` 配置项 > 请求 `Host`（结合 `X-Forwarded-Proto` 或默认 `http`）。

统一错误响应体：
```json
{
  "error": "mount_unavailable",
  "message": "Storage mount marker .bdstore-format is missing"
}
```

---

## 5. 核心数据流与并发容错

### 5.1 流式上传与去重落盘
1. 生成 `staging/<uuid>.tmp`，并绑定 RAII 清理守卫（任意路径提前返回或客户端断连时自动删除该临时文件）。
2. 流式读取请求体分块写入 `staging/<uuid>.tmp`，同步更新 `sha2::Sha256` 哈希器并累计字节数；若配置了 `--max-upload-bytes` 且超出，立即中止并返回 `413 Payload Too Large`。
3. 写入完成并 `flush` 后得到最终 `sha256`。
4. 获取按 `sha256` 分片的异步互斥锁（`Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>`，无内存泄漏），串行化对同一哈希的并发写/删操作。
5. 再次检查 `.bdstore-format` 是否存在；缺失返回 `503`。
6. 检查网盘 `objects/ab/cd/<hash>.blob` 是否存在：
   - **已存在（去重）**：读取已有 `.meta.json`（若缺失则按本次上传信息补写 `.meta.json`），确保 SQLite 存在该记录，清理本地暂存文件，返回 `200 OK` + `deduplicated: true`。
   - **不存在（新文件）**：
     1. 创建分片目录 `objects/ab/cd/`。
     2. 流式拷贝本地暂存文件到同目录临时文件 `<hash>.blob.part-<uuid>`，执行 `sync_all()`，再 `rename` 为 `<hash>.blob`（拷贝或重命名失败时清理 `.part-*` 文件）。
     3. 以同样 `.part-<uuid>` -> `sync_all()` -> `rename` 方式写入 `<hash>.meta.json`。
     4. 插入/更新 Alpine 本地 SQLite 索引。
     5. 清理本地暂存文件，返回 `201 Created` + `deduplicated: false`。

### 5.2 启动初始化与后台索引重建
- 服务启动时自动清空 `<data_dir>/staging/` 中的遗留 `.tmp` 文件。
- 打开 `<data_dir>/index.db` 并初始化表结构。
- 若索引为空（例如全新主机首次挂载已有网盘数据），服务**立即启动 HTTP 监听**（所有直链瞬间可用），同时在后台启动一次异步重建任务：
  - 遍历 `objects/<2hex>/<2hex>/` 下的 `.meta.json` 与 `.blob` 文件；
  - 有 `.meta.json` 则直接入库，仅有孤立 `.blob` 则用文件大小与默认元信息入库；
  - 全量重建完成后，清理本地 SQLite 中在网盘已不存在的陈旧记录；
  - 单飞控制（`AtomicBool`），防止并发重复扫描。

---

## 6. Web UI 与本地 CLI 设计

### 6.1 内嵌单页 Web UI（`GET /`）
- 单文件原生 HTML/CSS/JS，经 `include_str!` 编译进二进制，零外部 CDN 依赖（Tailscale 内网离线可用）。
- 核心交互：
  - 拖拽区域 + 文件选择按钮 + `Ctrl+V` 剪贴板图片直接粘贴上传；
  - 使用 `XMLHttpRequest` 上传 `POST /api/files` 展示实时上传百分比进度条；
  - 上传成功区展示直链、一键复制直链、一键复制 Markdown 链接；
  - 文件列表区支持关键词实时搜索、分页加载、新标签页预览、下载（`?download=1`）、复制链接、二次确认删除；
  - 右上角支持设置/清除 `API Token`（保存在 `localStorage`），当 API 返回 `401` 时主动提示填写。

### 6.2 本地 CLI 子命令

```text
# 服务端（运行在 Alpine）
bdstore serve \
  --listen 0.0.0.0:8080 \
  --storage-dir /mnt/baidu/bdstore \
  --data-dir /var/lib/bdstore \
  --public-url http://alpine:8080 \
  --token <可选> \
  [--init] \
  [--max-upload-bytes <可选>]

# 客户端（运行在本地主机）
bdstore config --server http://alpine:8080 [--token <可选>]
bdstore config --show
bdstore put <文件路径> [--name <覆盖文件名>] [--copy] [--short]
bdstore get <hash或直链URL> [-o <输出路径>]
bdstore ls [搜索关键词] [--limit 50] [--offset 0]
bdstore rm <hash>
bdstore reindex
```

- CLI 客户端配置读取优先级：命令行参数 (`--server` / `--token`) > 环境变量 (`BDSTORE_URL` / `BDSTORE_TOKEN`) > 本地配置文件 (`config.toml`)。
- `put` 命令使用 `PUT /api/files/raw` 流式上传并展示进度条，成功时默认输出永久直链；`--copy` 在 Windows / macOS（开启默认 `clipboard` feature）直接写入系统剪贴板，在无头 Alpine musl 构建中可通过 `--no-default-features` 剥离剪贴板依赖，保持纯静态无 X11/Wayland 依赖。

---

## 7. 技术选型与部署配套

- **核心依赖**：
  - `axum`（含 `multipart`）、`tokio`、`tokio-util`（`ReaderStream` 流式响应）、`tower-http`（`trace`、`cors`）
  - `rusqlite`（`bundled` 特性，静态内置 SQLite）
  - `sha2`、`hex`、`uuid`、`chrono`、`mime_guess`、`percent-encoding`
  - `serde`、`serde_json`、`toml`、`dirs`
  - `clap`、`reqwest`（`rustls-tls`、`stream`，零 OpenSSL 依赖）、`indicatif`
  - `arboard`（作为可选 `clipboard` feature，默认在非 musl 桌面环境启用）
- **部署产物**：
  - 多阶段 `Dockerfile`（基于 `rust:alpine` 构建全静态二进制，最终运行镜像仅 `alpine:latest` + 单二进制，体积约十余 MB）。
  - `deploy/openrc/bdstore`（Alpine 原生 OpenRC 后台服务脚本示例）。
  - `README.md`（本地 Windows 编译使用 + Alpine 部署 + CloudDrive2 挂载联动说明）。

---

## 8. 测试策略

1. **单元测试**：
   - `storage`：64 位 hex 校验（拦截 `../`、大写、长度不对）、分片路径生成、文件名清洗、挂载标记校验。
   - `files`：HTTP `Range` 头解析（完整区间、开区间、后缀区间、非法区间、越界区间）与 `If-None-Match` 解析。
   - `index`：SQLite 插入、搜索、分页、删除与陈旧记录清理。
2. **端到端集成测试**（基于 `tempfile::TempDir` 模拟“网盘挂载目录 + Alpine 本地盘”，直接拉起内存/随机端口 Axum 服务）：
   - `POST /api/files`（multipart）与 `PUT /api/files/raw`（raw 流）上传，校验返回字段与网盘实际文件字节一致；
   - 相同内容二次上传验证 `deduplicated: true` 且网盘不重复写入；
   - `/f/{hash}` 与 `/f/{hash}/{filename}` 正常读取、`?download=1` 响应头、`HEAD`、`Range`（`206`/`416`）、`If-None-Match`（`304`）；
   - 开启 `API_TOKEN` 后验证管理接口鉴权拦截（`401`）与直链 `/f/...` 依然免鉴权可读；
   - **容灾恢复测试**：删除本地 `index.db` 后重建服务实例，验证直链立即可读（回退 `.meta.json`）且 `reindex` 后列表查询完全恢复；
   - **掉挂载保护测试**：移除 `.bdstore-format` 后验证 `/healthz` 返回 `503` 且上传返回 `503`、不产生脏文件；
   - 删除文件后验证网盘文件与索引同步移除、再次访问直链返回 `404`。
