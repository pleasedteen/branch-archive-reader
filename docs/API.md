# LAB 归档读取服务 — HTTP 接口说明

本地服务默认监听 `http://127.0.0.1:8787`（仅回环；可用环境变量 `HOST`/`PORT` 覆盖）。所有业务接口前缀 `/api/v1`，请求/响应除内容端点外均为 JSON（UTF-8）。服务零运行时依赖，基于 Node.js 内置 `http`/`fs`/`zlib`/`crypto`。

## 1. 快速开始

```bash
npm install            # 仅安装 TypeScript/@types/node 开发依赖
npm run build          # 编译到 dist/
npm start              # node dist/server.js，数据目录默认 ./data
```

环境变量：

| 变量 | 默认 | 说明 |
|---|---|---|
| `PORT` | `8787` | 监听端口；设为 `0` 时由操作系统分配（启动日志输出实际端口） |
| `HOST` | `127.0.0.1` | 监听地址；需要局域网访问可设 `0.0.0.0`（仅限可信内网） |
| `LAB_ARCHIVE_DATA_DIR` | `<cwd>/data` | 服务保留文件的根目录 |

启动成功后 stdout 会打印一行机器可读标记：

```
LAB_ARCHIVE_READY {"port":8787,"host":"127.0.0.1","dataDir":"/workspace/data"}
```

## 2. 上传归档（流式）

### `PUT /api/v1/archives/:archiveId/archive`

请求体即 LABARC/1 字节流（见 [FORMAT.md](./FORMAT.md)）。服务**边接收边按帧解析**，每条记录完成全部校验后立即提交该版本，因此上传仍在进行时，其它 HTTP 请求可以查询已经验完的版本。

- `archiveId`：路径参数，匹配 `[A-Za-z0-9._-]{1,128}`（防止路径穿越）。
- 请求头建议 `Content-Type: application/octet-stream`；使用 `Content-Length` 或分块传输均可。
- 别名：
  - `POST /api/v1/archives/:archiveId/archive`
  - `PUT /api/v1/archives/:archiveId`（RESTful 裸路径，体同为归档流）
  - `POST /api/v1/archives?id=<archiveId>` 或请求头 `X-Archive-Id: <archiveId>`
- 上传是“一次归档流 = 一次摄取会话”；同一 `archiveId` 重复上传时，按 `versionId` 让该编号指向本次验帧得到的**新实例**（本次报告逐条反映本次结果）。**已有分支不受影响**：每个已提交版本是一个不可变 `instance`，派生版本记录其创建时的 `parentInstanceId`，读取时按实例解析——因此同名补传后，旧分支仍返回当初验过的字节与 ETag，已 `blocked` 的分支仍保留当时的损坏原因（见第 5 节）。

### 响应

归档流被完整消费后返回 `200`（即使其中部分版本损坏——上传本身成功，逐版本结果在报告里）。仅归档头级致命错误返回 `400`；客户端中途断开导致摄取中断时连接通常已关闭，已提交版本不受影响。

`200` 响应示例（字段节选）：

```json
{
  "archiveId": "replay-corrupt",
  "ok": true,
  "receivedBytes": 13374659,
  "records": [
    { "versionId": 1, "recordType": 1, "parentId": 0, "status": "readable", "restoredSize": 8388608, "verifyMs": 54 },
    { "versionId": 3, "recordType": 1, "parentId": 0, "status": "corrupt",
      "reason": "COMPRESSED_DATA_TRUNCATED", "message": "deflate stream truncated: unexpected end of file" },
    { "versionId": 4, "recordType": 2, "parentId": 3, "status": "blocked",
      "reason": "PARENT_UNREADABLE",
      "blockedBy": { "versionId": 3, "reason": "COMPRESSED_DATA_TRUNCATED" } }
  ],
  "malformed": [],
  "summary": { "receivedBytes": 13374659, "recordCount": 11, "readable": 5, "corrupt": 5, "blocked": 1, "malformed": 0, "finishedAt": 1796942600000 }
}
```

curl 示例（用参考生成器产出的归档）：

```bash
node dist/cli.js create --profile good --out /tmp/good.labarc
curl -X PUT --data-binary @/tmp/good.labarc \
  http://127.0.0.1:8787/api/v1/archives/demo-good/archive
```

> 流式说明：服务不会先把整个归档读入内存；帧按长度前缀切分，单条记录（最大为一个完整快照帧）在帧边界内处理，256 MiB 负载不会被复制成多份。

## 3. 查询归档与版本

### `GET /api/v1/archives`

列出所有保留归档及计数与逻辑字节数：

```json
{ "archives": [
  { "id": "demo-good", "label": "...", "createdAt": 1796..., "updatedAt": 1796...,
    "uploads": 1, "versions": 25, "readable": 25, "corrupt": 0, "blocked": 0,
    "logicalBytes": 268971094 } ] }
```

### `GET /api/v1/archives/:archiveId`

返回 `{ "archive": <archive.json>, "versions": [<VersionMeta>, ...] }`，版本按 `versionId` 升序。`VersionMeta` 含 `status`、`reason`、`message`、`blockedBy`、`restoredSize`、`codec`、`contentCrc32`、`opsCount`、`createdAt` 等。

### `GET /api/v1/archives/:archiveId/versions/:versionId`

返回 `{ "version": <VersionMeta>, "rootCause": <null | {versionId,reason,status}> }`。

- `status=readable`：可读取内容。
- `status=corrupt`：版本自身损坏，`reason` 为第 5 节原因码。
- `status=blocked`：父链不可读；`blockedBy` 是直接父版本，`rootCause` 沿链解析到最初的损坏祖先（例如 `{versionId:3, reason:"COMPRESSED_DATA_TRUNCATED", status:"corrupt"}`）。

不存在的归档/版本返回 `404 {error:{code:"ARCHIVE_NOT_FOUND"|"VERSION_NOT_FOUND",...}}`。

### `GET /api/v1/archives/:archiveId/storage`

统计服务为该归档保留的**所有文件逻辑长度之和**（`stat.size`，即表观字节数，非磁盘块占用）：

```json
{ "archiveId": "replay-good", "logicalBytes": 268991007, "logicalMebibytes": 256.531,
  "fileCount": 76, "files": [ { "path": "blobs/64333548783170ab....bin", "size": 268435456 }, ... ] }
```

### `DELETE /api/v1/archives/:archiveId`

删除该归档的整个数据目录并清空内存 blob 缓存，返回 `{ "deleted": true, "archiveId" }`。

### `GET /health`

存活探针：`200 {"status":"ok",...}`。

### `GET /`

服务与端点自描述 JSON。

## 4. 按版本与字节范围读取内容

### `GET /api/v1/archives/:archiveId/versions/:versionId/content`

返回**所选版本还原后的完整内容**（不是归档中的压缩字节，也不是父版本内容）。范围按还原后内容的坐标计算。

支持两种范围写法（查询参数优先）：

1. 标准 HTTP 范围头：
   - `Range: bytes=0-1023`（闭区间）
   - `Range: bytes=1024-`（从偏移到末尾）
   - `Range: bytes=-65536`（最后 64 KiB 后缀）
   - 仅支持单个区间；多区间返回 `400 BAD_RANGE`。
2. 查询参数：
   - `?start=0&end=1023`（`end` 闭区间，缺省为末尾）
   - `?start=1024&length=4096`

响应：

| 情形 | 状态 | 关键头 |
|---|---|---|
| 不带范围 | `200` | `Content-Length: <restoredSize>`，`Accept-Ranges: bytes`，`X-Restored-Size`，`ETag`（含版本 contentCrc） |
| 合法范围 | `206` | `Content-Range: bytes <start>-<end>/<restoredSize>`，`Content-Length: <end-start+1>` |
| 起点越界 | `416` | `Content-Range: bytes */<restoredSize>` + JSON 错误 `RANGE_NOT_SATISFIABLE` |
| 范围语法错误 | `400` | JSON `BAD_RANGE` |
| 版本存在但不可读 | `409` | JSON `VERSION_NOT_READABLE`，体含 `status`/`reason`/`blockedBy`/`rootCause` |
| 归档或版本不存在 | `404` | `ARCHIVE_NOT_FOUND` / `VERSION_NOT_FOUND` |

公共响应头：`Content-Type: application/octet-stream`、`X-Archive-Id`、`X-Version-Id`、`X-Restored-Size`、`X-Version-Status`、`Cache-Control: no-store`。

`HEAD .../content` 返回相同头但无响应体。

curl 示例：

```bash
# 完整读取 v25（256 MiB 级，流式输出到文件）
curl -sS http://127.0.0.1:8787/api/v1/archives/demo-good/versions/25/content -o v25.bin

# 读取 v5 还原内容的 [1000,1511]（损坏矩阵中从完好祖先 v1 派生的分支）
curl -sS -r 1000-1511 -D - \
  http://127.0.0.1:8787/api/v1/archives/replay-corrupt/versions/5/content \
  -o v5-range.bin

# 查询参数范围
curl -sS 'http://127.0.0.1:8787/api/v1/archives/demo-good/versions/3/content?start=100&length=100' -o part.bin
```

不可读版本的拒绝响应示例（`409`）：

```json
{ "error": {
  "code": "VERSION_NOT_READABLE",
  "message": "version 4 is blocked: PARENT_UNREADABLE",
  "archiveId": "replay-corrupt", "versionId": 4,
  "status": "blocked", "reason": "PARENT_UNREADABLE",
  "blockedBy": { "versionId": 3, "reason": "COMPRESSED_DATA_TRUNCATED" },
  "rootCause": { "versionId": 3, "reason": "COMPRESSED_DATA_TRUNCATED", "status": "corrupt" } } }
```

## 5. 并发、暂停与重启语义

- 单进程异步服务：上传解析在 `await` 读帧/写文件时让出事件循环，期间的查询请求正常处理。重放命令中的“暂停测试”在 v1 帧完成后挂起上传连接，断言 v1 立即可查、v2 返回 404，恢复后 v2 可读且 CRC 正确。
- 每个版本的**当前**指针（`versions/<vid>.json`）与不可变实例记录（`instances/<instanceId>.json`）均经“临时文件 + rename”原子发布；blob 按内容地址（`blobs/<sha256>.bin`）先写 `tmp/` 再 rename，相同载荷只存一份。读者要么看到旧状态，要么看到完整新状态。
- **同名补传与分支锁定**：一次上传中某条记录验帧通过后即成为该编号的**新实例**；版本指针随之指向它，但历史上派生自旧实例的分支通过各自的 `parentInstanceId` 继续从旧实例还原。效果：
  - 旧分支读取**原字节**并使用**原 ETag**（ETag 取自所读实例的 `contentCrc32`），不会出现“同一 ETag 下读到不同内容”；
  - 某分支创建那一刻父版本不可读（`blocked`），其 `blockedBy` 记录当次父实例与原因；之后即使父编号被补传为可读，该分支仍返回当时的损坏原因；
  - 补传编号自身的上传报告只反映**本次**验帧结果（例如尾校验损坏即本次 `corrupt/TRAILER_CRC_MISMATCH`），与旧分支的历史读取互不影响。
- 连接中途断开：摄取中止，已提交版本保留；服务不依赖内存状态，所有可读内容与不可读原因都在 `<DATA_DIR>/archives/<id>/` 下。重启进程（或换机器拷贝数据目录）后接口行为一致——重放命令会 kill 并重启真实服务子进程后再次校验，包括上述补传锁定语义。
- 服务内置 blob LRU 缓存（默认上限 512 MiB，可经构造参数调整），仅为读加速；删除归档时同步驱逐。

## 6. 错误信封

所有 JSON 错误统一为：

```json
{ "error": { "code": "<机器可读码>", "message": "<人类可读说明>", ...上下文 } }
```

HTTP 状态约定：`400` 请求/归档头错误；`404` 归档/版本/路由不存在；`409` 版本存在但当前不可读（含损坏与父链阻断）；`416` 范围不可满足；`500` 服务内部错误。
