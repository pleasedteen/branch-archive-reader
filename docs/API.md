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
- 上传是“一次归档流 = 一次摄取会话”；同一 `archiveId` 重复上传会在同一归档目录下按 `versionId` 覆盖对应版本状态（会话开始时会载入磁盘上已有版本作为父引用视图）。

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
{ "archiveId": "replay-good", "logicalBytes": 268971094, "logicalMebibytes": 256.511,
  "fileCount": 51, "files": [ { "path": "blobs/1.bin", "size": 268435456 }, ... ] }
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

## 5. LABARC/2 分块诊断与块级补件

仅适用于 `codec=2`（LCK1 分块容器）的 FULL 版本；格式细节见 [FORMAT2.md](./FORMAT2.md)。旧格式（LABARC/1，codec 0/1）不受影响、仍按第 2–4 节工作。

### 5.1 查询坏块（逐块诊断 + 状态对账）

### `GET /api/v1/archives/:archiveId/versions/:versionId/chunks`

从服务保留的 `blobs/<vid>.bin` 直接读盘并逐块校验（绕过读缓存，可发现运行期间的盘上损坏）。返回 `200`：

```json
{
  "archiveId": "repair-good",
  "versionId": 1,
  "version": { "versionId": 1, "status": "corrupt", "reason": "CHUNK_DEFLATE_TRUNCATED",
               "chunked": { "format": "LABARC/2-CHUNKED", "chunkPlainSize": 1048576,
                            "chunkCount": 32, "firstBadIndex": 7, "badIndexes": [7] } },
  "diagnosis": {
    "format": "LABARC/2-CHUNKED", "containerValid": true, "ok": false,
    "chunkPlainSize": 1048576, "chunkCount": 32, "restoredSize": 33554432,
    "contentCrc32": 3866666533, "badIndexes": [7], "firstBadIndex": 7,
    "chunks": [
      { "index": 7, "state": "deflate-truncated", "reason": "CHUNK_DEFLATE_TRUNCATED",
        "detail": "chunk deflate stream truncated: unexpected end of file",
        "compressedLength": 1048805, "plainLength": 1048576,
        "compressedCrc32": 2213003145, "plainCrc32": 1940718301, "availableBytes": 33565734 }
    ]
  },
  "repair": { "method": "PUT",
              "path": "/api/v1/archives/repair-good/versions/1/chunks/7",
              "acceptedChecks": ["chunk plainLength", "chunk plainCrc32",
                                 "reassembled restoredSize", "reassembled contentCrc32"] },
  "revalidated": null
}
```

块状态/原因码：`ok`；`truncated/CHUNK_DATA_TRUNCATED`；`compressed-crc-mismatch/CHUNK_COMPRESSED_CRC_MISMATCH`；`deflate-truncated/CHUNK_DEFLATE_TRUNCATED`；`deflate-error/CHUNK_DEFLATE_FAILED`；`plain-length-mismatch/CHUNK_PLAIN_LENGTH_MISMATCH`；`plain-crc-mismatch/CHUNK_PLAIN_CRC_MISMATCH`。

调用该接口会产生持久化对账副作用：坏根发布为 `corrupt/<首块原因>`，其后代子树中可读的 DELTA 改判 `blocked`（`blockedBy` 指向直接父版本及原因，`rootCause` 解析到坏块根）；不相关分支不变。若容器完好而元数据非 readable（例如容器被盘外修复），接口会执行记录级校验、提升根为 readable 并复验整棵子树，响应附带 `revalidated`。

错误：归档/版本不存在 `404`；版本不是 chunked FULL → `400 CHUNK_REPAIR_NOT_SUPPORTED`；blob 缺失 → `409 BLOB_MISSING`。

### 5.2 上传单个补件块

### `PUT /api/v1/archives/:archiveId/versions/:versionId/chunks/:chunkIndex`

（`POST` 同路径为别名。）请求体是该索引对应的**一个原始裸 DEFLATE 压缩块字节串**（无 LCK1 头、非明文、非整个容器）；`Content-Type: application/octet-stream`，体上限 16 MiB。

服务端依次执行：索引合法性 → 目标块必须处于坏状态（否则 `409 CHUNK_NOT_DAMAGED`）→ 候选块通过目录 `plainLength/plainCrc32` 身份门（否则 `409 CHUNK_REPAIR_VERIFY_FAILED`，`error.details` 含 `detailCode` 与期望/实际 CRC）→ 用候选块重建容器并全量诊断 → 重建结果满足记录的 `restoredSize/contentCrc32` → 原子替换 blob、发布根 readable 与 `chunkRepair` 审计 → 广度优先复验子树（好后代恢复 readable；自身受损后代发布各自的 `corrupt` 原因）。任何校验失败都不改动磁盘 blob 与状态。

成功 `200`：

```json
{ "ok": true, "archiveId": "repair-good", "versionId": 1, "repairedChunk": 7,
  "version": { "status": "readable", "chunkRepair": { "chunkIndex": 7,
      "repairedAt": 1796953705652, "candidateCompressedLength": 1048898,
      "candidateCompressedCrc32": 123456789, "rebuiltPayloadCrc32": 3739462637,
      "recordPayloadCrc32": 3739462637, "matchesRecordPayload": true } },
  "diagnosis": { "ok": true, "chunkCount": 32, "chunkPlainSize": 1048576,
                 "badIndexes": [], "contentCrc32": 3866666533 },
  "rebuilt": { "payloadLength": 33565830, "payloadCrc32": 3739462637,
               "recordPayloadCrc32": 3739462637, "matchesRecordPayload": true },
  "revalidated": [
    { "versionId": 2, "status": "readable" },
    { "versionId": 3, "status": "readable" },
    { "versionId": 7, "status": "corrupt", "reason": "PAYLOAD_CRC_MISMATCH" },
    { "versionId": 4, "status": "readable" } ] }
```

curl 操作员流程（32 MiB / 32×1 MiB 场景，坏块 #7）：

```bash
# 1) 查询坏块（响应 repair.path 即补件地址）
curl -sS http://127.0.0.1:8787/api/v1/archives/repair-good/versions/1/chunks

# 2) 用维护端保存的第 7 号原始压缩块补件（请求体约 1.0 MiB，不是 32 MiB）
curl -sS -X PUT --data-binary @chunk-07.deflate \
  http://127.0.0.1:8787/api/v1/archives/repair-good/versions/1/chunks/7

# 3) 补错块会得到 409 CHUNK_REPAIR_VERIFY_FAILED / CHUNK_NOT_DAMAGED，blob 不变
# 4) 随后按普通 Range/全量接口读取恢复后的版本
curl -sS -r 7340132-7344127 \
  http://127.0.0.1:8787/api/v1/archives/repair-good/versions/1/content -o part.bin
```

流量预算：单块损坏时，查询（GET 无请求体）+ 一次正确补件（约 `1,048,898 B` 体）的维护端累计上行实测约 `1.0006 MiB`，远低于 `2 MiB` 上限；对照命令 `./scripts/repair-replay.sh` 会用计数 HTTP 客户端断言该上限，并同时验证三类错误补件全部被拒。

## 6. 并发、暂停与重启语义

- 单进程异步服务：上传解析在 `await` 读帧/写文件时让出事件循环，期间的查询请求正常处理。重放命令中的“暂停测试”在 v1 帧完成后挂起上传连接，断言 v1 立即可查、v2 返回 404，恢复后 v2 可读且 CRC 正确。
- 每个版本的 JSON 元数据经“临时文件 + rename”原子发布；blob 同样先写 `tmp/` 再 rename。读者要么看到旧状态，要么看到完整新状态。
- 连接中途断开：摄取中止，已提交版本保留；服务不依赖内存状态，所有可读内容与不可读原因都在 `<DATA_DIR>/archives/<id>/` 下。重启进程（或换机器拷贝数据目录）后接口行为一致——重放命令会 kill 并重启真实服务子进程后再次校验。
- 服务内置 blob LRU 缓存（默认上限 512 MiB，可经构造参数调整），仅为读加速；删除归档时同步驱逐。

## 7. 错误信封

所有 JSON 错误统一为：

```json
{ "error": { "code": "<机器可读码>", "message": "<人类可读说明>", ...上下文 } }
```

HTTP 状态约定：`400` 请求/归档头/块索引错误（含 `CHUNK_REPAIR_NOT_SUPPORTED`、`BAD_RANGE`）；`404` 归档/版本/路由不存在；`409` 版本存在但当前不可读（含损坏与父链阻断）或补件校验失败（`CHUNK_REPAIR_VERIFY_FAILED`、`CHUNK_NOT_DAMAGED`、`BLOB_MISSING`）；`413` 补件体超过 16 MiB（`REPAIR_BODY_TOO_LARGE`）；`416` 范围不可满足；`500` 服务内部错误。块诊断接口本身对坏块返回 `200`（诊断是成功的查询），坏块状态在 `diagnosis` 与持久化的 `version.status/reason` 中表达。
