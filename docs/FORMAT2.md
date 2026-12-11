# LABARC/2 分块压缩格式规范（公开）与块级补件协议

LABARC/2 是 LABARC/1 归档的向后兼容扩展：**归档头与 RecordFrame 帧结构完全不变**（见 [FORMAT.md](./FORMAT.md)），只新增：

1. 新归档魔数 `LABARC2\0`（`formatMajor = 2`）；
2. FULL 记录的新负载编码 `codec = 2`（`CHUNKED_DEFLATE`）：负载是本文档定义的 **LCK1 分块压缩容器**——还原明文按固定名义块长（典型 `1 MiB`）切分，每块是**独立的裸 DEFLATE（RFC 1951）流**，目录给出每块的绝对偏移、长度与双 CRC-32。

LABARC/1 归档（魔数 `LABARC1\0`，`codec = 0/1`）继续被同一服务读取，无需迁移。参考实现：`src/chunked.ts`（编解码/诊断/重建）、`src/repair.ts`（服务端诊断与补件编排）、`src/builder.ts`（32 MiB 对照场景生成器）、`src/repair-replay.ts`（好坏补件对照命令）。

- 字节序：全部小端（little-endian）。
- 校验：统一 CRC-32/ISO-HDLC（与 zlib `crc32` 一致，标准串 `123456789 → 0xCBF43926`）。
- 文中“块”均指 LCK1 容器内的一个压缩块；`chunkIndex` 从 `0` 开始。

## 1. 归档头差异

| 偏移 | 长度 | 字段 | LABARC/2 取值 |
|---:|---:|---|---|
| 0 | 8 | magic | `4C 41 42 41 52 43 32 00`（ASCII `LABARC2\0`） |
| 8 | 2 | formatMajor | `u16 = 2`（必须与魔数族一致） |
| 10 | 2 | formatMinor | `u16 = 0` |
| 12 | 4 | fixedHeaderSize | `u32 = 32` |
| 16 | 8 | createdAtUnixMs | `u64` |
| 24 | 4 | labelLength | `u32`，`≤ 256` |
| 28 | 4 | headerCrc32 | 对字节 `[0,28)` 的 CRC-32 |
| 32 | labelLength | label | UTF-8 |

其余顶层结构（`ArchiveHeader` 后接自定界 `RecordFrame` 序列、56 字节 RecordHeader、帧尾 CRC）与 LABARC/1 完全相同。RecordHeader 中：

- `recordType = 1`（FULL）；
- `codec = 2`（`CHUNKED_DEFLATE`）；该 codec 只允许用于 FULL 记录，否则服务按 `CODEC_UNSUPPORTED` 拒绝；
- `payloadLength` = LCK1 容器字节数；
- `payloadCrc32` = 对**整个 LCK1 容器字节**的 CRC-32；
- `restoredSize` = 全部分块明文长度之和（即该版本还原内容的精确字节数）；
- `contentCrc32` = 对**按块顺序拼接的完整还原明文**的 CRC-32（等价于对各块明文依次做流式 CRC）。

DELTA 记录仍使用 `codec = 0/1` 与第 4 节操作流，父链/分段模型/Range 语义不变。

## 2. LCK1 容器布局

FULL 记录的 payload 即一个 LCK1 容器：

```
FixedHeader (24 字节)
ChunkEntry[chunkCount]   每个 32 字节，共 tableBytes = chunkCount * 32
Data region               各压缩块字节串顺序拼接（每块为独立 raw-deflate 流）
```

### 2.1 FixedHeader（24 字节）

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | 固定 `4C 43 4B 31`（ASCII `LCK1`） |
| 4 | 2 | version | `u16 = 1` |
| 6 | 2 | flags | `u16`，保留，必须为 `0` |
| 8 | 4 | chunkPlainSize | `u32`，名义明文块长（对照场景为 `1048576` = 1 MiB；最后一块可更短） |
| 12 | 4 | chunkCount | `u32`，块数（32 MiB / 1 MiB 场景恰为 `32`） |
| 16 | 4 | tableBytes | `u32 = chunkCount * 32` |
| 20 | 4 | tableCrc32 | 对目录字节（FixedHeader 之后、长度 `tableBytes`）的 CRC-32 |

### 2.2 ChunkEntry（32 字节，第 `i` 个目录项位于 `24 + i*32`）

| 偏移（项内） | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | index | `u32`，必须等于目录槽位 `i`（`0..chunkCount-1`） |
| 4 | 4 | plainLength | `u32`，该块明文精确字节数，`≤ chunkPlainSize` |
| 8 | 4 | compressedLength | `u32`，数据区中该压缩块的字节数 |
| 12 | 4 | compressedCrc32 | 对该块**压缩字节**的 CRC-32 |
| 16 | 4 | plainCrc32 | 对该块**解压后明文**的 CRC-32（补件身份锚点） |
| 20 | 8 | dataOffset | `u64`，该块压缩字节在**整个容器**中的绝对起始偏移 |
| 28 | 4 | flags | `u32`，保留，必须为 `0` |

数据区中第 `i` 块位于 `[dataOffset_i, dataOffset_i + compressedLength_i)`。编码器按目录顺序紧凑排列，`dataOffset_i = 24 + tableBytes + Σ_{j<i} compressedLength_j`；解析方应以目录中的绝对偏移为准，而不是顺序累加。

### 2.3 分块压缩约定

- 每个明文块用 Node `zlib.deflateRawSync(piece, { level: 1 })` 压缩为**裸 DEFLATE**（无 zlib/gzip 头、无 Adler 尾）。近不可压缩（确定性伪随机）1 MiB 明文在 level 1 下压缩后约 `1,048,898–1,048,901` 字节（约 `1.0003 MiB`，主要是 stored-block 开销）。
- 块之间**无跨块字典、无共享状态**：任一块都可独立解压、校验、替换；一块损坏不影响通过目录偏移定位其它块。
- 32 MiB 近不可压缩完整版本（32 × 1 MiB）的容器约 `33,565,830` 字节（约 `32.01 MiB`），仅比明文多约 3.8 KiB 目录与压缩开销。

## 3. 损坏分类与“该补哪一块”

服务在两条路径上做逐块诊断：

- **摄取时**：记录帧/帧 CRC/payload CRC 全部通过后，对 `codec=2` 的 FULL 负载运行完整 `diagnoseChunkedContainer`。容器目录本身不可解析（魔数/版本/目录 CRC/长度越界等）→ 版本 `corrupt / CHUNK_TABLE_INVALID`；存在坏块 → 版本 `corrupt`，原因取**第一个坏块**的具体码，并在版本 JSON 的 `chunked` 字段记录 `{chunkPlainSize, chunkCount, firstBadIndex, badIndexes}`。坏块不写 blob（与其它 corrupt 记录一致）。
- **维护诊断时**：`GET .../versions/:vid/chunks` 直接从服务保留的 `blobs/<vid>.bin`（即 LCK1 容器）读盘诊断，绕过读缓存，因此能发现服务运行期间的盘上损坏。

每个块的判定顺序与状态：

| 状态 state | reason 码 | 含义 |
|---|---|---|
| `ok` | — | 偏移范围内、压缩 CRC 对、可解压、明文长度与明文 CRC 均对 |
| `truncated` | `CHUNK_DATA_TRUNCATED` | 目录声明的区间超出容器长度（块数据物理缺失） |
| `compressed-crc-mismatch` | `CHUNK_COMPRESSED_CRC_MISMATCH` | 压缩字节 CRC 与目录不符（位翻转/改写） |
| `deflate-truncated` | `CHUNK_DEFLATE_TRUNCATED` | 压缩字节 CRC 对但裸 deflate 流缺少结束（典型“压缩块被截断”，如尾部缺失 96 B） |
| `deflate-error` | `CHUNK_DEFLATE_FAILED` | 其它 deflate 解码错误 |
| `plain-length-mismatch` | `CHUNK_PLAIN_LENGTH_MISMATCH` | 解压长度与 `plainLength` 不符 |
| `plain-crc-mismatch` | `CHUNK_PLAIN_CRC_MISMATCH` | 解压明文 CRC 与 `plainCrc32` 不符 |

诊断响应包含每块的上述字段与 `badIndexes`（升序）、`firstBadIndex`。因此“一个压缩块被截断但其余块仍可定位”时，维护端一次查询即可得到唯一待补块索引与身份锚点（`plainLength`/`plainCrc32`）。

诊断副作用（服务端）：

- 根版本若为 `readable` 而诊断出坏块，立即原子发布为 `corrupt/<首坏块原因>`；其整棵后代子树中当前 `readable` 的 DELTA 全部改判 `blocked / PARENT_UNREADABLE`，`blockedBy` 指向直接父版本及其持久化原因（直接子版本会得到根的具体块原因，更深层为 `PARENT_UNREADABLE`）；详情接口的 `rootCause` 沿链解析到该 chunk-corrupt 根。
- 不经过该根的其它 FULL 分支（如独立的 RAW FULL v5 → DELTA v6）完全不受影响，全程可读。

## 4. 块级补件协议

### 4.1 查询坏块

```
GET /api/v1/archives/:archiveId/versions/:versionId/chunks
```

仅对 `recordType=FULL 且 codec=2` 的版本有效；否则 `400 CHUNK_REPAIR_NOT_SUPPORTED`。版本不存在 `404 VERSION_NOT_FOUND`；块容器 blob 缺失 `409 BLOB_MISSING`。

`200` 响应（节选）：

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
    "chunks": [ { "index": 7, "state": "deflate-truncated",
                  "reason": "CHUNK_DEFLATE_TRUNCATED",
                  "compressedLength": 1048805, "plainLength": 1048576,
                  "compressedCrc32": 2213003145, "plainCrc32": 1940718301,
                  "availableBytes": 33565734 } ]
  },
  "repair": { "method": "PUT",
              "path": "/api/v1/archives/repair-good/versions/1/chunks/7",
              "body": "raw replacement compressed chunk bytes ...",
              "acceptedChecks": ["chunk plainLength", "chunk plainCrc32",
                                 "reassembled restoredSize", "reassembled contentCrc32"] }
}
```

### 4.2 上传一个补件块

```
PUT  /api/v1/archives/:archiveId/versions/:versionId/chunks/:chunkIndex
POST /api/v1/archives/:archiveId/versions/:versionId/chunks/:chunkIndex   (别名)
Content-Type: application/octet-stream
Content-Length: <该压缩块字节数>
```

请求体**就是该索引对应的一个原始裸 DEFLATE 压缩块字节串**（不是整个容器、不是明文、不带 LCK1 头）。服务端最多接收 `16 MiB`，超限 `413 REPAIR_BODY_TOO_LARGE`。

服务端校验与发布顺序（任一步失败都**不修改磁盘 blob 与版本状态**）：

1. 索引为非负整数且 `< chunkCount`，否则 `400 CHUNK_INDEX_OUT_OF_RANGE`。
2. 读取当前容器并诊断；若目标块当前 `state=ok`（即试图补一个没坏的块/补错索引），返回 `409 CHUNK_NOT_DAMAGED`。
3. 候选块必须能作为 raw-deflate 解压，且解压长度等于目录 `plainLength`、明文 CRC 等于目录 `plainCrc32`。任何不符 → `409 CHUNK_REPAIR_VERIFY_FAILED`，错误体 `error.details` 带 `detailCode`（`CHUNK_DEFLATE_TRUNCATED` / `CHUNK_PLAIN_LENGTH_MISMATCH` / `CHUNK_PLAIN_CRC_MISMATCH` 等）与期望值/实际值。**这保证“补错块不能放行”**：把别的索引的正品块、随机字节或截断块投给坏索引都会被身份锚点拒绝。
4. 用候选块替换该索引，其余块字节从当前容器目录偏移原样取出，重新计算全部偏移/压缩 CRC/表 CRC，组装新容器，并对重建结果再做一次完整诊断。
5. 重建容器的 `restoredSize` 必须等于版本 `restoredSize`、流式 `contentCrc32` 必须等于 RecordHeader 的 `contentCrc32`，否则 `409 CONTENT_CRC_MISMATCH/RESTORED_SIZE_MISMATCH` 且不落盘。
6. 临时文件 + rename 原子替换 `blobs/<vid>.bin`，刷新 blob LRU；根版本原子发布为 `readable`，并写入 `chunkRepair` 审计（索引、时间、候选 CRC、重建容器 CRC、与原记录 `payloadCrc32/payloadLength` 是否逐字节一致 `matchesRecordPayload`）。
7. 沿该根的子树按广度优先逐版本**从磁盘重读各自 delta blob 并完整复验**（payload CRC → 解压 → ops 解码 → 父链还原 → 长度/内容 CRC）：
   - 全部通过 → 后代重新发布 `readable`（清除 blocked/reason）；
   - 某后代自身 blob 被独立损坏/校验失败 → 发布 `corrupt` 并带它**自己的**原因（如 `PAYLOAD_CRC_MISMATCH`）；
   - 父链仍不可读 → 保持 `blocked`。

`200` 响应节选：

```json
{ "ok": true, "archiveId": "repair-good", "versionId": 1, "repairedChunk": 7,
  "version": { "status": "readable", "chunkRepair": { "chunkIndex": 7,
      "candidateCompressedLength": 1048898, "rebuiltPayloadCrc32": 3739462637,
      "recordPayloadCrc32": 3739462637, "matchesRecordPayload": true } },
  "diagnosis": { "ok": true, "chunkCount": 32, "badIndexes": [], "contentCrc32": 3866666533 },
  "rebuilt": { "payloadLength": 33565830, "payloadCrc32": 3739462637,
               "recordPayloadCrc32": 3739462637, "matchesRecordPayload": true },
  "revalidated": [ {"versionId": 2, "status": "readable"},
                   {"versionId": 3, "status": "readable"},
                   {"versionId": 7, "status": "corrupt", "reason": "PAYLOAD_CRC_MISMATCH"},
                   {"versionId": 4, "status": "readable"} ] }
```

若维护端持有的是与原始生成完全一致的分块（同一压缩器/级别/切分），重建容器与上传时的原容器**逐字节相同**（`matchesRecordPayload=true`）；若补件是重新压缩但明文一致的块，语义校验仍通过，仅容器级 payload CRC 与原记录不同，审计字段如实记录。

### 4.3 重启语义

所有状态都是数据目录下的普通文件（`archive.json`、`versions/*.json`、`blobs/*.bin`）。服务重启后：

- 已修复的根保持 `readable` 且诊断全绿；恢复的后代保持 `readable`，范围读/全量 CRC 正常；
- 自身损坏的后代保持 `corrupt/<自身原因>`，其 content 端点返回 `409` 且 `error.status="corrupt"`、`rootCause=null`；
- 未修复的坏臂仍被诊断为同一坏索引，其后代仍 `blocked` 且 `rootCause` 指向坏块根；
- 其它分支照常可读。

## 5. 上行流量预算（32 MiB / 1 MiB 块 / 单块损坏）

维护端从“查询坏块”到“修复完成”的上行只有：

- 诊断 `GET`：请求体为 0（仅请求行/头，约百字节）；
- 一次 `PUT .../chunks/<k>`：请求体 = 一个压缩块。近不可压缩 1 MiB 明文块实测 `1,048,898 B`（≈ `1.0003 MiB`），加 HTTP 请求头与请求行的 TCP 写字节，对照命令实测窗口累计上行 **`1,049,175 B ≈ 1.0006 MiB`**，断言上限 `2 MiB`（`2,097,152 B`）有充足余量。

关键在于修复协议**只传坏块**：目录在容器前部给出全部块定位，诊断只需读服务端保留的容器；补件是单块而非 32 MiB 全量版本，也不需要重传任何 delta。

## 6. 参考工具与对照命令

```bash
# 生成 32 MiB / 32 块的 LABARC/2 好坏补件对照归档（7 个版本的拓扑）
node dist/cli.js create --profile chunked --out /tmp/chunked.labarc
# 生成上传时即带截断块 #2 的 4 MiB 小归档
node dist/cli.js create --profile chunked-corrupt --out /tmp/chunked-bad.labarc
# 逐块检查任意 LABARC/2 归档
node dist/cli.js inspect /tmp/chunked.labarc

# 一条命令跑完“好补件 vs 坏补件”对照（真实子进程服务 + 两次重启 + 流量计量）
./scripts/repair-replay.sh        # 或 npm run repair-replay
```

`repair-replay` 会：上传同一 32 MiB 计划到 `repair-good`/`repair-bad` 两个归档；停服并在盘上注入“chunk #7 deflate 尾部截断（目录重建、其余 31 块完好可定位）”与“v7 delta blob 翻转”；重启服务；坏臂断言诊断精确定位 #7，并拒绝“别的索引正品块 / 随机块 / 健康索引”三类错误补件且 blob CRC 不变；好臂在计量窗口内用唯一正确的 chunk #7 完成修复，断言上行 ≤ 2 MiB、容器逐字节复原、v2/v3/v4 恢复且 CRC/Range 与预言机一致、v7 报告自身 `PAYLOAD_CRC_MISMATCH`、独立分支 v5/v6 全程可读；再次重启后复检全部持久化状态与坏臂对照。通过时打印 `REPAIR_REPLAY_OK` 与 `assertions passed: N, failed: 0`，本体通常约 4–6 秒（80 秒预算内）。
