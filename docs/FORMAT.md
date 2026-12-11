# LABARC/1 归档格式规范（公开）

LABARC 是为本实验室仪器处理结果复核设计的**离线二进制归档**格式，面向流式上传与按版本/字节范围读取。本文档是服务与第三方归档生成器之间的公开契约；参考实现位于 `src/format.ts`、`src/delta.ts`、`src/builder.ts`。

- 字节序：全部小端（little-endian）。
- 校验：统一使用 **CRC-32/ISO-HDLC**（多项式 `0xEDB88320` 反射，初值/异或值与 zlib `crc32` 一致，标准校验串 `123456789 → 0xCBF43926`）。
- 编码：整数使用 `u8/u16/u32/u64`；字符串为 UTF-8。
- 一个归档是字节流：`ArchiveHeader` 后接 0..N 个自定界 `RecordFrame`。记录按上传顺序排列；`DELTA` 的 `parentId` 必须指向**同归档中更早出现**的版本。

## 1. 顶层结构

```
ArchiveHeader
RecordFrame #1
RecordFrame #2
...
```

## 2. ArchiveHeader

固定 32 字节 + 变长标签：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 8 | magic | 固定 `4C 41 42 41 52 43 31 00`（ASCII `LABARC1\0`） |
| 8 | 2 | formatMajor | `u16`，当前 = `1` |
| 10 | 2 | formatMinor | `u16`，当前 = `0`（major=1 内向后兼容） |
| 12 | 4 | fixedHeaderSize | `u32`，= `32` |
| 16 | 8 | createdAtUnixMs | `u64`，归档创建时间（毫秒） |
| 24 | 4 | labelLength | `u32`，标签字节数，`≤ 256` |
| 28 | 4 | headerCrc32 | 对字节 `[0,28)` 的 CRC-32 |
| 32 | labelLength | label | UTF-8 标签 |

归档头损坏（魔数/版本/CRC 不符）属于**致命错误**，整个上传被拒绝（HTTP 400）。

## 3. RecordFrame

每一帧由 4 字节长度前缀 + 帧体组成，帧体自描述、自校验，因此单条记录损坏不会影响其它帧的定位与提交：

```
u32 frameLength          // 其后 RecordBody 的字节数 = 56 + payloadLength + 4
RecordBody:
  RecordHeader (固定 56 字节)
  payload[payloadLength]
  u32 frameCrc32         // 对 RecordHeader + payload（即帧体前 frameLength-4 字节）的 CRC-32
```

### 3.1 RecordHeader（56 字节）

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | headerSize | `u32`，= `56` |
| 4 | 4 | recordType | `u32`：`1` = FULL 完整版本；`2` = DELTA 派生版本 |
| 8 | 8 | versionId | `u64`，归档内唯一正整数（参考实现使用 1..N） |
| 16 | 8 | parentId | `u64`；FULL 必须为 `0`；DELTA 为任一更早版本的 versionId |
| 24 | 8 | restoredSize | `u64`，**该版本还原后内容的精确字节数** |
| 32 | 4 | codec | `u32`：`0` = RAW（负载即原始字节）；`1` = DEFLATE_RAW（RFC 1951 裸 deflate，无 zlib/gzip 头） |
| 36 | 4 | payloadLength | `u32`，payload 字节数 |
| 40 | 4 | payloadCrc32 | 对 **payload 字节**（压缩后的字节）的 CRC-32 |
| 44 | 4 | contentCrc32 | 对**还原后完整内容**的 CRC-32（DELTA 为应用全部操作后的最终内容） |
| 48 | 4 | flags | 保留，必须为 `0` |
| 52 | 4 | headerCrc32 | 对头部字节 `[0,52)` 的 CRC-32 |

`frameLength` 必须恰好等于 `56 + payloadLength + 4`。若帧体短于该值且已能读到头部，服务按 `MISSING_TRAILER_CHECKSUM`（缺少末尾校验）或 `RECORD_TRUNCATED`（上传流中途断开）记录该版本不可读。

### 3.2 payload 语义

- **FULL**：`codec` 解压后即为该版本的完整内容，长度必须等于 `restoredSize`，CRC 必须等于 `contentCrc32`。
- **DELTA**：`codec` 解压后是第 4 节定义的操作流；把操作按顺序应用到父版本还原内容上，必须得到长度 `restoredSize`、CRC `contentCrc32` 的结果。

服务在摄取时对每条记录执行完整验证，全部通过后才原子发布该版本的可读元数据与负载文件。

## 4. Delta 操作流

DELTA 的 payload 解压后为操作序列：

```
u32 opsVersion = 1
u32 opCount
重复 opCount 次：
  21 字节固定头：
    u8   kind        1 = INSERT，2 = DELETE，3 = REPLACE
    u64  offset      执行本操作前缓冲区中的偏移（顺序语义）
    u32  dataLength 固定头之后 data 的字节数
    u64  length     DELETE/REPLACE 要删除的既有字节数；INSERT 为 0
  bytes data[dataLength]
                   INSERT/REPLACE 的新字节；DELETE 时 dataLength = 0
```

语义：

1. 同一 delta 内的操作**按出现顺序**应用，每个 `offset` 基于“应用此前操作之后”的当前缓冲区坐标（因此先插入会平移后续偏移）。
2. `INSERT(offset, data)`：在 `offset` 处插入 `data`，后续字节后移。
3. `DELETE(offset, length)`：删除区间 `[offset, offset+length)`，区间必须完全位于当前内容内。
4. `REPLACE(offset, length, data)`：先删除 `[offset, offset+length)`，再在同一偏移插入 `data`（新旧长度可不同）。
5. 一条派生版本的“新增明文”指其 INSERT/REPLACE 的 `data` 总字节数；旧存储上限场景要求每个派生版本 ≤ 64 KiB（`65536` 字节）。仪器对照场景的 `inst-small` 全部增量压缩载荷合计约 1.44 MiB（< 4 MiB）；`inst-big` 的 v2 则是**单条 INSERT 携带恰好 192 MiB 新字节**（21 字节操作头之外的 `dataLength` 为 u32）。

服务内部用**分段内容模型**表示还原结果：小编辑只新增/切分少量内存段。范围读只拷贝请求区间，全量 CRC 按段增量计算，因此 24 个小增量不会导致 24 份大主体物化副本。对于 192 MiB 单插入，流式摄取时超大 op 数据被原样 spool 到 `blobs/spool/<vid>.op<k>.bin`，对应段可以是文件支撑段；Range 与全量 CRC 以 1 MiB 块经 `pread` 触盘，服务进程内不物化整个大段（实测峰值 RSS ≤ 129 MiB，约束 160 MiB）。大 RAW FULL 根也可直接以其 blob 文件作为文件段。

## 5. 损坏分类与版本状态

服务把每个版本持久化为三种状态之一，并给出机器可读原因码：

| 状态 | 含义 | 典型 reason |
|---|---|---|
| `readable` | 帧完整且全部校验/还原通过 | — |
| `corrupt` | **版本自身损坏**（记录本身可定位但验证失败，或帧在流中截断且能识别 versionId） | `BAD_RECORD_HEADER`、`FRAME_LENGTH_MISMATCH`、`MISSING_TRAILER_CHECKSUM`、`TRAILER_CRC_MISMATCH`、`PAYLOAD_CRC_MISMATCH`、`CODEC_UNSUPPORTED`、`COMPRESSED_DATA_TRUNCATED`（压缩数据截断，如裸 deflate 流缺少结束块，解压抛 `Z_BUF_ERROR/unexpected end of file`）、`COMPRESSION_FAILED`、`RESTORED_SIZE_MISMATCH`（还原长度与声明不符）、`CONTENT_CRC_MISMATCH`、`DELTA_OPS_MALFORMED`、`DELTA_APPLY_FAILED`、`PARENT_NOT_FOUND`、`RECORD_TRUNCATED`、`BAD_ARCHIVE_HEADER`（归档级致命） |
| `blocked` | 该 DELTA 自身记录有效，但父版本（或父链上某祖先）不可读，导致无法还原 | `PARENT_UNREADABLE`，并带 `blockedBy={versionId,reason}`；详情接口还会沿链解析出 `rootCause`（最初的损坏祖先） |

关键隔离保证：

- 记录按帧边界独立解析；一条 `corrupt` 记录之后、从**完好祖先**派生的分支（parent 指向更早的 readable 版本）照常验证、读取。
- 父版本为 `corrupt` 时，其子 DELTA 标记 `blocked`，与版本自身损坏明确区分；父链继续向上的 `blocked` 会把根因传递到最初的 `corrupt` 版本。
- 上传在最后一条记录中途断开：此前已提交的 readable/corrupt 版本均保留；能识别 versionId 的半截记录记为 `corrupt/RECORD_TRUNCATED`，否则计入上传报告的 `malformed`。
- 所有状态写入服务数据目录的 JSON 文件，重启后依然可查询。

## 6. 存储布局（服务端实现约定）

```
<DATA_DIR>/archives/<archiveId>/
  archive.json                 归档元数据与最近一次上传报告
  versions/<versionId>.json    每版本状态/校验结果/失败原因（临时文件+rename 原子发布）
  blobs/<versionId>.bin        仅 readable 版本保留“已验证的帧 payload”（即 codec 字节）
  blobs/spool/<vid>.op<k>.bin  流式摄取时落盘的超大 op 原始数据（文件支撑段）
  blobs/spool/<vid>.root.bin   超大 DEFLATE FULL 解码后的根内容（按需）
  tmp/                         临时文件（摄取开始时清理）
```

读取时：FULL 解压 blob 得到根内容；DELTA 解压 ops 并沿父链逐段应用。服务**不保留原始上传归档文件**，只保留上述可重建状态；因此原始归档不在手边、服务重启后，仍可查询全部保留版本的内容与不可读状态。

## 7. 参考生成器

- `node dist/cli.js create --profile good --out good.labarc`
  生成 256 MiB 近不可压缩 FULL（确定性伪随机字节，RAW）+ 24 个跨祖先拓扑的 DELTA（每个新增明文 ≤ 64 KiB，循环使用 INSERT/DELETE/REPLACE）。
- `--profile corrupt`：11 个版本的损坏对照矩阵（含第 5 节全部关键类别与隔离分支）。
- `--profile trunc`：完整 v1 + 中途截断的 v2 帧。
- `--profile inst-small`：**仪器类别一**——共享的 1 MiB 确定性原版 FULL + 24 个结构化编辑 DELTA，压缩增量合计实测约 1.44 MiB（< 4 MiB）。
- `--profile inst-big`：**仪器类别二（完好）**——同一 1 MiB 原版 + v2 单条 192 MiB INSERT（高熵样本，DEFLATE level 1）+ v3–v8 六个深入该段的编辑。
- `--profile inst-bad`：**题设故障拓扑**——与 `inst-big` 同形；v5（末条编辑）的 `restoredSize` 被声明为真实值 +1，头 CRC 与帧 CRC 同步重算（唯一缺陷）；v6 为 v5 的合法子版（blocked）；v7→v8→v9 为从最后完好祖先 v4 派生的后续旁支（readable）。
- `node dist/cli.js inspect <file.labarc>`：逐帧打印头部与各项 CRC/长度校验。

交付的一条对照命令是仓库根目录 `./replay.sh`（构建后运行 `dist/replay.js`，546 项断言、RSS 门与重启复检，约 20–31 s）；旧矩阵回归为 `npm run replay:legacy`（165 项断言）。

生成器与服务共用 `src/format.ts`、`src/delta.ts`、`src/instrument.ts`、`src/segments.ts`，保证规范、写入、读取三者一致。
