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
5. 一条派生版本的“新增明文”指其 INSERT/REPLACE 的 `data` 总字节数；存储上限场景要求每个派生版本 ≤ 64 KiB（`65536` 字节）。

服务内部用**分段内容模型**表示还原结果：256 MiB 不变主体作为一个共享 Buffer 段，小编辑只新增/切分少量段。范围读只拷贝请求区间，全量 CRC 按段增量计算，因此 24 个小增量不会导致 24 份 256 MiB 物化副本。

### 4.1 压缩流的严格结束边界（DELTA）

DELTA 的 DEFLATE_RAW payload 必须被裸 deflate 流**恰好消费完**：

- 服务以流式 inflate 逐块解压，并在流结束后比对引擎实际消费的输入字节数与 `payloadLength`。
- 压缩流提前结束（缺少结束块）→ `COMPRESSED_DATA_TRUNCATED`。
- 压缩流正常结束后，payload 里**还残留一个或多个完整字节**（哪怕帧 CRC、payload CRC、content CRC 全部正确）→ `COMPRESSED_TRAILING_BYTES`，该版本判 `corrupt`，其子版本 `blocked`；同批从完好祖先派生的旁支不受影响。
- 一次性 `inflateRawSync` 会忽略结束块之后的字节，因此严格边界只能用记录“已消费字节数”的流式引擎实现。

### 4.2 大负载的流式处理与内存边界

校准场景里一条 DELTA 可在 8 KiB 根版上插入 192 MiB 扫描数据，而整条压缩负载不足 2 MiB。为把服务进程峰值 RSS 压在 160 MiB 内：

- 摄取大帧时把帧体**分块落盘到临时 spool 文件**（不做整帧 `Buffer.concat`），帧/payload CRC 增量计算；验证通过后只把 payload 区间块拷贝为保留 blob。
- DELTA 校验时 inflate 输出按操作流**边解析边应用**，不物化整个解压结果；超过阈值（256 KiB）的 INSERT/REPLACE 数据直接写入 spool，分段内容以“文件 + 偏移 + 长度”段引用。
- 读取时沿父链还原：大的 RAW 根版与落盘插入段都走**带显式位置的分块文件读**，范围请求只读取涉及区间；HTTP 响应结束即释放本次还原持有的 spool 与文件句柄。

## 5. 损坏分类与版本状态

服务把每个版本持久化为三种状态之一，并给出机器可读原因码：

| 状态 | 含义 | 典型 reason |
|---|---|---|
| `readable` | 帧完整且全部校验/还原通过 | — |
| `corrupt` | **版本自身损坏**（记录本身可定位但验证失败，或帧在流中截断且能识别 versionId） | `BAD_RECORD_HEADER`、`FRAME_LENGTH_MISMATCH`、`MISSING_TRAILER_CHECKSUM`、`TRAILER_CRC_MISMATCH`、`PAYLOAD_CRC_MISMATCH`、`CODEC_UNSUPPORTED`、`COMPRESSED_DATA_TRUNCATED`（压缩数据截断，如裸 deflate 流缺少结束块，解压抛 `Z_BUF_ERROR/unexpected end of file`）、`COMPRESSED_TRAILING_BYTES`（压缩流在 payload 结束前就正常终止，其后还残留一个或多个完整字节；此时各项 CRC 仍可能全部正确）、`COMPRESSION_FAILED`、`RESTORED_SIZE_MISMATCH`（还原长度与声明不符）、`CONTENT_CRC_MISMATCH`、`DELTA_OPS_MALFORMED`、`DELTA_APPLY_FAILED`、`PARENT_NOT_FOUND`、`RECORD_TRUNCATED`、`BAD_ARCHIVE_HEADER`（归档级致命） |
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
  tmp/                         临时文件（摄取开始时清理）
```

读取时：FULL 解压 blob 得到根内容；DELTA 解压 ops 并沿父链逐段应用。服务**不保留原始上传归档文件**，只保留上述可重建状态；因此原始归档不在手边、服务重启后，仍可查询全部保留版本的内容与不可读状态。

## 7. 参考生成器

- `node dist/cli.js create --profile good --out good.labarc`
  生成 256 MiB 近不可压缩 FULL（确定性伪随机字节，RAW）+ 24 个跨祖先拓扑的 DELTA（每个新增明文 ≤ 64 KiB，循环使用 INSERT/DELETE/REPLACE）。
- `--profile corrupt`：11 个版本的损坏对照矩阵（含第 5 节全部关键类别与隔离分支）。
- `--profile trunc`：完整 v1 + 中途截断的 v2 帧。
- `--profile calib`：8 KiB RAW 根版 + 一条插入 192 MiB 扫描数据的 DELTA（压缩后的整条负载 < 2 MiB）+ 两个从根版派生的小分支；扫描明文按块流式生成、流式压缩，不在内存中物化。
- `--profile trail`：一条 DELTA 的裸 deflate 流合法但 payload 末尾多出恰好一个完整字节（重算全部 CRC 使其仍自洽），外加一个被阻断的子版本和一条从同一完好根版派生、仍可读的旁支。
- `node dist/cli.js inspect <file.labarc>`：逐帧打印头部与各项 CRC/长度校验。

生成器与服务共用 `src/format.ts`、`src/delta.ts`，保证规范、写入、读取三者一致。
