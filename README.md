# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **256 MiB 近不可压缩完整版本** + 任意数量、从**任一较早版本**派生的增量（插入 / 删除 / 替换）；
- **LABARC/2 公开分块压缩格式（LCK1）**：完整版本可按 **1 MiB 明文块**分块独立 deflate + 逐块双 CRC；单块截断而其余块可定位时，维护端经诊断接口精确查出待补块，**错误补件（错块/错索引/坏字节）一律 409 拒绝且不改盘**；正确补块后服务重启，原受阻后代按各自校验恢复范围读或报告自身损坏，其它分支照常可读；32 MiB/32 块场景下单块修复的维护端累计上行实测约 **1.00 MiB ≤ 2 MiB**；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- 全部状态落盘，**服务重启、原始归档不在手边**后仍可查询内容与不可读状态；
- 256 MiB 完整版 + 24 个每版新增明文 ≤ 64 KiB 的派生版，终态服务保留文件逻辑长度之和实测约 **256.5 MiB ≤ 384 MiB**。

运行时**零第三方依赖**（仅 Node 内置模块）；TypeScript 仅用于构建。**LABARC/1 旧格式继续完整可读。**

## 一条对照重放命令（≤ 80 秒）

```bash
npm install        # 仅安装 devDependencies（typescript、@types/node）；安装时间不计入 80s
npm run replay     # 运行 dist/replay.js：自动构建产物已随仓库提供；约 11 秒
```

或使用会先编译再重放的壳脚本（含 `tsc` 构建，整条约 14 秒）：

```bash
./scripts/replay.sh        # 等价于 ./replay.sh
```

该命令会：

1. 在临时数据目录下启动**真实的服务子进程** `node dist/server.js`（回环随机端口）；
2. 生成并流式上传 **256 MiB + 24 派生**的存储上限归档，对全部 25 个版本做**全量 CRC 逐字节读回** + 每版两段 Range 精确比对 + 206/416 语义检查；
3. 上传 **11 版本损坏对照矩阵**（压缩数据截断、末尾校验缺失/错误、还原大小不符、payload CRC 错、父版本损坏导致 blocked、完好祖先分支），逐条断言状态码与原因码；
4. 上传**最后一条记录中途截断**的归档，并发起一次**真实 socket 中途断开**与一次**上传暂停-恢复**并发查询测试；
5. 通过 `/storage` 断言该归档保留文件逻辑长度之和 ≤ `384 MiB`；
6. **kill 并重启服务进程**（同一数据目录），再次校验全部内容、范围与不可读状态；
7. 打印 `REPLAY_OK` 与 `assertions passed: N, failed: 0`，任一断言失败或超过 80 秒预算则 `REPLAY_FAILED` 并以非零码退出。

最近一次实测（本环境 Node v22.23.4 / aarch64 / 8 核）：**165 项断言全部通过，重放本体约 12.5 s，壳脚本含编译约 13.8 s**。可设置 `LAB_REPLAY_DATA_DIR` 更换数据目录、`REPLAY_VERBOSE=1` 查看服务子进程日志。

## 好坏补件对照命令（LABARC/2 分块压缩，≤ 80 秒）

```bash
npm install        # 仅安装 devDependencies（typescript、@types/node）；安装时间不计入 80s
./scripts/repair-replay.sh        # 构建 + 运行 dist/repair-replay.js；或 npm run repair-replay
```

该命令在临时数据目录（默认 `.repair-data/`，可用 `LAB_REPAIR_DATA_DIR` 更换）下启动**真实服务子进程**，跑完题目要求的完整好坏补件对照（最近实测 **91 项断言全部通过，重放本体约 4.2–4.8 s，壳脚本含 tsc 约 6 s**）：

1. 生成并流式上传 **32 MiB 近不可压缩完整版本**（确定性伪随机，按 **1 MiB 明文分 32 块**，LCK1 容器、每块独立裸 deflate + 块 CRC/明文 CRC）+ v2/v3/v4 后代链（含 v1→v2→v4 深链）、独立 RAW 分支 v5→v6、以及稍后被注入自身损坏的 v7；同一计划分别上传到 `repair-good` 与 `repair-bad` 两个归档；另上传一个**上传时即截断 chunk #2** 的 4 MiB 小归档验证摄取分类；
2. **停服后在盘上注入损坏**：把 `blobs/1.bin` 中 chunk #7 的 deflate 尾部截去 96 B 并重建目录（其余 31 块字节不变、仍由目录绝对偏移定位），同时翻转 `blobs/7.bin` 一个字节（后代自身损坏）；
3. **重启服务**（同一数据目录，冷缓存）；
4. **坏件对照臂**：`GET .../versions/1/chunks` 精确返回 `badIndexes=[7]`、`state=deflate-truncated`、原因 `CHUNK_DEFLATE_TRUNCATED`，v2 为 `blocked` 且 `rootCause` 指向 v1/chunk 原因；随后三类错误补件全部被拒且 blob CRC 不变——
   - 把**别的索引的正品块**投给 chunk #7 → `409 CHUNK_REPAIR_VERIFY_FAILED`（明文 CRC 身份门）；
   - 1 MiB 随机字节投给 chunk #7 → `409 CHUNK_REPAIR_VERIFY_FAILED`；
   - 把正确的 chunk #7 投给健康的 chunk #8（补错索引）→ `409 CHUNK_NOT_DAMAGED`；
5. **好件修复臂（带上行计量）**：计量窗口从诊断 GET 开始到修复 PUT 完成；上传唯一正确的 chunk #7（请求体 `1,048,898 B`），服务校验通过后重建出与原上传**逐字节相同**的容器（`matchesRecordPayload=true`），原子换 blob、v1 恢复 readable，并广度优先复验子树：v2/v3/v4 恢复且全量 CRC + 多段 Range 与预言机逐字节一致，v7 按自身校验结果发布 `corrupt/PAYLOAD_CRC_MISMATCH`（content 409 且 `rootCause=null`），独立分支 v5/v6 全程 206/CRC 正确；
6. 断言计量窗口**维护端累计上行 ≤ 2 MiB**（实测 `1,049,175 B ≈ 1.0006 MiB`）；
7. **再次 kill 并重启**服务复检：修复后的 v1/后代/范围、v7 自身损坏、v6 独立分支、坏臂仍为 chunk #7 且后代 blocked、上传期坏块分类与归档列表全部从磁盘保持；
8. 打印 `REPAIR_REPLAY_OK` 与 `assertions passed: 91, failed: 0`；任一断言失败或超过 80 秒预算则 `REPAIR_REPLAY_FAILED` 并非零退出。

公开格式与补件协议见 **[docs/FORMAT2.md](docs/FORMAT2.md)** 与 **[docs/API.md](docs/API.md) 第 5 节**；也可用 CLI 自行生成/检查：

```bash
npm run cli -- create --profile chunked --out /tmp/chunked.labarc
npm run cli -- inspect /tmp/chunked.labarc     # 逐块打印目录与诊断
```

## 启动服务

```bash
npm install
npm run build
npm start                 # 默认 http://127.0.0.1:8787，数据目录 ./data
# 或自定义：
PORT=9000 HOST=127.0.0.1 LAB_ARCHIVE_DATA_DIR=/var/lib/labarc npm start
```

健康检查：`curl http://127.0.0.1:8787/health`。

### 用自带工具生成并上传归档

```bash
npm run cli -- create --profile good --out /tmp/good.labarc
curl -X PUT --data-binary @/tmp/good.labarc \
  http://127.0.0.1:8787/api/v1/archives/demo-good/archive

# 按版本 + 字节范围读取还原后的内容
curl -r 0-65535 \
  http://127.0.0.1:8787/api/v1/archives/demo-good/versions/25/content -o v25-head.bin

# 查看版本状态 / 损坏根因 / 存储占用
curl http://127.0.0.1:8787/api/v1/archives/demo-good
curl http://127.0.0.1:8787/api/v1/archives/demo-good/versions/4
curl http://127.0.0.1:8787/api/v1/archives/demo-good/storage
```

完整接口见 **[docs/API.md](docs/API.md)**；公开二进制格式见 **[docs/FORMAT.md](docs/FORMAT.md)**。

## 需求与实现对照

| 需求 | 实现 | 重放覆盖 |
|---|---|---|
| TypeScript + Node 本地可启动服务 | `src/server.ts`（`npm start` → `dist/server.js`），零运行时依赖 | 重放以子进程启动真实服务 |
| HTTP 流式上传 | 长度前缀帧解析 + 暂停模式 `read()` 精确读取，逐记录落盘校验，不全量缓冲归档 | 256 MiB 分块流式 PUT；暂停/中断测试 |
| 按版本 + 字节范围读取还原内容 | 父链还原 + 分段内容模型；支持 `Range` 头与 `start/length/end` 查询，200/206/416 | 25 版全量 CRC + 每版 Range 精确比对 |
| 完整版本 + 任一较早版本派生 | 格式含 `parentId`，拓扑支持任意早祖先；参考归档含 12→3、18→1、19→7、23→12、24→2、25→22 等跨支 | good 档案 24 派生全部读回一致 |
| 增量插入/删除/替换 | 21 字节定长操作头 + 顺序语义；分段模型零大拷贝应用 | 24 版循环三类操作；损坏矩阵含多操作 |
| 暂停时已验版本可查、未验不可读 | 每记录验证通过后原子发布 JSON；异步事件循环并发服务 GET | pause 测试 5 项断言 |
| 压缩截断 / 缺末尾校验 / 大小不符 → 不可读 | 帧 CRC、payload CRC、inflate（映射 `COMPRESSED_DATA_TRUNCATED`）、`restoredSize`、content CRC 全链路 | corrupt v3/v6/v7/v8 |
| 区分自身损坏 vs 父不可读 | `corrupt` 与 `blocked` 两态 + reason + `blockedBy` + `rootCause`；409 响应分类 | v3 corrupt、v4 blocked 且 rootCause=v3 |
| 损坏后完好祖先分支可读 | 帧边界独立；分支 parent 指向 readable 祖先即独立还原 | v5（parent=v1）、v9、v11 范围/CRC |
| 最后记录中途断开保留此前版本 | 半截帧分类 `RECORD_TRUNCATED`；socket abort 测试；已提交文件原子落盘 | trunc 档案 + 真实 abort |
| 重启 + 原归档不在手边仍可查 | 纯文件持久化（`archive.json`/`versions/*.json`/`blobs/*.bin`），无外部数据库、不保留原归档 | kill→重启子进程后全套复检 |
| 存储 ≤ 384 MiB | 只存已验证 payload（256 MiB 主体 + 每增量几十 KiB）+ 元数据；不物化每版全文 | `/storage` 实测 256.51 MiB；重放断言 |
| 80 秒内对照重放命令 | `npm run replay` | 实测约 11–14 秒 |
| 公开分块压缩格式（完整版本，1 MiB 块） | **LABARC/2** 魔数 + `codec=2` LCK1 容器：24 B 头 + 32 B/块目录（绝对偏移/长度/压缩 CRC/明文 CRC/表 CRC）+ 独立 raw-deflate 块；规范见 `docs/FORMAT2.md` | repair-replay 上传 32 MiB/32 块全量可读；CLI `chunked`/`inspect` |
| 单块截断、其余块可定位 → 查出补哪块 | 目录绝对偏移 + 逐块诊断 `GET .../chunks`，返回 `badIndexes/firstBadIndex/state/reason`；摄取与诊断两条路径 | 好/坏两臂均断言精确命中 chunk #7；上传期 chunk #2 分类 |
| 补错块不能放行 | 补件须过 `plainLength/plainCrc32` 身份门 + 重建后整版 `restoredSize/contentCrc32`；健康块索引拒绝 `CHUNK_NOT_DAMAGED`；失败不改盘 | 错索引正品块/别块正品/随机字节三类 409，blob CRC 前后不变 |
| 重启后补对块，受阻后代按各自校验恢复或自报损坏，其他分支可读 | 补件原子重建容器 → 子树按 BFS 从磁盘重读 delta blob 全量复验；好后代转 readable，自身损坏转 `corrupt/<自身原因>`；独立根分支不触碰；状态全落盘 | 两次重启后复检：v2/v3/v4 CRC+Range、v7 `PAYLOAD_CRC_MISMATCH`、v5/v6 精确、坏臂保持 |
| 32 MiB 近不可压缩、单块损坏修复上行 ≤ 2 MiB | 只上传一个压缩块（实测 1,048,898 B ≈ 1.0003 MiB）；计量客户端统计查询→修复窗口 socket 上行 | 实测累计 1,049,175 B ≈ 1.0006 MiB，断言 ≤ 2,097,152 B |
| 旧格式仍可读 | 归档头解析同时接受 `LABARC1`/major=1 与 `LABARC2`/major=2；codec 0/1 路径不变 | 原 `npm run replay` 165 项断言全绿（含 256 MiB LABARC/1） |
| 80 秒内好坏补件对照命令 | `./scripts/repair-replay.sh`（`npm run repair-replay`） | 91 项断言，本体约 4.2–4.8 s、含编译约 6 s |

## 目录结构

```
/workspace
├── package.json            # 脚本与 devDependencies（无运行时依赖）
├── tsconfig.json
├── replay.sh               # 根目录便捷入口 → scripts/replay.sh（LABARC/1 全量对照）
├── repair-replay.sh        # 根目录便捷入口 → scripts/repair-replay.sh（LABARC/2 好坏补件对照）
├── scripts/
│   ├── replay.sh           # 构建 + 运行对照重放（交付的 LABARC/1 一条命令）
│   └── repair-replay.sh    # 构建 + 运行好坏补件对照（交付的分块修复一条命令）
├── docs/
│   ├── FORMAT.md           # 公开归档格式 LABARC/1 规范（含 codec=2 指引）
│   ├── FORMAT2.md          # 公开 LABARC/2 + LCK1 分块压缩/块级补件规范
│   └── API.md              # HTTP 接口说明（含第 5 节分块诊断/补件）
├── src/
│   ├── crc.ts              # CRC-32（原生 zlib.crc32 优先，表驱动兜底，流式）
│   ├── format.ts           # 魔数/头/帧编解码、压缩、错误码（LABARC/1 + LABARC/2）
│   ├── chunked.ts          # LCK1 分块容器编码/逐块诊断/截断注入/单块重建
│   ├── delta.ts            # 增量操作编码 + SegmentedContent 分段模型
│   ├── store.ts            # 持久化布局、原子 JSON、blob LRU、逻辑长度统计
│   ├── content.ts          # 父链还原（含分块根的多段还原）、不可读分类/根因解析
│   ├── ingest.ts           # 流式帧读取、逐记录验证与提交（含 chunked FULL 分类）
│   ├── repair.ts           # 块诊断对账、单块补件校验/原子替换、子树复验
│   ├── server.ts           # HTTP 路由、Range、206/409/416、chunks 诊断/补件路由
│   ├── builder.ts           # good/corrupt/trunc 与 chunked/chunked-corrupt 生成器和预言
│   ├── replay.ts           # LABARC/1 对照重放编排（165 项断言）
│   ├── repair-replay.ts    # LABARC/2 好坏补件对照编排（91 项断言 + 上行计量）
│   └── cli.ts              # labarc create/inspect 命令行工具（含 chunked 逐块检查）
└── dist/                   # tsc 编译产物（npm run build 生成）
```

## 存储设计要点

朴素实现若为 25 个版本各保存一份 256 MiB 还原结果将达约 6.4 GiB。本服务：

1. 每个归档只保留**一个 FULL 的已验证 payload**（近不可压缩数据 RAW/DEFLATE 均约 256 MiB）；
2. 每个 DELTA 只保留**压缩后的操作流**（本场景实测最大约 57 KiB）；
3. 读取时沿父链用分段模型还原：256 MiB 主体始终是同一个共享 Buffer 段，小编辑只切分/插入小段，范围读仅拷贝请求字节；
4. 元数据为每版本一个小 JSON（原子 rename 发布）。

因此 `replay-good` 目录实测逻辑长度 `268,971,094` 字节（**256.511 MiB**，51 个文件），距离 384 MiB 上限有充足余量。

## 开发与自检

```bash
npm run typecheck   # 仅类型检查
npm run build       # 编译
npm run replay      # LABARC/1 完整对照重放（退出码 0 即全部通过，165 项）
npm run repair-replay   # LABARC/2 好坏补件对照（退出码 0 即全部通过，91 项，约 5 s）
./scripts/repair-replay.sh   # 先 tsc 构建再跑上面的补件对照（交付的一条命令，约 6 s）
npm run cli -- inspect /tmp/good.labarc
npm run cli -- create --profile chunked --out /tmp/chunked.labarc
npm run cli -- inspect /tmp/chunked.labarc
```

重放脚本本身也是最完整的行为测试：它不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process` 与编译后的服务。`repair-replay` 额外用计数 HTTP 客户端在真实 socket 上计量维护端上行字节，并直接在服务数据目录注入盘上损坏（模拟存储截断/位腐烂），再通过公开 HTTP 接口完成诊断与补件。
