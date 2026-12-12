# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **256 MiB 近不可压缩完整版本** + 任意数量、从**任一较早版本**派生的增量（插入 / 删除 / 替换）；
- **校准场景**：8 KiB 根版上一条增量可插入 **192 MiB 扫描数据**，裁出 ≤ 8 KiB 复核窗口按范围读回（含重启后首次读取），整条压缩负载 **< 2 MiB**；
- DELTA 压缩流按**严格结束边界**校验：压缩流结束后哪怕只多出一个完整字节（即使各项 CRC 全对）也判该版本损坏、阻断其子版，同批从完好祖先派生的旁支仍可读；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- 全部状态落盘，**服务重启、原始归档不在手边**后仍可查询内容与不可读状态；
- 256 MiB 完整版 + 24 个每版新增明文 ≤ 64 KiB 的派生版，终态服务保留文件逻辑长度之和实测约 **256.5 MiB ≤ 384 MiB**；
- 对“一条 192 MiB 校准增量 + 两个小分支”的归档，参与摄取/读回的**每个服务进程从启动到退出的峰值 RSS（内核 VmHWM）≤ 160 MiB**（实测约 100–135 MiB）。

运行时**零第三方依赖**（仅 Node 内置模块）；TypeScript 仅用于构建。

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
3. 上传**校准归档**：8 KiB 根版 + 一条插入 192 MiB 扫描数据、压缩负载 < 2 MiB 的增量 + 两个小分支；断言复核窗口/深区间/跨界区间按范围精确读回、保留负载 < 4 MiB，并检查服务进程峰值 RSS；
4. 上传**末尾多余字节**归档：压缩流合法但 payload 末尾恰好多一个完整字节（CRC 全对），断言该版本 `corrupt/COMPRESSED_TRAILING_BYTES`、其子版 blocked、同根旁支仍可读；
5. 上传 **11 版本损坏对照矩阵**（压缩数据截断、末尾校验缺失/错误、还原大小不符、payload CRC 错、父版本损坏导致 blocked、完好祖先分支），逐条断言状态码与原因码；
6. 上传**最后一条记录中途截断**的归档，并发起一次**真实 socket 中途断开**与一次**上传暂停-恢复**并发查询测试；
7. 通过 `/storage` 断言保留文件逻辑长度之和 ≤ `384 MiB`（校准归档另断言 < 4 MiB）；
8. **kill 并重启服务进程**（同一数据目录），再次校验全部内容、范围与不可读状态，包括校准版重启后的**首次读取**；并对重启前后两个服务进程分别断言峰值 RSS（VmHWM）≤ **160 MiB**；
9. 打印 `REPLAY_OK` 与 `assertions passed: N, failed: 0`，任一断言失败或超过 80 秒预算则 `REPLAY_FAILED` 并以非零码退出。

最近一次实测（本环境 Node v22.23.4 / aarch64 / 8 核）：**200 项断言全部通过，重放本体约 27–30 s**。可设置 `LAB_REPLAY_DATA_DIR` 更换数据目录、`REPLAY_VERBOSE=1` 查看服务子进程日志。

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
| 压缩流结束后多余完整字节 → 判损坏（CRC 全对也拒） | 流式 inflate 精确比对已消费字节数与 `payloadLength`，映射 `COMPRESSED_TRAILING_BYTES`；阻断子版、旁支可读 | trail 档案：v2 corrupt、v3 blocked、v4 readable |
| 8 KiB 根版插入 192 MiB 扫描、负载 < 2 MiB、≤ 8 KiB 复核窗口 | 大帧分块落盘 + 流式 delta 应用 + 文件化分段；范围读只取涉及区间，重启后首次读取同路径 | calib 档案多区间精确比对 + 重启首读 |
| 每服务进程峰值 RSS ≤ 160 MiB | 背压读取、spool 落盘、文件句柄池、blob 缓存上限；VmHWM 实测约 100–135 MiB | 重启前后两个进程分别断言 |
| 区分自身损坏 vs 父不可读 | `corrupt` 与 `blocked` 两态 + reason + `blockedBy` + `rootCause`；409 响应分类 | v3 corrupt、v4 blocked 且 rootCause=v3 |
| 损坏后完好祖先分支可读 | 帧边界独立；分支 parent 指向 readable 祖先即独立还原 | v5（parent=v1）、v9、v11 范围/CRC |
| 最后记录中途断开保留此前版本 | 半截帧分类 `RECORD_TRUNCATED`；socket abort 测试；已提交文件原子落盘 | trunc 档案 + 真实 abort |
| 重启 + 原归档不在手边仍可查 | 纯文件持久化（`archive.json`/`versions/*.json`/`blobs/*.bin`），无外部数据库、不保留原归档 | kill→重启子进程后全套复检 |
| 存储 ≤ 384 MiB | 只存已验证 payload（256 MiB 主体 + 每增量几十 KiB）+ 元数据；不物化每版全文 | `/storage` 实测 256.51 MiB；重放断言 |
| 80 秒内对照重放命令 | `npm run replay` | 实测约 27–30 秒（200 项断言） |

## 目录结构

```
/workspace
├── package.json            # 脚本与 devDependencies（无运行时依赖）
├── tsconfig.json
├── replay.sh               # 根目录便捷入口 → scripts/replay.sh
├── scripts/replay.sh       # 构建 + 运行对照重放（交付的一条命令）
├── docs/
│   ├── FORMAT.md           # 公开归档格式 LABARC/1 规范
│   └── API.md              # HTTP 接口说明
├── src/
│   ├── crc.ts              # CRC-32（原生 zlib.crc32 优先，表驱动兜底，流式）
│   ├── format.ts           # 魔数/头/帧编解码、压缩、错误码（含 COMPRESSED_TRAILING_BYTES）
│   ├── inflate.ts          # 严格流式 inflate：背压 + 精确消费字节数（结尾多余字节检测）
│   ├── spill.ts            # 大帧 spool 与大插入数据的落盘文件（分块、显式位置读）
│   ├── delta.ts            # 增量操作编码、流式应用器 + 文件/内存混合 SegmentedContent
│   ├── store.ts            # 持久化布局、原子 JSON、blob 缓存上限、文件句柄池、逻辑长度统计
│   ├── content.ts          # 父链流式还原、不可读分类/根因解析
│   ├── ingest.ts           # 背压式帧读取、大帧分块落盘、逐记录验证与提交
│   ├── server.ts           # HTTP 路由、Range、206/409/416、/debug/memory、启动入口
│   ├── builder.ts          # good/corrupt/trunc/pause/calib/trail 参考归档生成器与预言
│   ├── replay.ts           # 对照重放编排（200 项断言，含 160 MiB RSS 预算）
│   └── cli.ts              # labarc create/inspect 命令行工具
└── dist/                   # tsc 编译产物（npm run build 生成，已随交付构建）
```

## 内存与流式设计要点（160 MiB RSS 预算）

朴素实现会把 256 MiB 上传帧 `Buffer.concat` 成整帧（瞬时约 512 MiB），或把 192 MiB 解压结果整体物化，都会击穿 160 MiB。本服务在摄取与读回两侧都保持分块、有界：

1. **背压式帧读取**：请求流保持 paused 模式，只以 ≤ 64 KiB 的有界 hint 拉取，TCP/HTTP 反压真实生效，socket 不会囤下整帧；
2. **大帧分块落盘**：≥ 1 MiB 的帧体写入临时 spool 文件，帧/payload CRC 增量累计；验证通过后只把 payload 区间以 256 KiB 块拷贝为保留 blob，全程没有整帧内存副本；
3. **流式 delta 校验**：inflate 输出直接喂给操作流解析器，边解析边应用；超过 256 KiB 的插入/替换数据落 spool，分段内容以“文件 + 偏移 + 长度”引用；
4. **文件化根版与段**：大 RAW 根版不再读入内存，读取时通过引用计数的文件句柄按位置分块读；HTTP 响应结束即释放本次还原的 spool 与句柄；
5. **严格压缩边界**：流式 inflate 记录已消费输入字节数，流结束后残留任何字节都判 `COMPRESSED_TRAILING_BYTES`；
6. blob 缓存设总预算与单 blob 上限，超大 payload 只落盘不驻留。

内核口径的峰值常驻内存（`/proc/<pid>/status` 的 VmHWM）在完整重放中实测约 100–135 MiB。注意本环境 Node 的 `getrusage().ru_maxrss` 会因文件 IO 高估（约 320 MiB），并非真实驻留峰值，因此重放以 VmHWM 为准（`/debug/memory` 同时给出两者）。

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
npm run replay      # 完整对照重放（退出码 0 即全部通过）
npm run cli -- inspect /tmp/good.labarc
```

重放脚本本身也是最完整的行为测试：它不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process` 与编译后的服务。
