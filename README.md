# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **256 MiB 近不可压缩完整版本** + 任意数量、从**任一较早版本**派生的增量（插入 / 删除 / 替换）；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- 全部状态落盘，**服务重启、原始归档不在手边**后仍可查询内容与不可读状态；
- 单进程服务在 **192 MiB 峰值常驻内存（RSS）** 上限内工作：256 MiB 完整版与含 **192 MiB 替换数据**的压缩增量全程（启动、上传、读回、退出）以及重启后的读回均受同一上限约束，读路径不物化任何版本全文；
- 归档支持 256 MiB 完整版 + 24 个每版新增明文 ≤ 64 KiB 的派生版（终态保留文件逻辑长度之和约 256.5 MiB ≤ 384 MiB），以及一个 **256 MiB 根 + 192 MiB 压缩替换增量**的重型档案；
- 若增量**末条编辑**声明的数据比实际多一个字节（外层帧 CRC / payload CRC / 长度 / 解压全部通过），仍把该版本判为**本版自身损坏**（`DELTA_OPS_MALFORMED`：“data truncated”），其子版本判为 `blocked/PARENT_UNREADABLE` 且 `rootCause` 指向该损坏版本；从完好祖先派生的兄弟分支仍可读。

运行时**零第三方依赖**（仅 Node 内置模块）；TypeScript 仅用于构建。

## 一条对照重放命令（≤ 80 秒）

```bash
npm install        # 仅安装 devDependencies（typescript、@types/node）；安装时间不计入 80s
npm run replay     # 运行 dist/replay.js（dist/ 已随仓库提供）；约 45 秒
```

或使用会先编译再重放的壳脚本（含 `tsc` 构建，整条约 50 秒）：

```bash
./scripts/replay.sh        # 等价于 ./replay.sh
```

该命令会：

1. 在临时数据目录下启动**真实的服务子进程** `node dist/server.js`（回环随机端口）；
2. 生成并流式上传 **256 MiB + 24 派生**的存储上限归档，对全部 25 个版本做**全量 CRC 逐字节读回** + 每版两段 Range 精确比对 + 206/416 语义检查，并用 `/storage` 断言逻辑长度之和 ≤ `384 MiB`；
3. 生成并流式上传**重型档案**：**256 MiB RAW 根版 + 含 192 MiB 替换数据的 DEFLATE 压缩增量**；服务端**从不物化整版**，读路径从磁盘按段流式读；对 v1/v2 做**全量 256 MiB CRC**、对替换中段/未触碰前后缀做**逐字节 oracle 比对**（中段必须是新域字节、前后缀仍是根字节），并检查 206/416；
4. 上传**“末条编辑声明数据 +1 字节”**的重型档案：v2 外层校验全通过但只判 `corrupt/DELTA_OPS_MALFORMED`（自损），v3 判 `blocked` 且 `rootCause=v2`，v4（根分支）全量 CRC 与区间逐字节正确；
5. 上传 **11 版本损坏对照矩阵**（压缩数据截断、末尾校验缺失/错误、还原大小不符、payload CRC 错、父版本损坏导致 blocked、完好祖先分支），逐条断言状态码与原因码；
6. 上传**最后一条记录中途截断**的归档，并发起一次**真实 socket 中途断开**与一次**上传暂停-恢复**并发查询测试；
7. **kill 并重启服务进程**（同一数据目录），再次校验全部内容、范围、重型档案 CRC 与不可读状态；
8. 在**上传后、重读后、重启后**多个时点从子进程 `/proc/<pid>/smaps_rollup` 采样，断言服务进程**峰值 RSS ≤ 192 MiB**；
9. 打印 `REPLAY_OK` 与 `assertions passed: N, failed: 0`，任一断言失败或超过 80 秒预算则 `REPLAY_FAILED` 并以非零码退出。

最近一次实测（本环境 Node v22.23.4 / aarch64 / 8 核）：**207 项断言全部通过，重放本体约 43 s、服务峰值 RSS 约 126 MiB（≤192 MiB），壳脚本含编译约 45 s**。可设置 `LAB_REPLAY_DATA_DIR` 更换数据目录、`REPLAY_VERBOSE=1` 查看服务子进程日志。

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
| **单进程峰值 RSS ≤ 192 MiB** | 读路径按文件段流式读取（`ContentLayout` 只做区间算术），写路径按块落盘、压缩/解压有界；无整版缓存 | 子进程 `/proc/<pid>/smaps_rollup` 采样，上传后/重读后/重启后多点断言 |
| **含 192 MiB 替换数据的压缩增量可完整读回** | 增量 ops 数据以独立段存放，与根 blob 组合成零拷贝布局；范围读只拷贝请求字节 | 重型档案 v2 全量 256 MiB CRC + 中段/前后缀逐字节 oracle 比对 |
| **末条编辑多声明 1 字节：区分自损与后代受阻** | 外层帧/payload CRC/长度/解压通过后，ops 解码发现短数据 → 本版 `corrupt/DELTA_OPS_MALFORMED`；子版 `blocked` + `rootCause` | 重型 over-declared 档案 v2/v3/v4 |
| 80 秒内对照重放命令 | `npm run replay` / `./scripts/replay.sh` | 实测壳体约 45 秒 |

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
│   ├── format.ts           # 魔数/头/帧编解码、压缩、错误码
│   ├── delta.ts            # 增量操作编码 + SegmentedContent（构建/预言用内存模型）
│   ├── layout.ts           # 文件段内容布局（ContentLayout）+ 流式 ops 解码
│   ├── bytes.ts            # 暂停流/文件的按块读取器 ByteReader / readFileChunks
│   ├── inflate.ts          # 有界流式 inflate 的分块解码源 PieceSource
│   ├── store.ts            # 持久化布局、原子 JSON、逻辑长度统计（无整版缓存）
│   ├── content.ts          # 文件段布局还原、流式 CRC、不可读分类/根因解析
│   ├── ingest.ts           # 流式帧读取、payload 落盘校验、逐记录原子提交
│   ├── server.ts           # HTTP 路由、Range、206/409/416、启动入口
│   ├── builder.ts          # good/corrupt/trunc/pause/heavy/heavy-over 生成器与预言
│   ├── replay.ts           # 对照重放编排（207 项断言）
│   └── cli.ts              # labarc create/inspect 命令行工具
└── dist/                   # tsc 编译产物（npm run build 生成，已随交付构建）
```

## 存储设计要点

朴素实现若为 25 个版本各保存一份 256 MiB 还原结果将达约 6.4 GiB；若读路径把任一版本物化成整块 Buffer，256 MiB 根版 + 192 MiB 增量就足以撑爆 192 MiB 的内存上限。本服务：

1. 每个归档只保留**一个 FULL 的已验证 payload**（近不可压缩数据 RAW/DEFLATE 均约 256 MiB）；
2. 每个 DELTA 只保留**已验证的操作数据**（压缩增量则存解压后的 ops 数据，本场景小增量最大约 57 KiB，重型替换增量约 192 MiB）；
3. 读取时沿父链构建**文件段布局**（`ContentLayout`）：每个段只是「哪个 blob、从哪字节、多长」的描述，布局运算是零拷贝的区间算术，256 MiB 主体与 192 MiB 替换段都只是段引用；范围读从磁盘**按 1 MiB 块流式输出**，全量 CRC 按段增量计算，**内存峰值与版本大小无关**；
4. 上传时请求体**逐块落盘**：RAW 直接拷贝、DEFLATE 以有界 `PieceSource` 流式解压，`decodeOpsStream` 只把每个 op 的 data 顺序写入 ops 文件，全程不缓存整帧；
5. 元数据为每版本一个小 JSON（原子 rename 发布），其中持久化 ops 段的文件偏移，重启后无需重新解压归档即可重建布局。

因此 `replay-good` 目录实测逻辑长度 `268,973,653` 字节（**256.513 MiB**，51 个文件），距离 384 MiB 上限有充足余量；重型 `replay-heavy` 目录约 448 MiB（根 256 MiB + 替换 192 MiB），但两者运行时峰值 RSS 都远低于 192 MiB。

## 开发与自检

```bash
npm run typecheck   # 仅类型检查
npm run build       # 编译
npm run replay      # 完整对照重放（退出码 0 即全部通过）
npm run cli -- inspect /tmp/good.labarc
```

重放脚本本身也是最完整的行为测试：它不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process` 与编译后的服务。
