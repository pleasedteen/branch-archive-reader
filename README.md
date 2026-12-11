# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **1 MiB 原版（FULL）** 同时承载两类仪器归档：
  - **类别一 `inst-small`**：1 MiB 原版 + 24 个派生编辑，全部增量**压缩后载荷合计 1.437 MiB（< 4 MiB）**；
  - **类别二 `inst-big`**：1 MiB 原版 + **单次 192 MiB INSERT**（近不可压缩确定性仪器样本），随后 6 个小编辑继续修改这段 192 MiB 内容（含 64/128 MiB 深偏移与编辑点）；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- 全部状态落盘，**服务重启、原始归档不在手边**后仍可查询内容与不可读状态；
- **单进程服务每次启动到退出的峰值 RSS ≤ 160 MiB**：192 MiB 单条插入全程分块流式处理、大操作数据落 spool 文件、范围读/CRC 以 1 MiB 块经 `pread` 触盘，绝不在服务进程内物化整个 192 MiB。

运行时**零第三方依赖**（仅 Node 内置模块）；TypeScript 仅用于构建。

## 一条对照重放命令（≤ 80 秒）

```bash
npm install        # 仅安装 devDependencies（typescript、@types/node）；安装时间不计入 80s
./replay.sh        # = npm run build && node dist/replay.js（根目录快捷入口）
```

或分步：

```bash
npm run build
npm run replay     # 运行 dist/replay.js 仪器对照（自动构建产物亦可直接使用）
```

`scripts/replay.sh` 会先 `tsc` 编译，再运行 `dist/replay.js`。该命令在临时数据目录（默认 `/workspace/.instrument-data`，可用 `LAB_REPLAY_DATA_DIR` 更换）下：

1. 用共享的确定性 **1 MiB 原版**与共享的 **192 MiB 插入样本**生成三个归档：`inst-small`、`inst-big`、`inst-offbyone`（生成约 6 s）；
2. 启动**真实服务子进程** `node dist/server.js`（回环随机端口，单进程），以流式 PUT 上传全部归档；
3. 校验上传报告计数：`inst-small` 25/25 readable；`inst-big` 8/8 readable；`inst-offbyone` 9 条 = 7 readable + **v5 corrupt** + **v6 blocked**；
4. 对全部可读版本做**全量流式 CRC 逐字节读回**（驱动侧以同语义分段模型为预言机），并对每个版本执行多段 Range 精确比对（206 + `Content-Range`），覆盖 1 MiB 原版头、1 MiB/192 MiB 边界、64/96/128/150 MiB 深窗口、各编辑点与尾段；
5. 对 `inst-offbyone` 做题设故障的逐条断言：
   - 仅末条编辑 **v5** 的头字段 `restoredSize` 被改为真实值 **+1**，而头 CRC 与帧尾 CRC 均按篡改后内容重算、payload/payloadCRC/contentCRC 全部保持真实 → 服务在大小校验处判定 **v5 自身 `corrupt / RESTORED_SIZE_MISMATCH`**，详情消息同时给出 `restores to <真实值>` 与 `declares <真实值+1>`；
   - 其子版 **v6**（parent=v5，帧本身合法）标记 **`blocked / PARENT_UNREADABLE`**，`blockedBy={5,RESTORED_SIZE_MISMATCH}`，详情 `rootCause` 解析到 v5；`GET .../v6/content` 返回 409 且携带同一 rootCause；
   - 后续完好旁支 **v7→v8→v9** 从最后一个完好祖先 **v4** 派生（流中位于 v6 之后），全部 readable，全量 CRC 与深偏移 Range 与预言机逐字节一致；
6. 通过 `/storage` 断言类别一压缩增量合计 `< 4 MiB` 且顶层 blob 字节恰为 `1 MiB + 压缩增量之和`；断言两个大类归档都存在 `blobs/spool/2.op0.bin` 且大小恰为 **192 MiB**；
7. 以 25 ms 间隔采样 `/proc/<pid>/status` 的 **VmHWM**（内核维护的生命周期峰值 RSS），并以 `/health` 自报的 VmHWM 交叉核对，断言**每一个服务进程 incarnation 的峰值 RSS ≤ 160 MiB**；
8. **SIGTERM kill 并重启服务进程**（同一数据目录），重跑全部状态/原因/rootCause 矩阵、v5/v6 故障三元组、类别一全量 CRC、大类 v2/v8 与坏档 v2/v9 全量 CRC、全部 Range 探针与重启后最深窗口；再次断言第二个 incarnation 的 RSS；
9. 打印 `REPLAY_OK` 与 `assertions passed: 546, failed: 0`；任一断言失败或重放本体超过 80 s 预算则打印 `REPLAY_FAILED` 并以非零码退出。

最近一次本环境实测（Node v22.23.4 / linux aarch64 / 8 核）：`time ./replay.sh` 整条约 **21.0 s**（含 `tsc` 构建；冷缓存首次独立运行重放本体约 **30.4 s**），**546 项断言全部通过**；两个服务 incarnation 的 VmHWM 峰值分别约 **122.9 MiB / 108.4 MiB**（多次运行区间约 123–129 / 107–108 MiB），距 160 MiB 上限均有余量。可设 `REPLAY_VERBOSE=1` 查看服务子进程日志。

> 另有覆盖旧存储上限场景（256 MiB 完整版 + 24 派生、11 版本损坏矩阵、真实 socket 中断、暂停-恢复、384 MiB 存储断言）的完整回归：`npm run replay:legacy`（165 项断言，约 18 s；同样运行在重构后的流式引擎上并全部通过）。

## 启动服务

```bash
npm install
npm run build
npm start                 # 默认 http://127.0.0.1:8787，数据目录 ./data
# 或自定义：
PORT=9000 HOST=127.0.0.1 LAB_ARCHIVE_DATA_DIR=/var/lib/labarc npm start
```

健康检查（含服务自身 VmRSS/VmHWM）：`curl http://127.0.0.1:8787/health`。

### 用自带工具生成并上传两类归档

```bash
npm run cli -- create --profile inst-small --out /tmp/inst-small.labarc
npm run cli -- create --profile inst-big    --out /tmp/inst-big.labarc
npm run cli -- create --profile inst-bad    --out /tmp/inst-bad.labarc

curl -X PUT --data-binary @/tmp/inst-big.labarc \
  http://127.0.0.1:8787/api/v1/archives/inst-big/archive

# 按版本 + 字节范围读取还原后的内容（深偏移位于 192 MiB 插入段内）
curl -r $((1024*1024 + 128*1024*1024))-$((1024*1024 + 128*1024*1024 + 65535)) \
  http://127.0.0.1:8787/api/v1/archives/inst-big/versions/8/content -o deep.bin

curl http://127.0.0.1:8787/api/v1/archives/inst-offbyone/versions/5   # 自身损坏 +1
curl http://127.0.0.1:8787/api/v1/archives/inst-offbyone/versions/6   # blocked, rootCause=v5
curl http://127.0.0.1:8787/api/v1/archives/inst-small/storage
```

完整接口见 **[docs/API.md](docs/API.md)**；公开二进制格式见 **[docs/FORMAT.md](docs/FORMAT.md)**。

## 需求与实现对照

| 需求 | 实现 | 重放覆盖 |
|---|---|---|
| 两类仪器归档：增量压缩后 < 4 MiB | `src/instrument.ts` 的 `inst-small`：1 MiB 原版 + 24 编辑，压缩 DELTA 合计实测 1.437 MiB；构建期与 `/storage` 双重断言 `< 4 MiB` | run-1/run-2 全 25 版 CRC + Range |
| 单次插入 192 MiB，后续编辑该段 | `inst-big` v2 为单条 INSERT 恰好 `192 MiB`（高熵样本、deflate level 1，线载约 192 MiB）；v3–v8 在 0.20–0.95 相对深度做 replace/insert/delete | 8 版全量 CRC；64/128 MiB 深窗、边界、编辑点 Range |
| 完整记录可校验、按范围读回 | 摄取时帧 CRC→payload CRC→流式 inflate→还原大小→内容 CRC→父链模型全链路；读取走同一分段语义 | 546 项断言；全量 CRC + 每版多段 Range 逐字节比对 |
| 末条编辑声明新字节数比实际多一 | 仅篡改 v5 头 `restoredSize=真实+1` 并重算 headerCrc/frameCrc；其余校验真实 | 断言 `corrupt/RESTORED_SIZE_MISMATCH`、消息含真实值与 +1 声明值、409 信封 |
| 该版自身损坏 | 大小不符在内容 CRC 之前分类为版本自身 `corrupt`（区别于父不可读） | v5 状态/原因/详情/409 |
| 其子版受阻 | v6 parent=v5（corrupt）→ `blocked/PARENT_UNREADABLE` + `blockedBy` + 沿链 `rootCause=v5` | v6 状态、blockedBy、rootCause、409 |
| 后续完好旁支仍可读 | v7→v8→v9 从最后完好祖先 v4 派生，流内位于 v6 之后；帧边界独立 | v7–v9 CRC + 深窗 Range，重启后复检 |
| 用 1 MiB 原版接收两类归档 | 三个归档的 v1 均为同一个确定性 1 MiB RAW FULL（`instrumentBase()` 单例） | 三档归档 v1 头/范围/CRC 一致 |
| 重启后复核结果一致 | 纯文件持久化（`archive.json`/`versions/*.json`/`blobs/*.bin`/`blobs/spool/*.bin`）；kill→重启同一数据目录后全套矩阵与深读复检 | run-2 全部断言 |
| 单进程服务峰值 RSS ≤ 160 MiB（每次启停） | 大帧走 `processLargeRecord` 分块泵；增量 CRC、blob tmp 流式落盘、流式 inflate + ops 解析；>2 MiB 的 op 数据 spool 到 `blobs/spool/`；`SegmentModel` 支持 file 段，Range/CRC 以 1 MiB 块 pread；Store blob LRU 上限降至 64 MiB；无 worker/cluster | 每 incarnation 25 ms VmHWM 采样 + `/health` 自报，断言 ≤160 MiB（实测峰值 ≤129 MiB） |
| 80 秒内完成对照的一条命令 | `./replay.sh`（构建 + `node dist/replay.js`）；重放内置 80 s 截止与失败退出码 | 实测整条约 21–31 s，退出码 0 |
| TypeScript + Node 本地可启动、零运行时依赖 | `src/server.ts`（`npm start` → `dist/server.js`），仅用 Node 内置模块 | 重放以子进程启动真实服务 |

## 内存与流式设计要点（为何 192 MiB 不会撑爆 160 MiB）

朴素实现会先 `readExact` 拼出整帧（192 MiB）、一次性 `inflateRawSync` 得到约 192 MiB ops、`decodeOps` 再 `Buffer.from` 复制一份 192 MiB 数据，并把 payload 放进 512 MiB blob 缓存——基线探针实测服务 **VmHWM 达 891.6 MiB**。当前实现：

1. **帧泵分块**：`ingest.ts` 对 `frameLength > 4 MiB` 的记录只读 56 字节头，随后以 1 MiB 块从请求流拉取 payload；块同时喂增量帧/载荷 CRC、blob 临时写盘与解压管线，写入受阻即 `await drain`，对上传形成背压；
2. **流式 ops 解析**：`segments.ts#parseOpsByteStream` 用有界游标解析 21 字节操作头；≤2 MiB 的新字节留内存，超大 op 数据直接路由到 `blobs/spool/<vid>.op<idx>.bin`（tmp+rename 原子发布，失败清理）；
3. **文件支撑的分段模型**：`SegmentModel` 与原 `SegmentedContent` 同语义（split/splice/顺序偏移），但段可以是 `{kind:'file'}`；范围响应与全量 CRC 对文件段用 1 MiB `pread` 块流式处理并尊重背压；大 RAW FULL 根直接以其 blob 文件为段；
4. **验证同路径**：小帧 delta 的摄取校验也改用 `buildRestoredModel`，因此“192 MiB 插入之后的小编辑”验证时不会物化大段；
5. **可观测与强制**：`/health` 返回 `VmRSS/VmHWM`；重放采样子进程 VmHWM 并把 ≤160 MiB 作为硬断言。

存储上，每个归档只保留已验证的帧 payload（`blobs/<vid>.bin`，即编码字节）与大 op 的原始 spool（供无界内存读取）；元数据为每版本一个小 JSON（原子 rename）。`inst-big`/`inst-offbyone` 各约 385 MiB 保留逻辑长度（1 MiB 原版 + 约 192 MiB 压缩 v2 + 192 MiB spool + 少量编辑/元数据），`inst-small` 仅约 2.5 MiB。

## 目录结构

```
/workspace
├── package.json            # 脚本与 devDependencies（无运行时依赖）
├── tsconfig.json
├── replay.sh               # 根目录便捷入口 → scripts/replay.sh（交付的一条命令）
├── scripts/replay.sh       # 构建 + 运行仪器对照重放
├── docs/
│   ├── FORMAT.md           # 公开归档格式 LABARC/1 规范
│   └── API.md              # HTTP 接口说明
├── src/
│   ├── crc.ts              # CRC-32（原生 zlib.crc32 优先，表驱动兜底，流式）
│   ├── format.ts           # 魔数/头/帧编解码、压缩、错误码
│   ├── delta.ts            # 增量操作编码 + SegmentedContent 内存分段模型（生成器/预言机用）
│   ├── segments.ts         # 有界 SegmentModel（buf/file 段）、流式 ops 解析、父链建模
│   ├── errors.ts           # VersionUnreadable/NotFound 错误类型
│   ├── rss.ts              # /proc VmRSS/VmHWM 读取
│   ├── store.ts            # 持久化布局、原子 JSON、blob/spool sink、有界 LRU、逻辑长度统计
│   ├── content.ts          # 版本查找 + blocked 根因解析（还原委托 segments）
│   ├── ingest.ts           # 流式帧读取；小帧整帧路径 + 大帧分块路径；逐记录验证提交
│   ├── server.ts           # HTTP 路由、Range、206/409/416、/health RSS、启动入口
│   ├── instrument.ts       # inst-small / inst-big / inst-offbyone 生成器与预言机、+1 篡改
│   ├── builder.ts          # 旧 good/corrupt/trunc/pause 参考归档生成器与 RNG
│   ├── replay.ts           # 仪器对照重放编排（546 项断言 + RSS 门 + 重启复检）
│   ├── replay-legacy.ts    # 旧 256 MiB + 165 断言完整回归（npm run replay:legacy）
│   └── cli.ts              # labarc create/inspect（含 inst-* profile）
└── dist/                   # tsc 编译产物（npm run build 生成）
```

## 开发与自检

```bash
npm run typecheck          # 仅类型检查
npm run build              # 编译到 dist/
npm run replay             # 仪器场景对照（交付命令的本体，退出码 0 即全部通过）
npm run replay:legacy      # 旧 256 MiB/损坏矩阵/中断暂停回归（165 项）
npm run cli -- create --profile inst-bad --out /tmp/inst-bad.labarc
npm run cli -- inspect /tmp/inst-big.labarc
```

重放脚本不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process`/`fs` 与编译后的服务。
