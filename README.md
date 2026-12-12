# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **256 MiB 近不可压缩完整版本** + 任意数量、从**任一较早版本**派生的增量（插入 / 删除 / 替换）；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- 全部状态落盘，**服务重启、原始归档不在手边**后仍可查询内容与不可读状态；
- 256 MiB 完整版 + 24 个每版新增明文 ≤ 64 KiB 的派生版，终态服务保留文件逻辑长度之和实测约 **256.5 MiB ≤ 384 MiB**。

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
3. 上传 **11 版本损坏对照矩阵**（压缩数据截断、末尾校验缺失/错误、还原大小不符、payload CRC 错、父版本损坏导致 blocked、完好祖先分支），逐条断言状态码与原因码；
4. 上传**最后一条记录中途截断**的归档，并发起一次**真实 socket 中途断开**与一次**上传暂停-恢复**并发查询测试；
5. 通过 `/storage` 断言该归档保留文件逻辑长度之和 ≤ `384 MiB`；
6. **kill 并重启服务进程**（同一数据目录），再次校验全部内容、范围与不可读状态；
7. 打印 `REPLAY_OK` 与 `assertions passed: N, failed: 0`，任一断言失败或超过 80 秒预算则 `REPLAY_FAILED` 并以非零码退出。

最近一次实测（本环境 Node v22.23.4 / aarch64 / 8 核）：**166 项断言全部通过，重放本体约 12.5 s，壳脚本含编译约 13.8 s**。可设置 `LAB_REPLAY_DATA_DIR` 更换数据目录、`REPLAY_VERBOSE=1` 查看服务子进程日志。

## 跨入口一致性与 192 MiB 内存红线（一条命令）

```bash
npm run gate        # 先构建，再运行 tests/rss-gate.js（约 30 秒，含 256 MiB 归档生成）
```

该命令针对一个含 **256 MiB 近不可压缩完整版本 + 小增量 + 压缩流截断记录 + 受父版阻断的子版 + 坏记录之后从可读祖先派生的完好旁支 + 中途截断记录** 的归档，验证：

1. **离线 inspect 与单进程服务逐版本结论完全一致**（`readable` / `corrupt(原因码)` / `blocked`），两者共用 `src/verify.ts` 的同一套帧走查与判定逻辑；
2. 压缩流未结束时，外层帧校验（长度/帧 CRC/payload CRC）即使全过，inspect 仍继续 inflate 并判 `COMPRESSED_DATA_TRUNCATED`，不会误报可读；
3. 缺尾/坏记录之后的完好旁支仍按字节范围**精确读回**（query 参数与 `Range` 头两种写法都校验）；
4. 以内核 `VmHWM`（进程启动到退出的真实 RSS 高水位，采样不会漏过瞬时峰值）测量：
   - **离线 inspect 启动→退出峰值 RSS ≈ 84–107 MiB < 192 MiB**；
   - **单进程服务（含流式上传 + 范围读回）启动→退出峰值 RSS ≈ 101–105 MiB < 192 MiB**。

测量脚本在 `tests/`（`rss-hook.js` 记录 `/proc/self/status` 的 `VmHWM`，`build-headline.js` 生成归档与预言，`service-check.js` 起真实服务子进程并比对，`rss-gate.js` 总编排）；所有临时数据写入传入目录（默认 `/tmp/labarc-work`），不落仓库。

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
| HTTP 流式上传 | 长度前缀帧走查 + 带背压的流式字节源（4 MiB 高水位），逐帧 spool 到 tmp 并增量算 CRC，不全量缓冲归档；客户端断开按软 EOF 处理半截帧 | 256 MiB 分块流式 PUT；暂停/中断测试 |
| 离线 inspect 与上传判定一致 | 两入口共用 `src/verify.ts` 同一套帧走查/CRC/inflate/父链还原/三态判定；inspect 流式读取不全量载入 | `npm run gate` 逐版本比对 inspect 与服务结论 |
| 压缩流未结束也能识破 | 外层帧校验全过后仍继续 inflate，截断的裸 deflate 抛错映射 `COMPRESSED_DATA_TRUNCATED` | gate 归档 v3；corrupt v3 |
| 坏记录后完好旁支按范围读回 | 帧按权威 `frameLength` 定界，可定位即继续走查；旁支 parent 指向可读祖先即独立还原 | gate 归档 v5/v6；corrupt v5/v9/v11 |
| 峰值 RSS ≤ 192 MiB | 256 MiB 主体永不驻留：RAW 根为文件支撑段、按需 pread；blob LRU 仅缓存 < 8 MiB 小负载，写盘走 tmp 流 | `VmHWM` 实测 inspect ≈ 84–107 MiB、服务 ≈ 101–105 MiB |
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
│   ├── delta.ts            # 增量操作编码 + 内存/文件双支撑 SegmentedContent
│   ├── verify.ts           # 共享验证核心：流式字节源、帧走查、三态判定（inspect 与上传共用）
│   ├── store.ts            # 持久化布局、原子 JSON、tmp 流式写盘、blob 句柄池/小负载 LRU
│   ├── content.ts          # 父链还原（文件支撑根段）、不可读分类/根因解析
│   ├── ingest.ts           # 流式帧 spool、逐记录验证与提交
│   ├── server.ts           # HTTP 路由、Range、206/409/416、启动入口
│   ├── builder.ts          # good/corrupt/trunc/pause 参考归档生成器与预言
│   ├── replay.ts           # 对照重放编排（166 项断言）
│   └── cli.ts              # labarc create/inspect（流式，含 --json）命令行工具
├── tests/                  # 跨入口一致性 + 192 MiB RSS 红线门（纯 Node 内置模块）
│   ├── rss-hook.js         # 退出时记录内核 VmHWM 峰值 RSS
│   ├── build-headline.js   # 生成 256 MiB + 截断/阻断/旁支归档与字节预言
│   ├── service-check.js    # 起真实服务：上传、逐版本比对、范围读回、RSS
│   └── rss-gate.js         # 总编排（npm run gate）
└── dist/                   # tsc 编译产物（npm run build 生成）
```

## 存储与内存设计要点

朴素实现若为 25 个版本各保存一份 256 MiB 还原结果将达约 6.4 GiB，而一次性 `readFile`/`inflate` 整个 256 MiB 帧也会使峰值 RSS 远超 192 MiB。本服务：

1. 每个归档只保留**一个 FULL 的已验证 payload**（近不可压缩数据 RAW/DEFLATE 均约 256 MiB）；摄取时帧体流式 spool 到 tmp，校验通过后原子 rename 为 blob，**任何时刻驻留的网络/解压缓冲都只有约 1–4 MiB**；
2. 每个 DELTA 只保留**压缩后的操作流**（本场景实测最大约 57 KiB）；
3. 读取时沿父链用分段模型还原：**RAW FULL 根是一个指向 blob 文件区间的文件支撑段（file-backed segment），256 MiB 主体永不进入内存**，范围读通过句柄池按需 pread、只拷贝请求字节；小编辑只切分/插入内存小段；
4. blob 不做整字节内存缓存，只保留一个小型打开句柄 LRU 池（最多 16 个）；DEFLATE 根仅用于小 FULL 场景才整体 inflate；
5. 元数据为每版本一个小 JSON（原子 rename 发布）。

因此 `replay-good` 目录实测逻辑长度 `268,971,109` 字节（**256.511 MiB**，51 个文件），距离 384 MiB 上限有充足余量；而含同一 256 MiB 主体的归档，离线 inspect 与单进程服务的启动→退出峰值 RSS 均稳定在 **约 84–107 MiB**，距 192 MiB 红线余量充足。

## 开发与自检

```bash
npm run typecheck   # 仅类型检查
npm run build       # 编译
npm run replay      # 完整对照重放（退出码 0 即全部通过）
npm run gate        # 跨入口一致性 + 192 MiB RSS 红线门
npm run cli -- inspect [--json] /tmp/good.labarc
```

重放脚本本身也是最完整的行为测试：它不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process` 与编译后的服务。
