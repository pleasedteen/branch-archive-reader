# lab-archive-service

用 **TypeScript + Node.js** 实现的本地离线二进制归档读取服务，供实验室维护人员复核仪器处理结果：

- 维护人员通过 HTTP **流式上传** LABARC/1 离线归档；
- 通过 HTTP 按**版本**与**字节范围**读取“该版本还原后”的内容；
- 归档支持一个 **256 MiB 近不可压缩完整版本** + 任意数量、从**任一较早版本**派生的增量（插入 / 删除 / 替换）；
- 上传可暂停/中断：**已验完的版本立即可查，未验完的版本不可读**；
- 精确区分**版本自身损坏**与**父版本不可读导致的还原失败**；损坏记录之后，从完好祖先派生的分支仍可按范围正确读取；
- **同名补传派生版本时，已有分支锁定其创建时的父实例**：旧分支永远返回当初验帧通过的字节与 ETag，已可读的保留原字节、已受阻的保留当时的损坏原因；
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
5. 构造 **64 MiB 近不可压缩原版 + 12 个各做一次等长（≤ 4 KiB）替换的派生版**，对同一派生编号连续补传：初始上传后记录旧分支的字节与 ETag，第一次补传改写该编号的载荷（旧分支仍须返回原字节/原 ETag），第二次补传把该编号的帧尾校验写坏（本次上传报告须显示 `TRAILER_CRC_MISMATCH`，其子分支本次为 `blocked`，而旧分支仍读原字节）；
6. 每次上传结束后通过 `/storage` 断言该归档全部保留文件逻辑长度之和 ≤ `80 MiB`（相同根载荷按内容寻址只存一份）；
7. **kill 并重启服务进程**（同一数据目录），再次校验全部内容、范围、不可读状态以及补传锁定语义；
8. 打印 `REPLAY_OK` 与 `assertions passed: N, failed: 0`，任一断言失败或超过 80 秒预算则 `REPLAY_FAILED` 并以非零码退出。

最近一次实测（本环境 Node v22.23.4 / aarch64 / 6 核）：**186 项断言全部通过，重放本体约 14.6 s，含编译的壳脚本约 16 s**。可设置 `LAB_REPLAY_DATA_DIR` 更换数据目录、`REPLAY_VERBOSE=1` 查看服务子进程日志。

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
| 重启 + 原归档不在手边仍可查 | 纯文件持久化（`archive.json`/`versions/*.json`/`instances/*.json`/`blobs/*.bin`），无外部数据库、不保留原归档 | kill→重启子进程后全套复检 |
| 同名补传不改变旧分支 | 每个验帧结果写成不可变 `instance`；派生版本记录其创建时的 `parentInstanceId`，读取按实例解析 | 64 MiB+12 派生补传矩阵：旧分支原字节/原 ETag、受阻分支保留原因 |
| 补传编号显示本次验帧结果 | 上传报告逐记录返回本次状态与 reason（含尾校验 `TRAILER_CRC_MISMATCH`） | 补传 2 报告断言 |
| 每次上传后存储 ≤ 80 MiB | 载荷按 SHA-256 内容寻址，相同根载荷只存一份；元数据小 JSON | 每次上传后 `/storage` 断言 |
| 存储 ≤ 384 MiB | 只存已验证 payload（256 MiB 主体 + 每增量几十 KiB）+ 元数据；不物化每版全文 | `/storage` 实测 256.5 MiB；重放断言 |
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
│   ├── delta.ts            # 增量操作编码 + SegmentedContent 分段模型
│   ├── store.ts            # 持久化布局、原子 JSON、blob LRU、逻辑长度统计
│   ├── content.ts          # 父链还原、不可读分类/根因解析
│   ├── ingest.ts           # 流式帧读取、逐记录验证与提交
│   ├── server.ts           # HTTP 路由、Range、206/409/416、启动入口
│   ├── builder.ts          # good/corrupt/trunc/pause 参考归档生成器与预言
│   ├── replay.ts           # 对照重放编排（186 项断言）
│   └── cli.ts              # labarc create/inspect 命令行工具
└── dist/                   # tsc 编译产物（npm run build 生成，已随交付构建）
```

## 存储设计要点

朴素实现若为 25 个版本各保存一份 256 MiB 还原结果将达约 6.4 GiB。本服务：

1. 每个归档只保留**一个 FULL 的已验证 payload**（近不可压缩数据 RAW/DEFLATE 均约 256 MiB）；
2. 每个 DELTA 只保留**压缩后的操作流**（本场景实测最大约 57 KiB）；
3. 读取时沿父链用分段模型还原：256 MiB 主体始终是同一个共享 Buffer 段，小编辑只切分/插入小段，范围读仅拷贝请求字节；
4. 元数据为每版本一个小 JSON（原子 rename 发布）。

因此 `replay-good` 目录实测逻辑长度约 `268,991,007` 字节（**256.53 MiB**，76 个文件：1 个 256 MiB 根 payload、24 个小 delta payload、25 个版本指针、25 个不可变实例记录、归档元数据），距离 384 MiB 上限有充足余量。

## 开发与自检

```bash
npm run typecheck   # 仅类型检查
npm run build       # 编译
npm run replay      # 完整对照重放（退出码 0 即全部通过）
npm run cli -- inspect /tmp/good.labarc
```

重放脚本本身也是最完整的行为测试：它不依赖任何测试框架，只用 Node 内置 `http`/`net`/`child_process` 与编译后的服务。
