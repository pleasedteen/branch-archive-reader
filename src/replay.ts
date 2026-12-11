/**
 * One-command comparison replay for the lab archive service.
 *
 * It orchestrates a REAL service process (dist/server.js) on a loopback port
 * with a fresh data directory, then:
 *   1. builds the 256 MiB + 24 derived storage-limit archive and uploads it
 *      as a streaming PUT;
 *   2. reads every retained version back byte-for-byte (full-stream CRC) and
 *      exercises byte ranges / 206 / 416 against an in-process oracle;
 *   3. builds and uploads the corruption-matrix archive and verifies the
 *      corrupt-vs-blocked distinction and good-ancestor branches;
 *   4. uploads an archive cut mid-last-record and a real socket abort;
 *   5. checks the 384 MiB logical-storage cap;
 *   6. restarts the service process against the same data dir and re-checks
 *      content and unreadable status without any original archive at hand.
 *
 * Exits 0 and prints REPLAY_OK only when every assertion passes and the whole
 * run stays under the 80-second budget.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import type { AddressInfo } from 'node:net';
import { Crc32Hasher, crc32 } from './crc';
import {
  GOOD_FULL_BYTES,
  STORAGE_LIMIT_BYTES,
  buildCorruptArchive,
  buildGoodArchive,
  buildPauseArchive,
  buildReuploadScenario,
  buildTruncatedTailArchive,
  randomBuffer,
  RE_UPLOAD_PRIMARY_ID,
  RE_UPLOAD_DESCENDANT_ID,
  type BuiltArchive,
} from './builder';
import { writeArchiveHeader, recordFrameChunks, encodeRecordHeader, type RecordHeaderFields } from './format';

const REPO_ROOT = path.resolve(__dirname, '..');
const DATA_DIR = process.env.LAB_REPLAY_DATA_DIR
  ? path.resolve(process.env.LAB_REPLAY_DATA_DIR)
  : path.join(REPO_ROOT, '.replay-data');
const DEADLINE_MS = 80_000;
const BUDGET_WARN_MS = 72_000;

const tStart = Date.now();
const failures: string[] = [];
let passCount = 0;

function elapsed(): number {
  return Date.now() - tStart;
}

function log(msg: string): void {
  console.log(`[+${String(elapsed()).padStart(5)}ms] ${msg}`);
}

function check(cond: boolean, name: string, detail?: unknown): void {
  if (cond) {
    passCount += 1;
    console.log(`  ✓ PASS  ${name}`);
  } else {
    const detailText = detail === undefined ? '' : `  >> ${typeof detail === 'string' ? detail : JSON.stringify(detail)}`;
    failures.push(`${name}${detailText}`);
    console.log(`  ✗ FAIL  ${name}${detailText}`);
  }
}

function phase(name: string, fn: () => Promise<void>): Promise<void> {
  const t = Date.now();
  console.log(`\n=== ${name} ===`);
  return fn().then(() => {
    log(`phase "${name}" took ${Date.now() - t}ms`);
  });
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

interface HttpResult {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
}

function httpRequest(port: number, method: string, urlPath: string, opts: {
  headers?: Record<string, string>;
  body?: Buffer | Buffer[];
} = {}): Promise<HttpResult> {
  return new Promise((resolve, reject) => {
    const req = http.request(
      { host: '127.0.0.1', port, method, path: urlPath, headers: opts.headers },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks) }));
        res.on('error', reject);
      },
    );
    req.on('error', reject);
    if (opts.body) {
      const parts = Array.isArray(opts.body) ? opts.body : [opts.body];
      for (const part of parts) req.write(part);
    }
    req.end();
  });
}

async function getJson(port: number, urlPath: string): Promise<any> {
  const r = await httpRequest(port, 'GET', urlPath);
  if (r.body.length === 0) return null;
  return JSON.parse(r.body.toString('utf8'));
}

async function uploadChunks(port: number, archiveId: string, chunks: Buffer[]): Promise<{ status: number; report: any }> {
  const total = chunks.reduce((acc, c) => acc + c.length, 0);
  const urlPath = `/api/v1/archives/${encodeURIComponent(archiveId)}/archive`;
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1', port, method: 'PUT', path: urlPath,
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(total) },
    }, (res) => {
      const parts: Buffer[] = [];
      res.on('data', (c: Buffer) => parts.push(c));
      res.on('end', () => {
        const text = Buffer.concat(parts).toString('utf8');
        let report: any = null;
        try { report = JSON.parse(text); } catch { report = { raw: text }; }
        resolve({ status: res.statusCode ?? 0, report });
      });
      res.on('error', reject);
    });
    req.on('error', reject);
    (async () => {
      try {
        for (const chunk of chunks) {
          if (!req.write(chunk)) {
            await new Promise<void>((resolveDrain, rejectDrain) => {
              req.once('drain', resolveDrain);
              req.once('error', rejectDrain);
            });
          }
        }
        req.end();
      } catch (err) {
        reject(err);
      }
    })();
  });
}

async function downloadCrc(port: number, urlPath: string): Promise<{ status: number; crc: number; length: number; headers: http.IncomingHttpHeaders }> {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port, path: urlPath }, (res) => {
      const hasher = new Crc32Hasher();
      let length = 0;
      res.on('data', (c: Buffer) => { hasher.update(c); length += c.length; });
      res.on('end', () => resolve({ status: res.statusCode ?? 0, crc: hasher.digest() >>> 0, length, headers: res.headers }));
      res.on('error', reject);
    });
    req.on('error', reject);
  });
}

async function downloadEtag(port: number, urlPath: string): Promise<{ status: number; etag?: string; crc: number; length: number }> {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port, path: urlPath }, (res) => {
      const hasher = new Crc32Hasher();
      let length = 0;
      res.on('data', (c: Buffer) => { hasher.update(c); length += c.length; });
      res.on('end', () => resolve({
        status: res.statusCode ?? 0,
        etag: res.headers.etag,
        crc: hasher.digest() >>> 0,
        length,
      }));
      res.on('error', reject);
    });
    req.on('error', reject);
  });
}

async function rangeGet(port: number, urlPath: string, start: number, end: number): Promise<{
  status: number; body: Buffer; contentRange?: string; contentLength?: string;
}> {
  const r = await httpRequest(port, 'GET', urlPath, { headers: { Range: `bytes=${start}-${end}` } });
  return {
    status: r.status,
    body: r.body,
    contentRange: r.headers['content-range'],
    contentLength: r.headers['content-length'],
  };
}

async function waitForVersion(port: number, archiveId: string, versionId: number, timeoutMs = 8000): Promise<any> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const r = await httpRequest(port, 'GET', `/api/v1/archives/${archiveId}/versions/${versionId}`);
      if (r.status === 200) return JSON.parse(r.body.toString('utf8'));
    } catch { /* server may still be processing */ }
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${archiveId}/v${versionId}`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

// ---------------------------------------------------------------------------
// Server process lifecycle
// ---------------------------------------------------------------------------

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address() as AddressInfo;
      const port = addr.port;
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

interface RunningServer {
  child: ChildProcess;
  port: number;
}

function startServer(dataDir: string): Promise<RunningServer> {
  return freePort().then((port) => new Promise<RunningServer>((resolve, reject) => {
    const serverJs = path.join(REPO_ROOT, 'dist', 'server.js');
    if (!fs.existsSync(serverJs)) {
      reject(new Error(`${serverJs} missing — run 'npm run build' first`));
      return;
    }
    const child = spawn(process.execPath, [serverJs], {
      cwd: REPO_ROOT,
      env: { ...process.env, LAB_ARCHIVE_DATA_DIR: dataDir, PORT: String(port), HOST: '127.0.0.1' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let ready = false;
    const timer = setTimeout(() => {
      if (!ready) reject(new Error('server did not become ready within 20s'));
    }, 20_000);
    child.stdout?.on('data', (d: Buffer) => {
      const text = d.toString();
      if (text.includes('LAB_ARCHIVE_READY') && !ready) {
        ready = true;
        clearTimeout(timer);
        resolve({ child, port });
      }
      if (process.env.REPLAY_VERBOSE) process.stdout.write(`[server-out] ${text}`);
    });
    child.stderr?.on('data', (d: Buffer) => {
      if (process.env.REPLAY_VERBOSE) process.stderr.write(`[server-err] ${d.toString()}`);
    });
    child.on('exit', (code, signal) => {
      if (!ready) {
        clearTimeout(timer);
        reject(new Error(`server exited early (code=${code} signal=${signal})`));
      }
    });
  }));
}

async function stopServer(srv: RunningServer | null): Promise<void> {
  if (!srv) return;
  await new Promise<void>((resolve) => {
    const force = setTimeout(() => {
      try { srv.child.kill('SIGKILL'); } catch { /* noop */ }
    }, 6000);
    srv.child.once('exit', () => {
      clearTimeout(force);
      resolve();
    });
    srv.child.kill('SIGTERM');
  });
}

// ---------------------------------------------------------------------------
// Real socket abort test
// ---------------------------------------------------------------------------

async function abortMidUpload(port: number): Promise<void> {
  const tiny = randomBuffer(64 * 1024, 77);
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: tiny.length,
    codec: 0, payloadLength: tiny.length, payloadCrc32: 0, contentCrc32: 0,
  };
  // Correct CRCs so v1 verifies.
  const c = crc32(tiny) >>> 0;
  h1.payloadCrc32 = c; h1.contentCrc32 = c;
  const v1Chunks = [writeArchiveHeader('replay-abort'), ...Object.values(recordFrameChunks(h1, tiny))];

  await new Promise<void>((resolve) => {
    const socket = net.connect(port, '127.0.0.1', () => {
      const head = [
        'PUT /api/v1/archives/replay-abort/archive HTTP/1.1',
        'Host: 127.0.0.1',
        'Content-Type: application/octet-stream',
        'Content-Length: 67108864',
        'Connection: close',
        '',
        '',
      ].join('\r\n');
      socket.write(head);
      for (const chunk of v1Chunks) socket.write(chunk);
      // Begin a large v2 frame and cut the connection mid-payload.
      const h2: RecordHeaderFields = {
        recordType: 2, versionId: 2, parentId: 1, restoredSize: 1 << 20,
        codec: 0, payloadLength: 1 << 20, payloadCrc32: 0, contentCrc32: 0,
      };
      const prefix = Buffer.alloc(4);
      prefix.writeUInt32LE(56 + (1 << 20) + 4, 0);
      socket.write(prefix);
      socket.write(encodeRecordHeader(h2));
      socket.write(Buffer.alloc(64 * 1024, 0x5a), () => {
        socket.destroy();
        resolve();
      });
    });
    socket.on('error', () => { /* destroy is expected */ resolve(); });
  });

  // v1 must be committed and readable despite the aborted second record.
  const meta = await waitForVersion(port, 'replay-abort', 1, 8000);
  check(meta.version.status === 'readable', 'abort test: v1 committed readable before disconnect', meta.version.status);
  const r = await rangeGet(port, '/api/v1/archives/replay-abort/versions/1/content', 0, 1023);
  check(r.status === 206 && r.body.equals(tiny.subarray(0, 1024)), 'abort test: v1 range bytes intact', `status=${r.status}`);
  const v2 = await httpRequest(port, 'GET', '/api/v1/archives/replay-abort/versions/2');
  check(v2.status === 404, 'abort test: half-sent v2 is not exposed as readable', `status=${v2.status}`);
}

async function pauseAndResume(port: number, plan: BuiltArchive): Promise<void> {
  const total = plan.chunks.reduce((acc, c) => acc + c.length, 0);
  // chunks = [archiveHeader, v1.prefix, v1.header, v1.payload, v1.trailer,
  //           v2.prefix, v2.header, v2.payload, v2.trailer]
  const firstPart = plan.chunks.slice(0, 5);
  const rest = plan.chunks.slice(5);

  const socket = net.connect(port, '127.0.0.1');
  await new Promise<void>((resolve, reject) => {
    socket.once('connect', () => resolve());
    socket.once('error', reject);
  });
  const head = [
    'PUT /api/v1/archives/replay-pause/archive HTTP/1.1',
    'Host: 127.0.0.1',
    'Content-Type: application/octet-stream',
    `Content-Length: ${total}`,
    '',
    '',
  ].join('\r\n');
  socket.write(head);
  for (const chunk of firstPart) socket.write(chunk);
  // The request stream is now paused between record v1 and record v2. The
  // service must still answer queries for the verified v1.
  const v1 = await waitForVersion(port, plan.archiveId, 1, 8000);
  check(v1.version.status === 'readable', 'pause test: verified v1 queryable while upload is paused', v1.version.status);
  const v2during = await httpRequest(port, 'GET', `/api/v1/archives/${plan.archiveId}/versions/2`);
  check(v2during.status === 404, 'pause test: unverified v2 is not readable while paused', v2during.status);
  const r1 = await rangeGet(port, `/api/v1/archives/${plan.archiveId}/versions/1/content`, 0, 4095);
  check(r1.status === 206 && r1.body.equals(plan.contentByVersion.get(1)!.slice(0, 4096)),
    'pause test: v1 byte range served during pause');

  // Resume the upload with the complete v2 frame and finish the request.
  for (const chunk of rest) socket.write(chunk);
  socket.end();
  const v2 = await waitForVersion(port, plan.archiveId, 2, 8000);
  check(v2.version.status === 'readable', 'pause test: v2 verified and readable after resume', v2.version.status);
  const dl = await downloadCrc(port, `/api/v1/archives/${plan.archiveId}/versions/2/content`);
  check(dl.status === 200 && dl.crc === (plan.expectations[1].contentCrc! >>> 0),
    'pause test: resumed v2 full restore CRC matches', { status: dl.status });
  socket.destroy();
}

// ---------------------------------------------------------------------------
// Main replay
// ---------------------------------------------------------------------------

async function main(): Promise<number> {
  console.log('LAB ARCHIVE — full vs corrupt comparison replay');
  console.log(`repo=${REPO_ROOT}`);
  console.log(`data=${DATA_DIR}`);
  console.log(`deadline=${DEADLINE_MS}ms (dependency install excluded)`);

  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(DATA_DIR, { recursive: true });

  let server: RunningServer | null = null;
  let restarted: RunningServer | null = null;
  const good: BuiltArchive = buildGoodArchive();
  const corrupt: BuiltArchive = buildCorruptArchive();
  const trunc: BuiltArchive = buildTruncatedTailArchive();
  const pause: BuiltArchive = buildPauseArchive();
  // Captured during the re-upload phase so the restart phase can assert that
  // instance pinning survived process restart.
  let reruploadGrandchildCrc = 0;
  log(`archives built: good chunks=${good.chunks.length}, corrupt chunks=${corrupt.chunks.length}, trunc chunks=${trunc.chunks.length}`);

  try {
    server = await startServer(DATA_DIR);
    const port = server.port;
    log(`service started on port ${port}`);

    const health = await getJson(port, '/health');
    check(health?.status === 'ok', 'GET /health reports ok', health);

    // ---- Phase 1: upload the 256 MiB + 24 derived archive ------------------
    await phase('upload good archive (256 MiB full + 24 deltas)', async () => {
      const up = await uploadChunks(port, good.archiveId, good.chunks);
      check(up.status === 200, 'good upload returns HTTP 200', up.status);
      const s = up.report?.summary;
      check(!!s && s.recordCount === 25, 'good archive ingested 25 records', s);
      check(s?.readable === 25 && s?.corrupt === 0 && s?.blocked === 0,
        'all 25 good versions verified readable', s);
    });

    // ---- Phase 2: historical readback (full CRC + ranges) ----------------
    await phase('read back all 25 good versions byte-for-byte', async () => {
      const detail = await getJson(port, `/api/v1/archives/${good.archiveId}`);
      const byId = new Map<number, any>(detail.versions.map((v: any) => [v.versionId, v]));
      check(detail.versions.length === 25, 'archive detail lists 25 versions', detail.versions.length);
      check([...byId.values()].every((v: any) => v.status === 'readable'), 'every listed version is readable');

      for (const exp of good.expectations) {
        const path0 = `/api/v1/archives/${good.archiveId}/versions/${exp.versionId}/content`;
        const dl = await downloadCrc(port, path0);
        const okCrc = dl.status === 200 && dl.length === exp.restoredSize && dl.crc === (exp.contentCrc! >>> 0);
        check(okCrc, `good v${exp.versionId} full restore CRC matches oracle (${exp.restoredSize} bytes)`,
          { status: dl.status, gotCrc: dl.crc.toString(16), wantCrc: (exp.contentCrc! >>> 0).toString(16), len: dl.length });

        const oracle = good.contentByVersion.get(exp.versionId)!;
        const ranges: Array<[number, number]> = [
          [0, Math.min(8192, exp.restoredSize) - 1],
          [Math.floor(exp.restoredSize / 2), Math.min(exp.restoredSize - 1, Math.floor(exp.restoredSize / 2) + 65535)],
        ];
        for (const [rs, re] of ranges) {
          const rr = await rangeGet(port, path0, rs, re);
          const expected = oracle.slice(rs, re + 1);
          const cr = `bytes ${rs}-${re}/${exp.restoredSize}`;
          check(
            rr.status === 206 && rr.body.equals(expected) && rr.contentRange === cr,
            `good v${exp.versionId} range [${rs},${re}] exact (${re - rs + 1} B, 206 + Content-Range)`,
            { status: rr.status, contentRange: rr.contentRange },
          );
        }
      }

      // Query-parameter range and 416 semantics.
      const q = await httpRequest(port, 'GET', `/api/v1/archives/${good.archiveId}/versions/3/content?start=100&length=100`);
      check(q.status === 206 && q.body.equals(good.contentByVersion.get(3)!.slice(100, 200)),
        'query range ?start=&length= works', q.status);
      const bad = await rangeGet(port, `/api/v1/archives/${good.archiveId}/versions/1/content`, 999_999_999_999, 1_000_000_000_000);
      check(bad.status === 416 && bad.contentRange === `bytes */${GOOD_FULL_BYTES}`,
        'out-of-range returns 416 with Content-Range: bytes */size', { status: bad.status, contentRange: bad.contentRange });
    });

    // ---- Phase 3: storage cap ---------------------------------------------
    await phase('storage cap accounting', async () => {
      const st = await getJson(port, `/api/v1/archives/${good.archiveId}/storage`);
      check(!!st, 'storage endpoint responds');
      log(`replay-good retained logicalBytes=${st.logicalBytes} (${st.logicalMebibytes} MiB), files=${st.fileCount}, limit=384 MiB`);
      for (const f of st.files.slice(0, 6)) log(`  ${f.size}  ${f.path}`);
      check(st.logicalBytes <= STORAGE_LIMIT_BYTES,
        `logical size ${(st.logicalBytes / 1024 / 1024).toFixed(2)} MiB <= 384 MiB`, st.logicalBytes);
      const baseBlob = st.files.find((f: any) => f.path.startsWith('blobs/') && f.size === 256 * 1024 * 1024);
      check(!!baseBlob, 'v1 blob is exactly the 256 MiB full snapshot (no full-copy-per-version)', baseBlob);
      const deltaBytes = st.files.filter((f: any) => f.path.startsWith('blobs/') && f !== baseBlob).reduce((a: number, f: any) => a + f.size, 0);
      check(deltaBytes < 8 * 1024 * 1024, `24 delta blobs total ${(deltaBytes / 1024).toFixed(1)} KiB (small incremental storage)`, deltaBytes);
    });

    // ---- Phase 4: corrupt archive matrix -----------------------------------
    await phase('upload corrupt archive and classify every failure', async () => {
      const up = await uploadChunks(port, corrupt.archiveId, corrupt.chunks);
      check(up.status === 200, 'corrupt archive upload itself completes (per-version failures are reported)', up.status);
      const s = up.report?.summary;
      check(s?.recordCount === 11 && s.readable === 5 && s.corrupt === 5 && s.blocked === 1,
        `corrupt matrix counts readable=5 corrupt=5 blocked=1 (got ${JSON.stringify(s)})`, s);

      for (const exp of corrupt.expectations) {
        const detail = await getJson(port, `/api/v1/archives/${corrupt.archiveId}/versions/${exp.versionId}`);
        const v = detail?.version;
        check(!!v && v.status === exp.status,
          `corrupt v${exp.versionId} status=${exp.status}`, v?.status);
        if (exp.reason) {
          check(v?.reason === exp.reason, `corrupt v${exp.versionId} reason=${exp.reason}`, v?.reason);
        }
        if (exp.blockedByVersion !== undefined) {
          check(v?.blockedBy?.versionId === exp.blockedByVersion && v?.blockedBy?.reason === exp.blockedByReason,
            `blocked v${exp.versionId} points at unreadable parent v${exp.blockedByVersion}/${exp.blockedByReason}`,
            v?.blockedBy);
          check(detail?.rootCause?.versionId === exp.blockedByVersion && detail?.rootCause?.reason === exp.blockedByReason,
            `v${exp.versionId} rootCause resolves to v${exp.blockedByVersion} (the corrupted ancestor)`, detail?.rootCause);
        }
      }

      // Read endpoints must refuse unreadable versions with the right class.
      const refusalCases: Array<[number, string, string]> = [
        [3, 'corrupt', 'COMPRESSED_DATA_TRUNCATED'],
        [4, 'blocked', 'PARENT_UNREADABLE'],
        [6, 'corrupt', 'TRAILER_CRC_MISMATCH'],
        [7, 'corrupt', 'MISSING_TRAILER_CHECKSUM'],
        [8, 'corrupt', 'RESTORED_SIZE_MISMATCH'],
        [10, 'corrupt', 'PAYLOAD_CRC_MISMATCH'],
      ];
      for (const [vid, status, reason] of refusalCases) {
        const r = await httpRequest(port, 'GET', `/api/v1/archives/${corrupt.archiveId}/versions/${vid}/content`);
        const body = JSON.parse(r.body.toString('utf8'));
        const e = body.error ?? {};
        check(r.status === 409 && e.code === 'VERSION_NOT_READABLE'
          && e.status === status && e.reason === reason,
          `content v${vid} refused 409 as ${status}/${reason}`, { http: r.status, error: e });
      }
      const v4 = JSON.parse((await httpRequest(port, 'GET', `/api/v1/archives/${corrupt.archiveId}/versions/4/content`)).body.toString('utf8'));
      check(v4.error?.rootCause?.versionId === 3, 'blocked v4 response names root corrupt ancestor v3', v4.error?.rootCause);

      // Good branches after damage must still read correctly by range and CRC.
      for (const vid of [1, 2, 5, 9, 11]) {
        const exp = corrupt.expectations.find((e) => e.versionId === vid)!;
        const dl = await downloadCrc(port, `/api/v1/archives/${corrupt.archiveId}/versions/${vid}/content`);
        check(dl.status === 200 && dl.crc === (exp.contentCrc! >>> 0) && dl.length === exp.restoredSize,
          `corrupt-archive good v${vid} full restore CRC matches`, { status: dl.status });
        const oracle = corrupt.contentByVersion.get(vid)!;
        const probes: Array<[number, number]> = [
          [0, Math.min(4095, exp.restoredSize - 1)],
          [Math.floor(exp.restoredSize / 2), Math.floor(exp.restoredSize / 2) + 2047],
          [Math.max(0, exp.restoredSize - 2048), exp.restoredSize - 1],
        ];
        for (const [rs, re] of probes) {
          const rr = await rangeGet(port, `/api/v1/archives/${corrupt.archiveId}/versions/${vid}/content`, rs, re);
          check(rr.status === 206 && rr.body.equals(oracle.slice(rs, re + 1)),
            `isolated good branch v${vid} range [${rs},${re}] exact despite corrupted neighbours`);
        }
      }
      // The headline isolation case: v5 descends directly from good v1 while
      // v3 (corrupt) and v4 (blocked) sit immediately before it in the stream.
      const v5region = await rangeGet(port, `/api/v1/archives/${corrupt.archiveId}/versions/5/content`, 1000, 1511);
      check(v5region.status === 206 && v5region.body.equals(corrupt.contentByVersion.get(5)!.slice(1000, 1512)),
        'headline isolation: branch v5 from good ancestor v1 reads its replaced region correctly');
    });

    // ---- Phase 5: mid-last-record truncation + real socket abort ----------
    await phase('upload truncated-tail archive and a live connection abort', async () => {
      const up = await uploadChunks(port, trunc.archiveId, trunc.chunks);
      check(up.status === 200, 'truncated-tail upload processed', up.status);
      const v1 = await getJson(port, `/api/v1/archives/${trunc.archiveId}/versions/1`);
      const v2 = await getJson(port, `/api/v1/archives/${trunc.archiveId}/versions/2`);
      check(v1?.version?.status === 'readable', 'trunc archive: earlier v1 stays readable', v1?.version?.status);
      check(v2?.version?.status === 'corrupt' && v2.version.reason === 'RECORD_TRUNCATED',
        'trunc archive: cut last record recorded corrupt/RECORD_TRUNCATED', v2?.version);
      const r1 = await rangeGet(port, `/api/v1/archives/${trunc.archiveId}/versions/1/content`, 0, 4095);
      check(r1.status === 206 && r1.body.equals(trunc.contentByVersion.get(1)!.slice(0, 4096)),
        'trunc archive: preserved v1 range read exact');
      const r2 = await httpRequest(port, 'GET', `/api/v1/archives/${trunc.archiveId}/versions/2/content`);
      check(r2.status === 409, 'trunc archive: incomplete v2 content is unreadable', r2.status);

      await abortMidUpload(port);
      await pauseAndResume(port, pause);
    });

    // ---- Phase 6: re-upload a derived id twice, prove branch pinning -------
    await phase('re-upload a derived id twice: instance pinning + storage bound', async () => {
      const sc = buildReuploadScenario();
      const id = sc.archiveId;
      const contentPath = (vid: number): string => `/api/v1/archives/${id}/versions/${vid}/content`;
      const limit = 80 * 1024 * 1024;
      const base13 = sc.base.expectations.find((e) => e.versionId === RE_UPLOAD_PRIMARY_ID)!;
      const baseDesc = sc.base.expectations.find((e) => e.versionId === RE_UPLOAD_DESCENDANT_ID)!;

      const checkStorage = async (label: string): Promise<void> => {
        const st = await getJson(port, `/api/v1/archives/${id}/storage`);
        const mib = (st?.logicalBytes ?? 0) / 1024 / 1024;
        check(!!st && st.logicalBytes <= limit,
          `${label}: retained logical size ${mib.toFixed(2)} MiB <= 80 MiB`, st?.logicalBytes);
        const roots = (st?.files ?? []).filter((f: any) => f.path.startsWith('blobs/') && f.size > 32 * 1024 * 1024);
        check(roots.length === 1, `${label}: exactly one 64 MiB payload blob (no per-upload copy)`, roots.length);
      };

      // Initial upload: 15 versions readable, remember the oracle bytes/ETag.
      const up0 = await uploadChunks(port, id, sc.base.chunks);
      check(up0.status === 200 && up0.report?.summary?.readable === sc.base.expectations.length,
        `re-upload initial: ${sc.base.expectations.length} versions readable`, up0.report?.summary);
      const oracle13 = await downloadEtag(port, contentPath(RE_UPLOAD_PRIMARY_ID));
      const oracleDesc = await downloadEtag(port, contentPath(RE_UPLOAD_DESCENDANT_ID));
      check(oracle13.status === 200 && oracle13.crc === (base13.contentCrc! >>> 0) && oracle13.length === 64 * 1024 * 1024,
        're-upload initial: primary derived version restores the full 64 MiB oracle', oracle13);
      check(oracleDesc.status === 200 && oracleDesc.crc === (baseDesc.contentCrc! >>> 0),
        're-upload initial: descendant branch restores its oracle', oracleDesc);
      reruploadGrandchildCrc = sc.base.expectations.find((e) => e.versionId === 15)!.contentCrc! >>> 0;
      await checkStorage('re-upload initial');

      // Re-upload 1: SAME ids, primary payload rewritten.
      const up1 = await uploadChunks(port, id, sc.rewritten.chunks);
      check(up1.status === 200 && up1.report?.summary?.readable === sc.rewritten.expectations.length,
        're-upload 1: rewritten archive ingests cleanly', up1.report?.summary);
      const new13Expected = sc.rewritten.expectations.find((e) => e.versionId === RE_UPLOAD_PRIMARY_ID)!.contentCrc! >>> 0;
      const now13 = await downloadEtag(port, contentPath(RE_UPLOAD_PRIMARY_ID));
      check(now13.crc === new13Expected && now13.etag !== oracle13.etag,
        're-upload 1: primary version now serves the new bytes under a new ETag',
        { want: new13Expected.toString(16), got: now13.crc.toString(16) });
      // The original descendant must keep its ORIGINAL bytes/ETag under the
      // original ETag even though its parent id now points at rewritten bytes.
      const descAfter1 = await downloadEtag(port, contentPath(RE_UPLOAD_DESCENDANT_ID));
      check(descAfter1.crc === (baseDesc.contentCrc! >>> 0) && descAfter1.etag === oracleDesc.etag,
        're-upload 1: existing branch keeps its original bytes and ETag', descAfter1.etag);
      const descMeta1 = await getJson(port, `/api/v1/archives/${id}/versions/${RE_UPLOAD_DESCENDANT_ID}`);
      check(descMeta1?.version?.contentCrc32 === (baseDesc.contentCrc! >>> 0),
        're-upload 1: existing branch metadata still names the original CRC');
      await checkStorage('re-upload 1');

      // Re-upload 2: primary frame trailer corrupted -> the upload REPORT says
      // this attempt's tail checksum failed; the re-sent descendant is blocked.
      const up2 = await uploadChunks(port, id, sc.corruptTrailer.chunks);
      const rec2 = (up2.report?.records ?? []).find((r: any) => r.versionId === RE_UPLOAD_PRIMARY_ID);
      check(up2.status === 200 && rec2?.status === 'corrupt' && rec2?.reason === 'TRAILER_CRC_MISMATCH',
        're-upload 2: upload report shows THIS attempt failed the tail checksum', rec2);
      const cDesc = (up2.report?.records ?? []).find((r: any) => r.versionId === RE_UPLOAD_DESCENDANT_ID);
      check(cDesc?.status === 'blocked' && cDesc?.blockedBy?.versionId === RE_UPLOAD_PRIMARY_ID,
        're-upload 2: re-sent descendant becomes blocked by the corrupt result', cDesc);
      // The untouched grandchild v15 descends from the ORIGINAL v14 instance,
      // so damage to the v13/v14 ids cannot leak into it.
      const base15 = sc.base.expectations.find((e) => e.versionId === 15)!;
      const descAfter2 = await downloadEtag(port, contentPath(15));
      check(descAfter2.status === 200 && descAfter2.crc === (base15.contentCrc! >>> 0),
        're-upload 2: untouched grandchild still serves its original bytes', descAfter2);
      // The blocked branch keeps the damage reason recorded for it, not the
      // now-different state of its parent id.
      const blocked14 = await httpRequest(port, 'GET', contentPath(RE_UPLOAD_DESCENDANT_ID));
      const b14 = JSON.parse(blocked14.body.toString('utf8'));
      check(blocked14.status === 409 && b14.error?.status === 'blocked'
        && b14.error?.reason === 'PARENT_UNREADABLE' && b14.error?.rootCause?.versionId === RE_UPLOAD_PRIMARY_ID
        && b14.error?.rootCause?.reason === 'TRAILER_CRC_MISMATCH',
        're-upload 2: blocked branch keeps the damage reason from when it was created', b14.error);
      await checkStorage('re-upload 2');
    });

    // ---- Phase 7: restart persistence --------------------------------------
    await phase('restart service process and re-verify persisted state', async () => {
      await stopServer(server);
      server = null;
      restarted = await startServer(DATA_DIR);
      const p2 = restarted.port;
      log(`service restarted on port ${p2} with the same data dir`);

      const health2 = await getJson(p2, '/health');
      check(health2?.status === 'ok', 'restarted service healthy');

      const list = await getJson(p2, '/api/v1/archives');
      const ids = (list?.archives ?? []).map((a: any) => a.id);
      for (const id of ['replay-good', 'replay-corrupt', 'replay-trunc', 'replay-abort', 'replay-pause', 'replay-reupload']) {
        check(ids.includes(id), `archive ${id} still listed after restart (original archive no longer present)`, ids);
      }

      // Re-upload pinning must survive a restart: the last re-upload's result
      // for the primary id persists (corrupt + tail-checksum reason), the
      // untouched grandchild keeps its original bytes, and the blocked branch
      // keeps the reason recorded when it was created.
      const ru13 = await httpRequest(p2, 'GET', '/api/v1/archives/replay-reupload/versions/13/content');
      const ru13body = JSON.parse(ru13.body.toString('utf8'));
      check(ru13.status === 409 && ru13body.error?.status === 'corrupt'
        && ru13body.error?.reason === 'TRAILER_CRC_MISMATCH',
        're-upload: primary id keeps the last attempt\'s corrupt result after restart', ru13body.error);
      const ru15 = await downloadEtag(p2, '/api/v1/archives/replay-reupload/versions/15/content');
      check(ru15.status === 200 && ru15.crc === reruploadGrandchildCrc,
        're-upload: untouched grandchild keeps its original bytes after restart', ru15.crc?.toString(16));
      const ru14 = await httpRequest(p2, 'GET', '/api/v1/archives/replay-reupload/versions/14/content');
      const ru14body = JSON.parse(ru14.body.toString('utf8'));
      check(ru14.status === 409 && ru14body.error?.status === 'blocked'
        && ru14body.error?.rootCause?.reason === 'TRAILER_CRC_MISMATCH',
        're-upload: blocked branch keeps its corruption reason after restart', ru14body.error);

      const goodDetail = await getJson(p2, `/api/v1/archives/replay-good`);
      check(goodDetail?.versions?.length === 25 && goodDetail.versions.every((v: any) => v.status === 'readable'),
        'good archive: all 25 versions readable after restart');
      const dl1 = await downloadCrc(p2, '/api/v1/archives/replay-good/versions/1/content');
      check(dl1.status === 200 && dl1.crc === good.expectations[0].contentCrc! >>> 0,
        'good v1 full CRC after restart matches', dl1.crc?.toString(16));
      const deep = await rangeGet(p2, '/api/v1/archives/replay-good/versions/25/content', 0, 4095);
      check(deep.status === 206 && deep.body.equals(good.contentByVersion.get(25)!.slice(0, 4096)),
        'deep chain v25 range after restart exact');

      const v4 = await httpRequest(p2, 'GET', '/api/v1/archives/replay-corrupt/versions/4/content');
      const v4json = JSON.parse(v4.body.toString('utf8'));
      check(v4.status === 409 && v4json.error?.status === 'blocked' && v4json.error?.rootCause?.versionId === 3,
        'corrupt/blocked classification survives restart', v4json.error);
      const v5 = await rangeGet(p2, '/api/v1/archives/replay-corrupt/versions/5/content', 1000, 1511);
      check(v5.status === 206 && v5.body.equals(corrupt.contentByVersion.get(5)!.slice(1000, 1512)),
        'good branch v5 range survives restart and stays exact');
      const v3 = await httpRequest(p2, 'GET', '/api/v1/archives/replay-corrupt/versions/3/content');
      check(v3.status === 409 && JSON.parse(v3.body.toString()).error?.reason === 'COMPRESSED_DATA_TRUNCATED',
        'corrupt reason survives restart');

      const t1 = await rangeGet(p2, '/api/v1/archives/replay-trunc/versions/1/content', 0, 2047);
      check(t1.status === 206 && t1.body.equals(trunc.contentByVersion.get(1)!.slice(0, 2048)),
        'trunc archive v1 content survives restart');
      const t2 = await getJson(p2, '/api/v1/archives/replay-trunc/versions/2');
      check(t2?.version?.status === 'corrupt' && t2.version.reason === 'RECORD_TRUNCATED',
        'trunc archive unreadable status survives restart');

      const st = await getJson(p2, '/api/v1/archives/replay-good/storage');
      check(st.logicalBytes <= STORAGE_LIMIT_BYTES,
        `storage cap still satisfied after restart: ${(st.logicalBytes / 1024 / 1024).toFixed(2)} MiB`);

      // The data directory contains only service-retained state (no uploaded
      // original archive file is needed or kept).
      const top = fs.readdirSync(DATA_DIR);
      check(top.length === 1 && top[0] === 'archives', `data dir layout is archives-only (got ${top.join(',')})`);
    });
  } catch (err) {
    failures.push(`replay harness exception: ${(err as Error).stack ?? err}`);
    console.error('\nREPLAY HARNESS ERROR:', err);
  } finally {
    await stopServer(restarted);
    await stopServer(server);
  }

  const totalMs = elapsed();
  console.log(`\n------------------------------------------------------------`);
  console.log(`assertions passed: ${passCount}, failed: ${failures.length}`);
  console.log(`total replay wall time: ${(totalMs / 1000).toFixed(2)}s (budget ${DEADLINE_MS / 1000}s)`);
  if (totalMs > BUDGET_WARN_MS) {
    failures.push(`replay took ${totalMs}ms, approaching/exceeding the 80s budget`);
  }
  if (failures.length > 0) {
    console.log('\nREPLAY_FAILED');
    for (const f of failures) console.log(`  - ${f}`);
    return 1;
  }
  console.log('REPLAY_OK — full readback, corruption isolation, restart persistence and 384 MiB cap all verified');
  return 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error('FATAL', err);
  process.exit(2);
});
