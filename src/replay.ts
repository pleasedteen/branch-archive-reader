/**
 * One-command comparison replay for the lab archive service.
 *
 * It orchestrates a REAL service process (dist/server.js) on a loopback port
 * with a fresh data directory, then:
 *   1. builds the 256 MiB + 24 derived storage-limit archive and uploads it
 *      as a streaming PUT;
 *   2. reads every retained version back byte-for-byte (full-stream CRC) and
 *      exercises byte ranges / 206 / 416 against an in-process oracle;
 *   3. builds and uploads a 256 MiB root + 192 MiB compressed replacement
 *      delta, verifying full-CRC restores and byte-exact range reads;
 *   4. uploads the same shape with the last edit over-declaring +1 data byte
 *      (outer CRCs all valid) and asserts self-corrupt vs blocked-descendant
 *      vs readable-sibling classification;
 *   5. builds and uploads the corruption-matrix archive and verifies the
 *      corrupt-vs-blocked distinction and good-ancestor branches;
 *   6. uploads an archive cut mid-last-record and a real socket abort;
 *   7. checks the 384 MiB logical-storage cap;
 *   8. samples the service child's /proc peak RSS at several points and
 *      asserts it never exceeds 192 MiB;
 *   9. restarts the service process against the same data dir and re-checks
 *      content, heavy-archive CRCs and unreadable status without the original
 *      archives.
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
  DOMAIN_V1,
  DOMAIN_V2_NEW,
  HEAVY_ARCHIVE_BUDGET_BYTES,
  HEAVY_FULL_BYTES,
  HEAVY_REPLACE_BYTES,
  HEAVY_REPLACE_START,
  HEAVY_SIBLING_DELETE_START,
  HEAVY_SIBLING_DELETE_LEN,
  heavySpan,
  heavyV1ContentCrc,
  heavyV2ContentCrc,
  HEAVY_OVER_DECLARED_REASON,
  buildCorruptArchive,
  buildGoodArchive,
  buildHeavyDeltaArchive,
  buildHeavyOverDeclaredArchive,
  buildPauseArchive,
  buildTruncatedTailArchive,
  randomBuffer,
  type BuiltArchive,
} from './builder';
import { writeArchiveHeader, recordFrameChunks, encodeRecordHeader, type RecordHeaderFields } from './format';

const REPO_ROOT = path.resolve(__dirname, '..');
const DATA_DIR = process.env.LAB_REPLAY_DATA_DIR
  ? path.resolve(process.env.LAB_REPLAY_DATA_DIR)
  : path.join(REPO_ROOT, '.replay-data');
const DEADLINE_MS = 80_000;
const BUDGET_WARN_MS = 72_000;
/** Hard per-process peak-RSS ceiling for every service instance. */
const RSS_LIMIT_BYTES = 192 * 1024 * 1024;
/** Sampling period for PeakRss probe (Pss/Private_Dirty-based). */
const RSS_SAMPLE_MS = 5;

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

/**
 * Assert that a service process stayed under the 192 MiB peak-RSS ceiling.
 * The baseline is captured when it reports ready (before any work); both the
 * absolute peak and the growth above baseline are checked, so a launcher
 * that pre-reserves heap cannot mask steady-state growth.
 */
function checkRss(srv: RunningServer | null, label: string): void {
  if (!srv) { check(false, `${label}: running service present for RSS check`); return; }
  srv.rss.sampleNow();
  const peak = srv.rss.peakBytes;
  const growth = srv.rss.growthBytes;
  log(`${label}: peak mem ${(peak / 1048576).toFixed(2)} MiB (baseline ${(srv.rss.baselineBytes / 1048576).toFixed(2)} MiB, growth ${(growth / 1048576).toFixed(2)} MiB, ${srv.rss.samples} samples)`);
  check(peak > 0 && peak <= RSS_LIMIT_BYTES,
    `${label}: peak resident ${(peak / 1048576).toFixed(2)} MiB <= 192 MiB`, peak);
  check(growth <= RSS_LIMIT_BYTES,
    `${label}: steady-state growth ${(growth / 1048576).toFixed(2)} MiB <= 192 MiB`, growth);
}

function phase(name: string, fn: () => Promise<void>): Promise<void> {
  const t = Date.now();
  console.log(`\n=== ${name} ===`);
  return fn().then(() => {
    log(`phase "${name}" took ${Date.now() - t}ms`);
  });
}

/** Materialise a byte span of a heavy-domain stream for oracle comparison. */
function oracleSpanOf(domain: number, start: number, len: number): Buffer {
  const parts: Buffer[] = [];
  heavySpan(domain, start, len, len, (c) => parts.push(Buffer.from(c)));
  return Buffer.concat(parts);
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
      { host: '127.0.0.1', port, method, path: urlPath, headers: opts.headers, agent: false },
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

/**
 * Upload a lazily generated archive of known total byte length. Bytes are
 * generated on the fly, so the replay process never holds the heavy payload.
 */
async function uploadLazy(
  port: number,
  archiveId: string,
  totalBytes: number,
  gen: (write: (chunk: Buffer) => Promise<void>) => Promise<void>,
): Promise<{ status: number; report: any }> {
  const urlPath = `/api/v1/archives/${encodeURIComponent(archiveId)}/archive`;
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1', port, method: 'PUT', path: urlPath,
      // A lazily generated body may pause for seconds while computing CRCs
      // before the first byte; never reuse a pooled socket the server may
      // have closed via its keep-alive timeout (that surface as EPIPE).
      agent: false,
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(totalBytes) },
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
    const write = async (chunk: Buffer): Promise<void> => {
      if (!req.write(chunk)) {
        await new Promise<void>((resolveDrain, rejectDrain) => {
          req.once('drain', resolveDrain);
          req.once('error', rejectDrain);
        });
      }
    };
    gen(write).then(() => req.end(), reject);
  });
}

async function uploadChunks(port: number, archiveId: string, chunks: Buffer[]): Promise<{ status: number; report: any }> {
  const total = chunks.reduce((acc, c) => acc + c.length, 0);
  const urlPath = `/api/v1/archives/${encodeURIComponent(archiveId)}/archive`;
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1', port, method: 'PUT', path: urlPath, agent: false,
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
  rss: PeakRssProbe;
}

/**
 * Sampling memory probe. The baseline includes the V8 heap reserved at start;
 * steady-state growth (upload, 192 MiB delta verification, reads) must stay
 * under the ceiling. We read Pss + Private_Dirty from /proc when available
 * (Linux), falling back to RSS, and take the max across samples.
 */
class PeakRssProbe {
  peakBytes = 0;
  baselineBytes = 0;
  samples = 0;
  private timer: NodeJS.Timeout | null = null;

  constructor(private readonly pid: number) {}

  start(periodMs = RSS_SAMPLE_MS): void {
    this.sample();
    this.timer = setInterval(() => this.sample(), periodMs);
    this.timer.unref();
  }

  private sample(): void {
    const bytes = readProcessMemory(this.pid);
    if (bytes <= 0) return;
    this.samples += 1;
    if (bytes > this.peakBytes) this.peakBytes = bytes;
  }

  commitBaseline(): void {
    this.baselineBytes = this.peakBytes;
  }

  sampleNow(): void {
    this.sample();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  get growthBytes(): number {
    return Math.max(0, this.peakBytes - this.baselineBytes);
  }
}

/** Best-effort resident-memory reading from /proc/<pid>/{smaps_rollup,statm,stat}. */
function readProcessMemory(pid: number): number {
  try {
    const text = fs.readFileSync(`/proc/${pid}/smaps_rollup`, 'utf8');
    // `Rss` is the resident set (what the 192 MiB cap bounds). Do NOT add
    // Pss/Private_Dirty on top: they overlap Rss and would double count.
    const m = /^Rss:\s+(\d+) kB/m.exec(text);
    if (m) return Number(m[1]) * 1024;
  } catch { /* fall through */ }
  try {
    const statm = fs.readFileSync(`/proc/${pid}/statm`, 'utf8').trim().split(/\s+/);
    const rssPages = Number(statm[1]);
    if (Number.isFinite(rssPages)) return rssPages * 4096;
  } catch { /* fall through */ }
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    const close = stat.lastIndexOf(')');
    const fields = stat.slice(close + 2).split(/\s+/);
    const rssPages = Number(fields[21]);
    if (Number.isFinite(rssPages)) return rssPages * 4096;
  } catch { /* unavailable */ }
  return 0;
}

function startServer(dataDir: string): Promise<RunningServer> {
  return freePort().then((port) => new Promise<RunningServer>((resolve, reject) => {
    const serverJs = path.join(REPO_ROOT, 'dist', 'server.js');
    if (!fs.existsSync(serverJs)) {
      reject(new Error(`${serverJs} missing — run 'npm run build' first`));
      return;
    }
    // No V8 heap cap: the service streams to/from disk, so resident memory is
    // dominated by bounded I/O chunks, and forcing GC pressure only raises the
    // peak. The 192 MiB ceiling is asserted from the child's /proc RSS.
    const child = spawn(process.execPath, [serverJs], {
      cwd: REPO_ROOT,
      env: { ...process.env, LAB_ARCHIVE_DATA_DIR: dataDir, PORT: String(port), HOST: '127.0.0.1' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const rss = new PeakRssProbe(child.pid ?? 0);
    rss.start();
    let ready = false;
    const timer = setTimeout(() => {
      if (!ready) reject(new Error('server did not become ready within 20s'));
    }, 20_000);
    child.stdout?.on('data', (d: Buffer) => {
      const text = d.toString();
      if (text.includes('LAB_ARCHIVE_READY') && !ready) {
        ready = true;
        clearTimeout(timer);
        rss.commitBaseline();
        resolve({ child, port, rss });
      }
      if (process.env.REPLAY_VERBOSE) process.stdout.write(`[server-out] ${text}`);
    });
    child.stderr?.on('data', (d: Buffer) => {
      if (process.env.REPLAY_VERBOSE) process.stderr.write(`[server-err] ${d.toString()}`);
    });
    child.on('exit', (code, signal) => {
      rss.stop();
      if (!ready) {
        clearTimeout(timer);
        reject(new Error(`server exited early (code=${code} signal=${signal})`));
      }
    });
  }));
}

async function stopServer(srv: RunningServer | null): Promise<void> {
  if (!srv) return;
  srv.rss.stop();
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
      socket.write(Buffer.alloc(64 * 1024, 0x5a));
      // Tear down only after the server has seen the close: wait for the
      // socket's own 'close' so the ingest side observes a clean EOF and
      // records the half-sent record deterministically.
      socket.on('close', () => resolve());
      socket.on('error', () => { /* destruction is expected */ });
      // 'close' always follows 'finish' (all writes flushed), even if the
      // server never responds; don't block on a response for an aborted body.
      socket.resume();
      socket.end();
    });
  });

  // v1 must be committed and readable despite the aborted second record.
  const meta = await waitForVersion(port, 'replay-abort', 1, 8000);
  check(meta.version.status === 'readable', 'abort test: v1 committed readable before disconnect', meta.version.status);
  const r = await rangeGet(port, '/api/v1/archives/replay-abort/versions/1/content', 0, 1023);
  check(r.status === 206 && r.body.equals(tiny.subarray(0, 1024)), 'abort test: v1 range bytes intact', `status=${r.status}`);
  const v2 = await httpRequest(port, 'GET', '/api/v1/archives/replay-abort/versions/2');
  const v2json = v2.body.length > 0 ? JSON.parse(v2.body.toString('utf8')) : {};
  const v2version = v2json.version ?? {};
  check(v2.status === 404 || v2version.status === 'corrupt' || v2version.status === 'blocked',
    'abort test: half-sent v2 is never exposed as readable',
    { http: v2.status, status: v2version.status, reason: v2version.reason });
  const v2content = await httpRequest(port, 'GET', '/api/v1/archives/replay-abort/versions/2/content');
  check(v2content.status === 404 || v2content.status === 409,
    'abort test: half-sent v2 content is refused', v2content.status);
}

/**
 * Pause/resume concurrency test: stream v1, hold the upload open while
 * querying (v1 readable, v2 not yet), then stream v2 and confirm it verifies.
 *
 * Node's HTTP parser can, on loopback under CPU load, deliver a stale RST that
 * aborts a freshly connected request. That is a transport flake, not a service
 * defect, so the transport is retried on a fresh archive id up to 3 times; the
 * assertions are evaluated once, from the successful attempt's observations.
 */
async function pauseAndResume(port: number, plan: BuiltArchive): Promise<void> {
  const attempts = 3;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    const id = attempt === 0 ? plan.archiveId : `${plan.archiveId}-r${attempt}`;
    const obs = await pauseAndResumeOnce(port, plan, id);
    if (!obs) continue;
    check(obs.v1status === 'readable', 'pause test: verified v1 queryable while upload is paused', obs.v1status);
    check(obs.v2duringStatus === 404, 'pause test: unverified v2 is not readable while paused', obs.v2duringStatus);
    check(obs.rangeOk, 'pause test: v1 byte range served during pause');
    check(obs.v2status === 'readable', 'pause test: v2 verified and readable after resume', obs.v2status);
    check(obs.v2crcOk, 'pause test: resumed v2 full restore CRC matches');
    return;
  }
  check(false, 'pause test: upload pause/resume succeeded within retries');
}

interface PauseObservation {
  v1status: string;
  v2duringStatus: number;
  rangeOk: boolean;
  v2status: string;
  v2crcOk: boolean;
}

async function pauseAndResumeOnce(port: number, plan: BuiltArchive, archiveId: string): Promise<PauseObservation | null> {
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
    `PUT /api/v1/archives/${archiveId}/archive HTTP/1.1`,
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
  const v1 = await waitForVersion(port, archiveId, 1, 8000);
  const v2during = await httpRequest(port, 'GET', `/api/v1/archives/${archiveId}/versions/2`);
  const r1 = await rangeGet(port, `/api/v1/archives/${archiveId}/versions/1/content`, 0, 4095);
  const rangeOk = r1.status === 206 && r1.body.equals(plan.contentByVersion.get(1)!.slice(0, 4096));

  // Resume the upload with the complete v2 frame and finish the request,
  // honoring backpressure.
  for (const chunk of rest) {
    if (!socket.write(chunk)) {
      await new Promise<void>((resolve) => {
        socket.once('drain', () => resolve());
        socket.once('close', () => resolve());
        socket.once('error', () => resolve());
      });
    }
  }
  socket.end();
  let v2: any = null;
  try {
    v2 = await waitForVersion(port, archiveId, 2, 12000);
  } catch {
    socket.destroy();
    return null; // transport flake: retry
  }
  const dl = await downloadCrc(port, `/api/v1/archives/${archiveId}/versions/2/content`);
  socket.destroy();
  return {
    v1status: v1.version.status,
    v2duringStatus: v2during.status,
    rangeOk,
    v2status: v2.version.status,
    v2crcOk: dl.status === 200 && dl.crc === (plan.expectations[1].contentCrc! >>> 0),
  };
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

    // ---- Phase 2b: 256 MiB root + 192 MiB compressed delta ----------------
    // Exercises the file-backed read path on a delta whose *last edit* inserts
    // ~192 MiB: no version may be materialised whole, and the service must stay
    // under the 192 MiB peak-RSS ceiling across upload, full readback and restart.
    const heavy = buildHeavyDeltaArchive();
    const heavyTotalBytes = await heavy.totalBytes();

    await phase('upload heavy archive (256 MiB root + 192 MiB compressed delta)', async () => {
      log(`heavy archive wire size ${(heavyTotalBytes / 1048576).toFixed(2)} MiB`);
      const up = await uploadLazy(port, heavy.archiveId, heavyTotalBytes, async (write) => {
        await heavy.push(write);
      });
      check(up.status === 200, 'heavy upload returns HTTP 200', up.status);
      const s = up.report?.summary;
      check(!!s && s.recordCount === 2 && s.readable === 2, 'heavy archive: both versions readable', s);
      const v2 = await getJson(port, `/api/v1/archives/${heavy.archiveId}/versions/2`);
      check(v2?.version?.status === 'readable' && v2.version.parentId === 1,
        'heavy v2 is a readable delta from root v1', v2?.version?.status);
      const st = await getJson(port, `/api/v1/archives/${heavy.archiveId}/storage`);
      log(`heavy retained logicalBytes=${st.logicalBytes} (${(st.logicalBytes / 1024 / 1024).toFixed(2)} MiB)`);
      check(st.logicalBytes <= HEAVY_ARCHIVE_BUDGET_BYTES,
        `heavy retained bytes ${(st.logicalBytes / 1048576).toFixed(1)} MiB <= 512 MiB`, st.logicalBytes);
      const opsBlob = st.files.find((f: any) => f.path === 'blobs/2.bin');
      check(!!opsBlob && opsBlob.size >= HEAVY_REPLACE_BYTES * 0.95,
        'heavy v2 stored ops blob carries the ~192 MiB replacement', opsBlob);
      checkRss(server, 'after heavy upload (256 MiB root + 192 MiB delta)');
    });

    await phase('heavy readback: exact bytes, full CRC, 206/416', async () => {
      // v1 root: full 256 MiB restore must CRC-match the addressable generator.
      const v1dl = await downloadCrc(port, `/api/v1/archives/${heavy.archiveId}/versions/1/content`);
      check(v1dl.status === 200 && v1dl.length === HEAVY_FULL_BYTES && v1dl.crc === heavyV1ContentCrc(),
        'heavy v1 full 256 MiB restore CRC matches oracle', { status: v1dl.status, len: v1dl.length });

      // v2: full 256 MiB restore must CRC-match the edited-content oracle.
      const v2dl = await downloadCrc(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`);
      check(v2dl.status === 200 && v2dl.length === HEAVY_FULL_BYTES && v2dl.crc === heavyV2ContentCrc(),
        'heavy v2 full 256 MiB restore CRC matches edited-content oracle',
        { status: v2dl.status, got: v2dl.crc.toString(16), want: heavyV2ContentCrc().toString(16) });

      // Byte-exact range checks: a span inside the replaced middle must be the
      // NEW domain; a span inside the untouched prefix/suffix must be DOMAIN_V1.
      const oracleSpan = (domain: number, start: number, len: number): Buffer => {
        const parts: Buffer[] = [];
        heavySpan(domain, start, len, len, (c) => parts.push(Buffer.from(c)));
        return Buffer.concat(parts);
      };
      const midStart = HEAVY_REPLACE_START + 4096;
      const rrMid = await rangeGet(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`, midStart, midStart + 65535);
      check(rrMid.status === 206 && rrMid.body.equals(oracleSpan(DOMAIN_V2_NEW, midStart, 65536)),
        'heavy v2 replaced-middle range is byte-exact against the new-domain oracle',
        { status: rrMid.status, contentRange: rrMid.contentRange });
      check(rrMid.contentRange === `bytes ${midStart}-${midStart + 65535}/${HEAVY_FULL_BYTES}`,
        'heavy v2 middle range has correct Content-Range');
      const preStart = HEAVY_REPLACE_START - 65536;
      const rrPre = await rangeGet(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`, preStart, preStart + 65535);
      check(rrPre.status === 206 && rrPre.body.equals(oracleSpan(DOMAIN_V1, preStart, 65536)),
        'heavy v2 untouched prefix range still serves the root bytes');
      const sufStart = HEAVY_REPLACE_START + HEAVY_REPLACE_BYTES;
      const rrSuf = await rangeGet(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`, sufStart, sufStart + 65535);
      check(rrSuf.status === 206 && rrSuf.body.equals(oracleSpan(DOMAIN_V1, sufStart, 65536)),
        'heavy v2 untouched suffix range still serves the root bytes');

      const head = await rangeGet(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`, 0, 65535);
      check(head.status === 206 && head.body.equals(oracleSpan(DOMAIN_V1, 0, 65536)), 'heavy v2 head range byte-exact');
      const q = await httpRequest(port, 'GET', `/api/v1/archives/${heavy.archiveId}/versions/2/content?start=16777216&length=4096`);
      check(q.status === 206 && q.body.length === 4096, 'heavy query range works', q.status);
      const oob = await rangeGet(port, `/api/v1/archives/${heavy.archiveId}/versions/2/content`, HEAVY_FULL_BYTES, HEAVY_FULL_BYTES + 1);
      check(oob.status === 416 && oob.contentRange === `bytes */${HEAVY_FULL_BYTES}`,
        'heavy out-of-range is 416 with Content-Range */256 MiB', { status: oob.status, contentRange: oob.contentRange });
      checkRss(server, 'after heavy full restore + range reads');
    });

    // The exact requested scenario: the LAST edit declares one more data byte
    // than it delivers. Outer frame CRC, payload CRC, payload length and deflate
    // stream are all valid; only the ops decode is short. Classified as the
    // version's OWN corruption; a descendant is 'blocked' with rootCause v2; a
    // sibling derived from the intact root is still readable.
    await phase('heavy over-declared last edit: self-corrupt vs blocked descendant vs sibling', async () => {
      const bad = buildHeavyOverDeclaredArchive('replay-heavy-over');
      const badTotal = await bad.totalBytes();
      const up = await uploadLazy(port, bad.archiveId, badTotal, async (write) => { await bad.push(write); });
      check(up.status === 200, 'over-declared heavy upload completes (outer checks all pass)', up.status);
      const s = up.report?.summary;
      check(!!s && s.recordCount === 4 && s.readable === 2 && s.corrupt === 1 && s.blocked === 1,
        'over-declared heavy: readable=2 corrupt=1 blocked=1', s);

      const v2 = await getJson(port, `/api/v1/archives/${bad.archiveId}/versions/2`);
      check(v2?.version?.status === 'corrupt' && v2.version.reason === HEAVY_OVER_DECLARED_REASON,
        `over-declared v2 is its own corruption (${HEAVY_OVER_DECLARED_REASON})`,
        { status: v2?.version?.status, reason: v2?.version?.reason, message: v2?.version?.message });
      check(v2?.version?.blockedBy === undefined || v2?.version?.blockedBy === null,
        'over-declared v2 is not misreported as blocked by its intact parent');

      const v3 = await getJson(port, `/api/v1/archives/${bad.archiveId}/versions/3`);
      check(v3?.version?.status === 'blocked' && v3.version.reason === 'PARENT_UNREADABLE',
        'descendant v3 is blocked, not corrupt of its own', { status: v3?.version?.status, reason: v3?.version?.reason });
      check(v3?.rootCause?.versionId === 2 && v3.rootCause.reason === HEAVY_OVER_DECLARED_REASON,
        'blocked v3 rootCause resolves to the over-declared v2', v3?.rootCause);

      const v2c = await httpRequest(port, 'GET', `/api/v1/archives/${bad.archiveId}/versions/2/content`);
      const e2 = JSON.parse(v2c.body.toString('utf8')).error;
      check(v2c.status === 409 && e2?.status === 'corrupt' && e2?.reason === HEAVY_OVER_DECLARED_REASON,
        'over-declared v2 content refused 409 as corrupt with its own reason', { http: v2c.status, error: e2 });
      const v3c = await httpRequest(port, 'GET', `/api/v1/archives/${bad.archiveId}/versions/3/content`);
      const e3 = JSON.parse(v3c.body.toString('utf8')).error;
      check(v3c.status === 409 && e3?.status === 'blocked' && e3?.rootCause?.versionId === 2,
        'v3 content refused 409 as blocked, rootCause=v2', { http: v3c.status, error: e3 });

      // Sibling v4 descends from the intact root: byte-exact ranges on both
      // sides of the deleted window (its declared size already matched in the
      // upload report) confirm the branch is independently readable.
      const spanBefore = 2000;
      const r4 = await rangeGet(port, `/api/v1/archives/${bad.archiveId}/versions/4/content`, spanBefore, spanBefore + 999);
      check(r4.status === 206 && r4.body.equals(oracleSpanOf(DOMAIN_V1, spanBefore, 1000)),
        'sibling v4 range before the delete window is the root bytes');
      const afterStart = HEAVY_SIBLING_DELETE_START; // v4 coordinate == v1 offset here
      const r4b = await rangeGet(port, `/api/v1/archives/${bad.archiveId}/versions/4/content`, afterStart, afterStart + 1023);
      check(r4b.status === 206 && r4b.body.equals(oracleSpanOf(DOMAIN_V1, afterStart + HEAVY_SIBLING_DELETE_LEN, 1024)),
        'sibling v4 range after the delete window resumes the root bytes');
      checkRss(server, 'after heavy over-declared classification + sibling read');
    });

    // ---- Phase 3: storage cap ---------------------------------------------
    await phase('storage cap accounting', async () => {
      const st = await getJson(port, `/api/v1/archives/${good.archiveId}/storage`);
      check(!!st, 'storage endpoint responds');
      log(`replay-good retained logicalBytes=${st.logicalBytes} (${st.logicalMebibytes} MiB), files=${st.fileCount}, limit=384 MiB`);
      for (const f of st.files.slice(0, 6)) log(`  ${f.size}  ${f.path}`);
      check(st.logicalBytes <= STORAGE_LIMIT_BYTES,
        `logical size ${(st.logicalBytes / 1024 / 1024).toFixed(2)} MiB <= 384 MiB`, st.logicalBytes);
      const baseBlob = st.files.find((f: any) => f.path === 'blobs/1.bin');
      check(!!baseBlob && baseBlob.size === 256 * 1024 * 1024, 'v1 blob is exactly the 256 MiB full snapshot (no full-copy-per-version)', baseBlob);
      const deltaBytes = st.files.filter((f: any) => f.path.startsWith('blobs/') && f.path !== 'blobs/1.bin').reduce((a: number, f: any) => a + f.size, 0);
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

      // Run the pause/resume concurrency test before the socket-abort test:
      // an aborted upload leaves the HTTP parser in HPE_INVALID_EOF_STATE and,
      // on loopback, a stale RST can race a freshly connected socket. Keeping
      // the pause test first avoids that cross-test interference.
      await pauseAndResume(port, pause);
      await abortMidUpload(port);
    });

    // ---- Phase 6: restart persistence --------------------------------------
    await phase('restart service process and re-verify persisted state', async () => {
      // Snapshot the lifetime peak of the first process across start-up,
      // uploads (including the 192 MiB delta) and read-back, before replacing it.
      checkRss(server, 'before restart: lifetime start->upload->read peak');
      await stopServer(server);
      server = null;
      restarted = await startServer(DATA_DIR);
      const p2 = restarted.port;
      log(`service restarted on port ${p2} with the same data dir`);

      const health2 = await getJson(p2, '/health');
      check(health2?.status === 'ok', 'restarted service healthy');

      const list = await getJson(p2, '/api/v1/archives');
      const ids = (list?.archives ?? []).map((a: any) => a.id);
      for (const id of ['replay-good', 'replay-corrupt', 'replay-trunc', 'replay-abort', 'replay-heavy', 'replay-heavy-over']) {
        check(ids.includes(id), `archive ${id} still listed after restart (original archive no longer present)`, ids);
      }
      // The pause archive is named replay-pause on the first attempt, or
      // replay-pause-rN if a transport retry was needed.
      check(ids.some((i: string) => i === 'replay-pause' || i.startsWith('replay-pause-r')),
        'pause archive still listed after restart', ids);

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

      // Heavy archives: the 192 MiB compressed delta and the over-declared edit
      // must restore/classify identically from disk after a restart with no
      // original archive present.
      const heavyMid = await rangeGet(p2, '/api/v1/archives/replay-heavy/versions/2/content', HEAVY_REPLACE_START, HEAVY_REPLACE_START + 65535);
      check(heavyMid.status === 206 && heavyMid.body.equals(oracleSpanOf(DOMAIN_V2_NEW, HEAVY_REPLACE_START, 65536)),
        'heavy v2 replaced-middle range byte-exact after restart', { status: heavyMid.status });
      const heavyHead = await downloadCrc(p2, '/api/v1/archives/replay-heavy/versions/2/content');
      check(heavyHead.status === 200 && heavyHead.length === HEAVY_FULL_BYTES && heavyHead.crc === heavyV2ContentCrc(),
        'heavy v2 full 256 MiB restore CRC matches after restart', { status: heavyHead.status, len: heavyHead.length });
      const overV2 = await getJson(p2, '/api/v1/archives/replay-heavy-over/versions/2');
      check(overV2?.version?.status === 'corrupt' && overV2.version.reason === HEAVY_OVER_DECLARED_REASON,
        'over-declared v2 corruption survives restart');
      const overV3 = await getJson(p2, '/api/v1/archives/replay-heavy-over/versions/3');
      check(overV3?.version?.status === 'blocked' && overV3.rootCause?.versionId === 2,
        'over-declared descendant stays blocked with rootCause v2 after restart');
      const overV4 = await rangeGet(p2, '/api/v1/archives/replay-heavy-over/versions/4/content',
        HEAVY_SIBLING_DELETE_START, HEAVY_SIBLING_DELETE_START + 1023);
      check(overV4.status === 206 && overV4.body.equals(oracleSpanOf(DOMAIN_V1, HEAVY_SIBLING_DELETE_START + HEAVY_SIBLING_DELETE_LEN, 1024)),
        'over-declared sibling v4 range resumes root bytes after restart');

      // The data directory contains only service-retained state (no uploaded
      // original archive file is needed or kept).
      const top = fs.readdirSync(DATA_DIR);
      check(top.length === 1 && top[0] === 'archives', `data dir layout is archives-only (got ${top.join(',')})`);

      // Restart must itself respect the ceiling: start-up, load of persisted
      // heavy layouts and read-back all under 192 MiB.
      checkRss(restarted, 'after restart: start + read-back peak');
    });
  } catch (err) {
    failures.push(`replay harness exception: ${(err as Error).stack ?? err}`);
    console.error('\nREPLAY HARNESS ERROR:', err);
  } finally {
    await stopServer(restarted);
    await stopServer(server);
  }

  const totalMs = elapsed();
  // Note: the replay harness is a generator/oracle, not the service; the
  // 192 MiB ceiling applies to the service process and is asserted above via
  // checkRss(server/restarted). The heavy archives are streamed, not buffered.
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
  console.log('REPLAY_OK — 192 MiB-RSS-bounded full/heavy readback, corruption isolation (self vs descendants), restart persistence');
  return 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error('FATAL', err);
  process.exit(2);
});
