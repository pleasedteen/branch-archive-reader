/**
 * One-command GOOD vs BAD chunk-repair comparison replay for LABARC/2.
 *
 * It orchestrates a REAL service process (dist/server.js) on a loopback port
 * with a fresh data directory and runs the exact scenario from the task:
 *
 *   1. Build a 32 MiB near-incompressible FULL version split into 32 x 1 MiB
 *      plaintext chunks (LCK1 container, codec=2), plus descendants v2/v3/v4
 *      (one deep chain), an independently corruptible descendant v7, and an
 *      independent always-readable branch v5(RAW FULL) -> v6.
 *   2. Stream-upload the same plan to two archives: `repair-good` and
 *      `repair-bad`; also upload a small chunked archive with an already
 *      truncated chunk to verify ingest-time chunk classification.
 *   3. Stop the service, then inject out-of-band storage damage: truncate
 *      chunk #7's deflate stream in blobs/1.bin (directory rebuilt so every
 *      other chunk stays locatable) and flip one byte of blobs/7.bin (the
 *      descendant's own damage).
 *   4. Start the service again against the same data directory (restart before
 *      repair).
 *   5. BAD arm: GET .../chunks names chunk 7 with CHUNK_DEFLATE_TRUNCATED and
 *      root-cause/blocked classification; a wrong chunk (another index's
 *      genuine chunk), arbitrary bytes and a wrong-index repair are all
 *      rejected (409) and the blob CRC stays unchanged.
 *   6. GOOD arm with an explicit maintenance-uplink meter covering the query
 *      -> repair window: the correct pristine chunk #7 is uploaded once
 *      (~1 MiB); the server verifies plaintext CRC + whole content CRC,
 *      rebuilds the byte-identical container, publishes v1 readable and
 *      revalidates the subtree: v2/v3/v4 recover (range/CRC exact), v7 is
 *      reported corrupt/PAYLOAD_CRC_MISMATCH by its own checks; v5/v6 stay
 *      readable throughout. The measured cumulative uplink is asserted <= 2 MiB.
 *   7. Restart the service a third time and re-verify every repaired state,
 *      the self-corrupt descendant, the untouched branch and the still-broken
 *      bad arm from disk.
 *
 * Exits 0 and prints REPAIR_REPLAY_OK only when every assertion passes and the
 * run stays under the 80-second budget.
 */
import { spawn, type ChildProcess } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import type { AddressInfo } from 'node:net';
import { crc32, Crc32Hasher } from './crc';
import { SegmentedContent } from './delta';
import {
  buildChunkedRepairPlan,
  buildChunkedUploadCorruptArchive,
  CHUNKED_PLAN_BAD_INDEX,
  type ChunkedRepairPlan,
} from './builder';
import { damageChunkTruncated } from './chunked';

const REPO_ROOT = path.resolve(__dirname, '..');
const DATA_DIR = process.env.LAB_REPAIR_DATA_DIR
  ? path.resolve(process.env.LAB_REPAIR_DATA_DIR)
  : path.join(REPO_ROOT, '.repair-data');
const DEADLINE_MS = 80_000;
const BUDGET_FAIL_MS = 80_000;
const MIB = 1024 * 1024;
const UPLINK_LIMIT_BYTES = 2 * MIB;

const GOOD_ID = 'repair-good';
const BAD_ID = 'repair-bad';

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

async function phase(name: string, fn: () => Promise<void>): Promise<void> {
  const t = Date.now();
  console.log(`\n=== ${name} ===`);
  await fn();
  log(`phase "${name}" took ${Date.now() - t}ms`);
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

interface HttpResult {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
  json: any;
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
        res.on('end', () => {
          const body = Buffer.concat(chunks);
          let json: any = null;
          try { json = body.length ? JSON.parse(body.toString('utf8')) : null; } catch { json = null; }
          resolve({ status: res.statusCode ?? 0, headers: res.headers, body, json });
        });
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
  return r.json;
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

async function downloadCrc(port: number, urlPath: string): Promise<{ status: number; crc: number; length: number }> {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: '127.0.0.1', port, path: urlPath }, (res) => {
      const hasher = new Crc32Hasher();
      let length = 0;
      res.on('data', (c: Buffer) => { hasher.update(c); length += c.length; });
      res.on('end', () => resolve({ status: res.statusCode ?? 0, crc: hasher.digest() >>> 0, length }));
      res.on('error', reject);
    });
    req.on('error', reject);
  });
}

async function rangeGet(port: number, urlPath: string, start: number, end: number): Promise<{
  status: number; body: Buffer; contentRange?: string;
}> {
  const r = await httpRequest(port, 'GET', urlPath, { headers: { Range: `bytes=${start}-${end}` } });
  return { status: r.status, body: r.body, contentRange: r.headers['content-range'] as string | undefined };
}

interface CountedResult {
  status: number;
  json: any;
  bodyBytes: number;
  /** TCP stream bytes written by this request's fresh socket (line+headers+body). */
  socketBytes: number;
}

/** Request over a fresh connection so socket.bytesWritten measures one exchange. */
function countedRequest(
  port: number,
  method: string,
  urlPath: string,
  body?: Buffer,
): Promise<CountedResult> {
  return new Promise((resolve, reject) => {
    const headers: Record<string, string> = {};
    if (body) {
      headers['Content-Type'] = 'application/octet-stream';
      headers['Content-Length'] = String(body.length);
    }
    const req = http.request({
      host: '127.0.0.1', port, method, path: urlPath, headers, agent: false,
    }, (res) => {
      const parts: Buffer[] = [];
      res.on('data', (c: Buffer) => parts.push(c));
      res.on('end', () => {
        const raw = Buffer.concat(parts);
        let json: any = null;
        try { json = raw.length ? JSON.parse(raw.toString('utf8')) : null; } catch { json = null; }
        const socketBytes = req.socket ? req.socket.bytesWritten : 0;
        resolve({ status: res.statusCode ?? 0, json, bodyBytes: body?.length ?? 0, socketBytes });
      });
      res.on('error', reject);
    });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

async function assertRangeOracle(
  port: number,
  archiveId: string,
  versionId: number,
  oracle: SegmentedContent,
  ranges: Array<[number, number]>,
  label: string,
): Promise<void> {
  const urlPath = `/api/v1/archives/${archiveId}/versions/${versionId}/content`;
  for (const [start, end] of ranges) {
    const rr = await rangeGet(port, urlPath, start, end);
    const expected = oracle.slice(start, end + 1);
    check(
      rr.status === 206 && rr.body.equals(expected) && rr.contentRange === `bytes ${start}-${end}/${oracle.size}`,
      `${label} v${versionId} range [${start},${end}] exact (${end - start + 1} B)`,
      { status: rr.status, contentRange: rr.contentRange, got: rr.body.length, want: expected.length },
    );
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
      if (process.env.REPAIR_REPLAY_VERBOSE) process.stdout.write(`[server-out] ${text}`);
    });
    child.stderr?.on('data', (d: Buffer) => {
      if (process.env.REPAIR_REPLAY_VERBOSE) process.stderr.write(`[server-err] ${d.toString()}`);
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

function archiveDir(archiveId: string): string {
  return path.join(DATA_DIR, 'archives', archiveId);
}

function blobFile(archiveId: string, versionId: number): string {
  return path.join(archiveDir(archiveId), 'blobs', `${versionId}.bin`);
}

function chunksPath(archiveId: string, versionId: number): string {
  return `/api/v1/archives/${archiveId}/versions/${versionId}/chunks`;
}

// ---------------------------------------------------------------------------
// Main comparison
// ---------------------------------------------------------------------------

async function main(): Promise<number> {
  console.log('LAB ARCHIVE — LABARC/2 chunked compression GOOD/BAD repair comparison');
  console.log(`repo=${REPO_ROOT}`);
  console.log(`data=${DATA_DIR}`);
  console.log(`deadline=${DEADLINE_MS / 1000}s`);

  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(DATA_DIR, { recursive: true });

  const plan: ChunkedRepairPlan = buildChunkedRepairPlan(GOOD_ID);
  const uploadCorrupt = buildChunkedUploadCorruptArchive();
  const k = CHUNKED_PLAN_BAD_INDEX;
  check(plan.badChunkIndex === k && plan.chunkCount === 32, 'plan uses 32 chunks with the designated bad index', {
    bad: plan.badChunkIndex, count: plan.chunkCount,
  });
  const kStart = k * plan.chunkPlainSize;
  log(`plan built: root=${plan.rootPlain.length} bytes, chunks=${plan.chunkCount} x ${plan.chunkPlainSize}, ` +
    `container=${plan.container.length} bytes, badIndex=${k}, chunk[${k}] compressed=${plan.compressedChunks[k].length} B`);

  let s1: RunningServer | null = null;
  let s2: RunningServer | null = null;
  let s3: RunningServer | null = null;
  const damagedBlobCrc = new Map<string, number>();

  try {
    // ---- Phase 1: upload both arms + upload-time truncated classification ----
    s1 = await startServer(DATA_DIR);
    const p1 = s1.port;
    log(`service #1 started on port ${p1}`);
    const health = await getJson(p1, '/health');
    check(health?.status === 'ok', 'service #1 healthy', health);

    await phase('upload chunked plan to good + bad arms and a truncated-chunk archive', async () => {
      for (const id of [GOOD_ID, BAD_ID]) {
        const up = await uploadChunks(p1, id, plan.chunks);
        check(up.status === 200, `[${id}] chunked plan upload returns 200`, up.status);
        const s = up.report?.summary;
        check(!!s && s.recordCount === 7 && s.readable === 7 && s.corrupt === 0 && s.blocked === 0,
          `[${id}] all 7 records verified readable (chunked v1 + 6 deltas/branches)`, s);
        const detail = await getJson(p1, `/api/v1/archives/${id}`);
        check(detail?.versions?.length === 7 && detail.versions.every((v: any) => v.status === 'readable'),
          `[${id}] archive detail lists 7 readable versions`);
      }

      // Upload-time truncated chunk classification. Corrupt records do not
      // retain a blob (same rule as LABARC/1 corrupt records), so the precise
      // chunk index is published in the version meta's `chunked` summary.
      const upc = await uploadChunks(p1, uploadCorrupt.archiveId, uploadCorrupt.chunks);
      check(upc.status === 200, 'upload-corrupt chunked archive upload completes (per-record failure)', upc.status);
      const rec1 = upc.report?.records?.find((r: any) => r.versionId === 1);
      check(rec1?.status === 'corrupt' && rec1?.reason === 'CHUNK_DEFLATE_TRUNCATED',
        'uploaded truncated chunk classified corrupt/CHUNK_DEFLATE_TRUNCATED', rec1);
      const ucDetail = await httpRequest(p1, 'GET', `/api/v1/archives/${uploadCorrupt.archiveId}/versions/1`);
      const ucV = ucDetail.json?.version;
      check(ucDetail.status === 200 && ucV?.status === 'corrupt' && ucV?.reason === 'CHUNK_DEFLATE_TRUNCATED' &&
        Array.isArray(ucV?.chunked?.badIndexes) && ucV.chunked.badIndexes.length === 1 &&
        ucV.chunked.badIndexes[0] === 2 && ucV.chunked.firstBadIndex === 2,
        'ingest-time classification persists exactly chunk #2 in version.chunked', ucV?.chunked);

      // Baseline oracle reads on the good arm.
      const dl1 = await downloadCrc(p1, `/api/v1/archives/${GOOD_ID}/versions/1/content`);
      const v1Crc = plan.expectations[0].contentCrc! >>> 0;
      check(dl1.status === 200 && dl1.length === plan.rootPlain.length && dl1.crc === v1Crc,
        'baseline good-arm v1 full restore CRC matches 32 MiB oracle', { got: dl1.crc.toString(16), want: v1Crc.toString(16) });
      const r0 = await rangeGet(p1, `/api/v1/archives/${GOOD_ID}/versions/1/content`, 0, 4095);
      check(r0.status === 206 && r0.body.equals(plan.rootPlain.subarray(0, 4096)),
        'baseline v1 head range exact');
      const r6 = await rangeGet(p1, `/api/v1/archives/${GOOD_ID}/versions/6/content`, 4096, 4351);
      check(r6.status === 206 && r6.body.equals(plan.contentByVersion.get(6)!.slice(4096, 4352)),
        'baseline independent branch v6 range exact');
    });

    // ---- Phase 2: stop service and inject the two kinds of storage damage --
    await phase('stop service and inject chunk truncation + descendant blob damage on disk', async () => {
      await stopServer(s1);
      s1 = null;

      for (const id of [GOOD_ID, BAD_ID]) {
        const v1Blob = blobFile(id, 1);
        const onDisk = fs.readFileSync(v1Blob);
        check(onDisk.equals(plan.container), `[${id}] retained blobs/1.bin is exactly the uploaded LCK1 container (${plan.container.length} B)`);
        const damage = damageChunkTruncated(plan.container, k, 96);
        fs.writeFileSync(v1Blob, damage.damaged);
        damagedBlobCrc.set(id, crc32(damage.damaged) >>> 0);
        log(`[${id}] chunk #${k} truncated by ${damage.removedTailBytes} B; damaged container ${damage.damaged.length} B ` +
          `(original ${plan.container.length} B); other ${plan.chunkCount - 1} chunks stay at directory offsets`);

        // Independent damage to descendant v7's retained delta blob.
        const v7Blob = blobFile(id, 7);
        const b7 = fs.readFileSync(v7Blob);
        b7[100] ^= 0xff;
        fs.writeFileSync(v7Blob, b7);
      }
      check(fs.existsSync(blobFile(GOOD_ID, 1)) && fs.existsSync(blobFile(BAD_ID, 1)), 'damage injected into both arms');
    });

    // ---- Phase 3: restart against the damaged data dir (restart before repair)
    s2 = await startServer(DATA_DIR);
    const p2 = s2.port;
    log(`service #2 started on port ${p2} with the damaged data dir`);
    check((await getJson(p2, '/health'))?.status === 'ok', 'restarted service #2 healthy');

    // ---- Phase 4: BAD arm — diagnosis + wrong-piece rejection ---------------
    await phase('BAD arm: locate chunk #7 and reject every wrong repair piece', async () => {
      const diag = await httpRequest(p2, 'GET', chunksPath(BAD_ID, 1));
      const d = diag.json?.diagnosis;
      check(diag.status === 200, 'bad-arm chunks diagnosis returns 200', diag.status);
      check(d?.containerValid === true && d?.ok === false && Array.isArray(d.badIndexes) && d.badIndexes.length === 1 && d.badIndexes[0] === k,
        `bad-arm diagnosis reports exactly badIndexes=[${k}]`, d?.badIndexes);
      const entry = d?.chunks?.[k];
      check(entry?.state === 'deflate-truncated' && entry?.reason === 'CHUNK_DEFLATE_TRUNCATED',
        `bad-arm chunk #${k} classified deflate-truncated/CHUNK_DEFLATE_TRUNCATED`, entry);
      check(diag.json?.repair?.path === chunksPath(BAD_ID, 1) + `/${k}`, 'diagnosis response points at the repair endpoint for chunk #7', diag.json?.repair);
      const v1detail = diag.json?.version;
      check(v1detail?.status === 'corrupt' && v1detail?.reason === 'CHUNK_DEFLATE_TRUNCATED' &&
        v1detail?.chunked?.firstBadIndex === k,
        'diagnosis persists v1 corrupt with precise chunk reason/index', { status: v1detail?.status, reason: v1detail?.reason });

      const v2 = await getJson(p2, `/api/v1/archives/${BAD_ID}/versions/2`);
      check(v2?.version?.status === 'blocked' && v2?.version?.blockedBy?.versionId === 1 &&
        v2.version.blockedBy.reason === 'CHUNK_DEFLATE_TRUNCATED',
        'bad-arm descendant v2 blocked by corrupted v1/chunk reason', v2?.version?.blockedBy);
      check(v2?.rootCause?.versionId === 1 && v2.rootCause?.reason === 'CHUNK_DEFLATE_TRUNCATED',
        'bad-arm v2 rootCause resolves to chunk-corrupt v1', v2?.rootCause);
      const v7 = await getJson(p2, `/api/v1/archives/${BAD_ID}/versions/7`);
      check(v7?.version?.status === 'blocked', 'bad-arm v7 (independently damaged blob) is blocked behind v1 before repair', v7?.version?.status);

      // While the root is blocked, the untouched independent branch still reads.
      const v6 = await rangeGet(p2, `/api/v1/archives/${BAD_ID}/versions/6/content`, 4096, 4351);
      check(v6.status === 206 && v6.body.equals(plan.contentByVersion.get(6)!.slice(4096, 4352)),
        'bad-arm independent branch v6 stays readable while v1 is damaged');
      const v2content = await httpRequest(p2, 'GET', `/api/v1/archives/${BAD_ID}/versions/2/content`);
      check(v2content.status === 409 && v2content.json?.error?.status === 'blocked',
        'blocked v2 content refused 409 before repair', v2content.status);

      // Non-chunked version must not accept the chunk diagnosis API.
      const notChunked = await httpRequest(p2, 'GET', chunksPath(BAD_ID, 5));
      check(notChunked.status === 400 && notChunked.json?.error?.code === 'CHUNK_REPAIR_NOT_SUPPORTED',
        'chunks API rejects a RAW FULL version with CHUNK_REPAIR_NOT_SUPPORTED', { status: notChunked.status, code: notChunked.json?.error?.code });

      const blobCrcBefore = crc32(fs.readFileSync(blobFile(BAD_ID, 1))) >>> 0;
      check(blobCrcBefore === damagedBlobCrc.get(BAD_ID), 'bad-arm damaged blob CRC baseline matches injected image');

      // Wrong piece A: a genuine chunk belonging to index k+1, posted for k.
      const wrongOther = plan.compressedChunks[(k + 1) % plan.chunkCount];
      const rejA = await httpRequest(p2, 'PUT', chunksPath(BAD_ID, 1) + `/${k}`, {
        headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(wrongOther.length) },
        body: wrongOther,
      });
      check(rejA.status === 409 && rejA.json?.error?.code === 'CHUNK_REPAIR_VERIFY_FAILED',
        'WRONG PIECE (other index genuine chunk) rejected 409 CHUNK_REPAIR_VERIFY_FAILED',
        { status: rejA.status, code: rejA.json?.error?.code, details: rejA.json?.error });
      check((crc32(fs.readFileSync(blobFile(BAD_ID, 1))) >>> 0) === blobCrcBefore,
        'blob unchanged after wrong-piece attempt A');

      // Wrong piece B: arbitrary 1 MiB bytes for index k.
      const garbage = Buffer.alloc(plan.chunkPlainSize, 0x5a);
      const rejB = await httpRequest(p2, 'PUT', chunksPath(BAD_ID, 1) + `/${k}`, {
        headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(garbage.length) },
        body: garbage,
      });
      check(rejB.status === 409 && rejB.json?.error?.code === 'CHUNK_REPAIR_VERIFY_FAILED',
        'WRONG PIECE (non-deflate garbage) rejected 409 CHUNK_REPAIR_VERIFY_FAILED',
        { status: rejB.status, code: rejB.json?.error?.code });
      check((crc32(fs.readFileSync(blobFile(BAD_ID, 1))) >>> 0) === blobCrcBefore,
        'blob unchanged after wrong-piece attempt B');

      // Wrong index: the correct chunk k bytes posted to the healthy index k+1.
      const correctK = plan.compressedChunks[k];
      const rejC = await httpRequest(p2, 'PUT', chunksPath(BAD_ID, 1) + `/${(k + 1) % plan.chunkCount}`, {
        headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(correctK.length) },
        body: correctK,
      });
      check(rejC.status === 409 && rejC.json?.error?.code === 'CHUNK_NOT_DAMAGED',
        'WRONG INDEX (repair a healthy chunk) rejected 409 CHUNK_NOT_DAMAGED',
        { status: rejC.status, code: rejC.json?.error?.code });
      check((crc32(fs.readFileSync(blobFile(BAD_ID, 1))) >>> 0) === blobCrcBefore,
        'blob unchanged after wrong-index attempt C');

      // Diagnosis is still precise after all rejected attempts.
      const diag2 = await httpRequest(p2, 'GET', chunksPath(BAD_ID, 1));
      check(diag2.json?.diagnosis?.badIndexes?.length === 1 && diag2.json.diagnosis.badIndexes[0] === k,
        'bad arm still reports exactly chunk #7 after rejected repairs');
      const v2b = await getJson(p2, `/api/v1/archives/${BAD_ID}/versions/2`);
      check(v2b?.version?.status === 'blocked', 'bad-arm descendant remains blocked after rejected repairs');
    });

    // ---- Phase 5: GOOD arm — metered query -> correct single-chunk repair ---
    let uplinkSocketBytes = 0;
    let repairBodyBytes = 0;
    await phase('GOOD arm: metered diagnosis + correct chunk #7 repair and subtree recovery', async () => {
      // Metered window opens at the maintenance query for the bad chunk.
      const q = await countedRequest(p2, 'GET', chunksPath(GOOD_ID, 1));
      check(q.status === 200 && q.json?.diagnosis?.badIndexes?.[0] === k,
        'good-arm query identifies chunk #7 before repair', { bad: q.json?.diagnosis?.badIndexes });
      const queryUplink = q.socketBytes;

      const piece = plan.compressedChunks[k];
      const put = await countedRequest(p2, 'PUT', chunksPath(GOOD_ID, 1) + `/${k}`, piece);
      repairBodyBytes = put.bodyBytes;
      uplinkSocketBytes = queryUplink + put.socketBytes;

      check(put.status === 200 && put.json?.ok === true && put.json?.repairedChunk === k,
        'CORRECT chunk #7 repair accepted 200', { status: put.status, err: put.json?.error });
      check(put.json?.diagnosis?.ok === true && (put.json?.diagnosis?.badIndexes?.length ?? 1) === 0,
        'post-repair diagnosis: all 32 chunks healthy');
      check(put.json?.rebuilt?.matchesRecordPayload === true &&
        put.json.rebuilt.payloadCrc32 === (crc32(plan.container) >>> 0) &&
        put.json.rebuilt.payloadLength === plan.container.length,
        'rebuilt container is byte-identical to the original upload (exact right piece)',
        put.json?.rebuilt);
      check(put.json?.version?.status === 'readable' && put.json.version.chunkRepair?.chunkIndex === k,
        'root v1 republished readable with chunkRepair audit');

      const rev = new Map<number, any>((put.json?.revalidated ?? []).map((r: any) => [r.versionId, r]));
      check(rev.get(2)?.status === 'readable', 'descendant v2 recovered readable by its own checks', rev.get(2));
      check(rev.get(3)?.status === 'readable', 'descendant v3 recovered readable', rev.get(3));
      check(rev.get(4)?.status === 'readable', 'deep descendant v4 (v1->v2->v4) recovered readable', rev.get(4));
      check(rev.get(7)?.status === 'corrupt' && rev.get(7)?.reason === 'PAYLOAD_CRC_MISMATCH',
        'independently damaged descendant v7 reports its OWN corruption/PAYLOAD_CRC_MISMATCH', rev.get(7));

      // The maintenance uplink budget for the whole query->repair window.
      log(`uplink meter: query socket=${queryUplink} B, repair body=${repairBodyBytes} B, ` +
        `repair socket=${put.socketBytes} B, cumulative wire uplink=${uplinkSocketBytes} B ` +
        `(${(uplinkSocketBytes / MIB).toFixed(4)} MiB; limit 2 MiB)`);
      check(repairBodyBytes <= UPLINK_LIMIT_BYTES,
        `repair upload body ${repairBodyBytes} B <= 2 MiB (one 1 MiB plaintext chunk compressed)`, repairBodyBytes);
      check(uplinkSocketBytes <= UPLINK_LIMIT_BYTES,
        `cumulative maintenance uplink query->repair ${uplinkSocketBytes} B <= 2 MiB`, uplinkSocketBytes);

      // Persisted root detail + the self-corrupt descendant's own 409 class.
      const v1 = await getJson(p2, `/api/v1/archives/${GOOD_ID}/versions/1`);
      check(v1?.version?.status === 'readable', 'good-arm v1 meta readable after repair');
      const v7detail = await getJson(p2, `/api/v1/archives/${GOOD_ID}/versions/7`);
      check(v7detail?.version?.status === 'corrupt' && v7detail.version.reason === 'PAYLOAD_CRC_MISMATCH',
        'v7 detail persists own corrupt/PAYLOAD_CRC_MISMATCH');
      const v7content = await httpRequest(p2, 'GET', `/api/v1/archives/${GOOD_ID}/versions/7/content`);
      check(v7content.status === 409 && v7content.json?.error?.status === 'corrupt' &&
        v7content.json.error.reason === 'PAYLOAD_CRC_MISMATCH' && v7content.json.error.rootCause === null,
        'v7 content refused 409 with its own corruption reason (not the chunk root cause)', v7content.json?.error);
    });

    // ---- Phase 6: immediate readback on service #2 --------------------------
    await phase('verify recovered ranges/CRCs and untouched branch on running service', async () => {
      const v1Path = `/api/v1/archives/${GOOD_ID}/versions/1/content`;
      const dl1 = await downloadCrc(p2, v1Path);
      const v1Crc = plan.expectations[0].contentCrc! >>> 0;
      check(dl1.status === 200 && dl1.length === plan.rootPlain.length && dl1.crc === v1Crc,
        'repaired v1 full 32 MiB restore CRC matches oracle', { got: dl1.crc.toString(16), want: v1Crc.toString(16) });

      await assertRangeOracle(p2, GOOD_ID, 1, plan.contentByVersion.get(1)!, [
        [0, 4095],
        [kStart + 100, kStart + 4095],          // inside the repaired chunk #7
        [kStart - 256, kStart + 255],            // crosses chunk 7/8 boundary
        [kStart + plan.chunkPlainSize - 256, kStart + plan.chunkPlainSize + 255], // crosses 7/8 via end
        [plan.rootPlain.length - 4096, plan.rootPlain.length - 1],
      ], 'repaired-root');

      for (const vid of [2, 3, 4]) {
        const exp = plan.expectations.find((e) => e.versionId === vid)!;
        const dl = await downloadCrc(p2, `/api/v1/archives/${GOOD_ID}/versions/${vid}/content`);
        check(dl.status === 200 && dl.crc === (exp.contentCrc! >>> 0) && dl.length === exp.restoredSize,
          `recovered descendant v${vid} full restore CRC matches oracle`, { status: dl.status, got: dl.crc?.toString(16) });
        const oracle = plan.contentByVersion.get(vid)!;
        await assertRangeOracle(p2, GOOD_ID, vid, oracle, [
          [0, Math.min(8191, oracle.size - 1)],
          [Math.floor(oracle.size / 2), Math.min(oracle.size - 1, Math.floor(oracle.size / 2) + 4095)],
        ], 'recovered-descendant');
      }

      // Independent branch never blocked and still exact.
      const dl5 = await downloadCrc(p2, `/api/v1/archives/${GOOD_ID}/versions/5/content`);
      check(dl5.status === 200 && dl5.crc === plan.expectations.find((e) => e.versionId === 5)!.contentCrc! >>> 0,
        'independent root v5 full CRC unaffected');
      await assertRangeOracle(p2, GOOD_ID, 6, plan.contentByVersion.get(6)!, [
        [0, 4095], [4096, 4351], [120 * 1024, 120 * 1024 + 255],
      ], 'other-branch');

      const st = await getJson(p2, `/api/v1/archives/${GOOD_ID}/storage`);
      const rootBlob = st?.files?.find((f: any) => f.path === 'blobs/1.bin');
      check(!!rootBlob && rootBlob.size === plan.container.length,
        `storage: repaired blobs/1.bin back to canonical ${plan.container.length} B`, rootBlob);
      check(st?.logicalBytes > 32 * MIB,
        `repair-good retains ~32 MiB chunked blob + small deltas (logical=${st?.logicalBytes})`);
    });

    // ---- Phase 7: restart again and verify from disk ------------------------
    await phase('restart service and re-verify repaired state + control arm from disk', async () => {
      await stopServer(s2);
      s2 = null;
      s3 = await startServer(DATA_DIR);
      const p3 = s3.port;
      log(`service #3 started on port ${p3} (final persistence check)`);
      check((await getJson(p3, '/health'))?.status === 'ok', 'service #3 healthy after second restart');

      const gv1 = await getJson(p3, `/api/v1/archives/${GOOD_ID}/versions/1`);
      check(gv1?.version?.status === 'readable' && gv1.version.chunkRepair?.chunkIndex === k,
        'good arm v1 stays readable with repair audit after restart');
      const gd = await httpRequest(p3, 'GET', chunksPath(GOOD_ID, 1));
      check(gd.json?.diagnosis?.ok === true && gd.json.diagnosis.badIndexes.length === 0,
        'good arm chunk diagnosis all-healthy after restart');
      const dl1 = await downloadCrc(p3, `/api/v1/archives/${GOOD_ID}/versions/1/content`);
      check(dl1.status === 200 && dl1.crc === (plan.expectations[0].contentCrc! >>> 0),
        'repaired v1 full CRC after restart matches oracle');
      const rr = await rangeGet(p3, `/api/v1/archives/${GOOD_ID}/versions/1/content`, kStart + 100, kStart + 4095);
      check(rr.status === 206 && rr.body.equals(plan.rootPlain.slice(kStart + 100, kStart + 4096)),
        'repaired chunk #7 interior range exact after restart');

      for (const vid of [2, 3, 4]) {
        const v = await getJson(p3, `/api/v1/archives/${GOOD_ID}/versions/${vid}`);
        check(v?.version?.status === 'readable', `good descendant v${vid} remains readable after restart`);
      }
      const v4range = await rangeGet(p3, `/api/v1/archives/${GOOD_ID}/versions/4/content`, 0, 4095);
      check(v4range.status === 206 && v4range.body.equals(plan.contentByVersion.get(4)!.slice(0, 4096)),
        'deep descendant v4 head range exact after restart');

      const v7 = await httpRequest(p3, 'GET', `/api/v1/archives/${GOOD_ID}/versions/7/content`);
      check(v7.status === 409 && v7.json?.error?.status === 'corrupt' && v7.json.error.reason === 'PAYLOAD_CRC_MISMATCH',
        'self-corrupt v7 still reports its own corruption after restart');
      const v6 = await rangeGet(p3, `/api/v1/archives/${GOOD_ID}/versions/6/content`, 4096, 4351);
      check(v6.status === 206 && v6.body.equals(plan.contentByVersion.get(6)!.slice(4096, 4352)),
        'independent branch v6 exact after restart');

      // Control (bad) arm remains damaged and classified after restart.
      const bd = await httpRequest(p3, 'GET', chunksPath(BAD_ID, 1));
      check(bd.json?.diagnosis?.badIndexes?.length === 1 && bd.json.diagnosis.badIndexes[0] === k,
        'bad arm still names chunk #7 after restart (no repair ever accepted)');
      const bv2 = await getJson(p3, `/api/v1/archives/${BAD_ID}/versions/2`);
      check(bv2?.version?.status === 'blocked' && bv2?.rootCause?.versionId === 1 &&
        bv2.rootCause.reason === 'CHUNK_DEFLATE_TRUNCATED',
        'bad arm blocked/rootCause classification survives restart');
      check((crc32(fs.readFileSync(blobFile(BAD_ID, 1))) >>> 0) === damagedBlobCrc.get(BAD_ID),
        'bad arm blob still equals the injected truncated image after restart');
      const uc = await getJson(p3, `/api/v1/archives/${uploadCorrupt.archiveId}/versions/1`);
      check(uc?.version?.status === 'corrupt' && uc.version.reason === 'CHUNK_DEFLATE_TRUNCATED',
        'upload-corrupt chunked archive classification survives restart');

      const list = await getJson(p3, '/api/v1/archives');
      const ids = (list?.archives ?? []).map((a: any) => a.id);
      for (const id of [GOOD_ID, BAD_ID, uploadCorrupt.archiveId]) {
        check(ids.includes(id), `archive ${id} listed after restart`);
      }
    });
  } catch (err) {
    failures.push(`repair replay harness exception: ${(err as Error).stack ?? err}`);
    console.error('\nREPAIR REPLAY HARNESS ERROR:', err);
  } finally {
    await stopServer(s3);
    await stopServer(s2);
    await stopServer(s1);
  }

  const totalMs = elapsed();
  console.log(`\n------------------------------------------------------------`);
  console.log(`assertions passed: ${passCount}, failed: ${failures.length}`);
  console.log(`total repair-replay wall time: ${(totalMs / 1000).toFixed(2)}s (budget ${DEADLINE_MS / 1000}s)`);
  if (totalMs > BUDGET_FAIL_MS) {
    failures.push(`repair replay took ${totalMs}ms, exceeding the 80s budget`);
  }
  if (failures.length > 0) {
    console.log('\nREPAIR_REPLAY_FAILED');
    for (const f of failures) console.log(`  - ${f}`);
    return 1;
  }
  console.log('REPAIR_REPLAY_OK — chunk diagnosis, wrong-piece rejection, metered single-chunk repair,');
  console.log('subtree recovery/own-corruption isolation, branch isolation and restart persistence all verified');
  return 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error('FATAL', err);
  process.exit(2);
});
