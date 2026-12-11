/**
 * Required one-command comparison replay for the instrument archive task.
 *
 * The command (run via `./replay.sh` or `npm run replay`):
 *
 *   1. builds the two archive classes from a shared 1 MiB original:
 *        - inst-small  : 24 compressed incremental edits whose aggregate
 *                        compressed DELTA payload is < 4 MiB;
 *        - inst-big    : one DELTA carrying a single 192 MiB INSERT of
 *                        near-incompressible samples, followed by six edits
 *                        into that segment;
 *      plus `inst-offbyone`, the exact fault topology: the LAST edit declares
 *      restoredSize = actual + 1 (all checksums recomputed), its child is
 *      blocked, and a later side branch from the last intact ancestor reads
 *      correctly;
 *   2. starts a REAL single-process service (`node dist/server.js`) on a
 *      loopback port with a fresh data dir and uploads all three archives as
 *      streaming PUTs;
 *   3. independently verifies every readable version with a full-stream CRC
 *      against the in-process oracle and exact byte-range probes (including
 *      deep windows inside the 192 MiB segment and edit sites), and asserts
 *      the corrupt/blocked classification + 409 envelopes;
 *   4. measures the service process peak RSS (Linux VmHWM sampled every 25 ms
 *      plus the /health self-report) for EVERY process incarnation and asserts
 *      it stays at or below 160 MiB;
 *   5. kills the service and restarts it against the same data directory, then
 *      re-runs the status matrix, the off-by-one triad, full CRCs for the
 *      large roots/terminals and all range probes;
 *   6. prints REPLAY_OK with assertion counts and exits non-zero on any
 *      failure or on exceeding the 80 s budget.
 *
 * The legacy 256 MiB + corruption-matrix + abort/pause suite remains available
 * as `npm run replay:legacy` (dist/replay-legacy.js).
 */
import { spawn, type ChildProcess } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import type { AddressInfo } from 'node:net';
import { Crc32Hasher } from './crc';
import { readProcStatus } from './rss';
import {
  MIB,
  ORIGINAL_BYTES,
  BIG_INSERT_BYTES,
  SMALL_DELTA_COMPRESSED_LIMIT,
  SERVICE_RSS_LIMIT_BYTES,
  REPLAY_BUDGET_MS,
  SMALL_ARCHIVE_ID,
  BIG_ARCHIVE_ID,
  BAD_ARCHIVE_ID,
  buildAllInstrumentPlans,
  type InstrumentPlan,
} from './instrument';

const REPO_ROOT = path.resolve(__dirname, '..');
const DATA_DIR = process.env.LAB_REPLAY_DATA_DIR
  ? path.resolve(process.env.LAB_REPLAY_DATA_DIR)
  : path.join(REPO_ROOT, '.instrument-data');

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
              const onDrain = (): void => {
                req.removeListener('error', onError);
                resolveDrain();
              };
              const onError = (err: Error): void => {
                req.removeListener('drain', onDrain);
                rejectDrain(err);
              };
              req.once('drain', onDrain);
              req.once('error', onError);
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
  return { status: r.status, body: r.body, contentRange: r.headers['content-range'] };
}

// ---------------------------------------------------------------------------
// Service lifecycle + per-incarnation RSS measurement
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

interface ServiceHandle {
  child: ChildProcess;
  port: number;
  /** Peak VmHWM observed by the sampler, bytes. */
  peakHwm: number;
  stop: () => Promise<void>;
}

function startService(dataDir: string, incarnation: string): Promise<ServiceHandle> {
  return freePort().then((port) => new Promise<ServiceHandle>((resolve, reject) => {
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
    let rejected = false;
    let peakHwm = 0;
    const sampler = setInterval(() => {
      if (child.pid === undefined) return;
      const snap = readProcStatus(child.pid);
      if (snap.hwmBytes) peakHwm = Math.max(peakHwm, snap.hwmBytes);
    }, 25);
    sampler.unref?.();

    const readyTimer = setTimeout(() => {
      if (!ready && !rejected) {
        rejected = true;
        clearInterval(sampler);
        reject(new Error(`[${incarnation}] service did not become ready within 20s`));
      }
    }, 20_000);

    child.stdout?.on('data', (d: Buffer) => {
      const text = d.toString();
      if (text.includes('LAB_ARCHIVE_READY') && !ready) {
        ready = true;
        clearTimeout(readyTimer);
        log(`[${incarnation}] service ready pid=${child.pid} port=${port}`);
        resolve(handle);
      }
      if (process.env.REPLAY_VERBOSE) process.stdout.write(`[${incarnation}-out] ${text}`);
    });
    child.stderr?.on('data', (d: Buffer) => {
      if (process.env.REPLAY_VERBOSE) process.stderr.write(`[${incarnation}-err] ${d.toString()}`);
    });
    child.on('exit', (code, signal) => {
      if (!ready && !rejected) {
        rejected = true;
        clearTimeout(readyTimer);
        clearInterval(sampler);
        reject(new Error(`[${incarnation}] service exited early code=${code} signal=${signal}`));
      }
    });

    let stopped = false;
    const handle: ServiceHandle = {
      child,
      port,
      get peakHwm(): number {
        return peakHwm;
      },
      async stop(): Promise<void> {
        if (stopped) return;
        stopped = true;
        await new Promise<void>((resolveExit) => {
          const force = setTimeout(() => {
            try { child.kill('SIGKILL'); } catch { /* noop */ }
          }, 6000);
          child.once('exit', () => {
            clearTimeout(force);
            resolveExit();
          });
          try { child.kill('SIGTERM'); } catch { resolveExit(); }
        });
        clearInterval(sampler);
        // One last HWM read best-effort (the /proc entry may be gone after reap).
        if (child.pid !== undefined) {
          const snap = readProcStatus(child.pid);
          if (snap.hwmBytes) peakHwm = Math.max(peakHwm, snap.hwmBytes);
        }
      },
    };
  }));
}

function assertRssLimit(handle: ServiceHandle, incarnation: string): void {
  const limit = SERVICE_RSS_LIMIT_BYTES;
  check(handle.peakHwm > 0, `[${incarnation}] RSS peak measurable via /proc VmHWM`, handle.peakHwm);
  const mib = handle.peakHwm / MIB;
  log(`[${incarnation}] service peak RSS (VmHWM) = ${mib.toFixed(2)} MiB; limit = 160 MiB`);
  check(
    handle.peakHwm <= limit,
    `[${incarnation}] single-process service peak RSS ${mib.toFixed(1)} MiB <= 160 MiB`,
    { peakBytes: handle.peakHwm, limitBytes: limit },
  );
}

// ---------------------------------------------------------------------------
// Plan verification against the live service
// ---------------------------------------------------------------------------

interface VerifyOptions {
  /** When set, full-stream CRC is only run for these version ids (restart pass). */
  fullCrcOnly?: Set<number>;
}

async function verifyPlan(port: number, plan: InstrumentPlan, tag: string, opts: VerifyOptions = {}): Promise<void> {
  const detail = await getJson(port, `/api/v1/archives/${plan.archiveId}`);
  check(!!detail && Array.isArray(detail.versions) && detail.versions.length === plan.expectations.length,
    `[${tag}] ${plan.archiveId} detail lists ${plan.expectations.length} versions`, detail?.versions?.length);
  const byId = new Map<number, any>((detail?.versions ?? []).map((v: any) => [v.versionId, v]));

  for (const exp of plan.expectations) {
    const v = byId.get(exp.versionId);
    check(!!v && v.status === exp.status,
      `[${tag}] ${plan.archiveId} v${exp.versionId} status=${exp.status}`, v?.status);
    if (exp.reason) {
      check(v?.reason === exp.reason,
        `[${tag}] v${exp.versionId} reason=${exp.reason} (got ${v?.reason})`, v?.reason);
    }
    if (exp.blockedByVersion !== undefined) {
      check(v?.blockedBy?.versionId === exp.blockedByVersion && v?.blockedBy?.reason === exp.blockedByReason,
        `[${tag}] v${exp.versionId} blockedBy v${exp.blockedByVersion}/${exp.blockedByReason}`, v?.blockedBy);
      const one = await getJson(port, `/api/v1/archives/${plan.archiveId}/versions/${exp.versionId}`);
      check(one?.rootCause?.versionId === exp.blockedByVersion && one?.rootCause?.reason === exp.blockedByReason,
        `[${tag}] v${exp.versionId} rootCause resolves to v${exp.blockedByVersion}/${exp.blockedByReason}`, one?.rootCause);
    }

    const contentPath = `/api/v1/archives/${plan.archiveId}/versions/${exp.versionId}/content`;
    if (exp.status === 'readable') {
      const runFull = !opts.fullCrcOnly || opts.fullCrcOnly.has(exp.versionId);
      if (runFull) {
        const dl = await downloadCrc(port, contentPath);
        check(
          dl.status === 200 && dl.length === exp.restoredSize && dl.crc === (exp.contentCrc! >>> 0),
          `[${tag}] v${exp.versionId} full restore CRC matches oracle (${exp.restoredSize} bytes)`,
          { status: dl.status, len: dl.length, gotCrc: dl.crc.toString(16), wantCrc: (exp.contentCrc! >>> 0).toString(16) },
        );
      }
      const probes = plan.probes.get(exp.versionId) ?? [];
      for (const p of probes) {
        const rr = await rangeGet(port, contentPath, p.start, p.end);
        const expected = plan.oracle.get(exp.versionId)!.slice(p.start, p.end + 1);
        const contentRange = `bytes ${p.start}-${p.end}/${exp.restoredSize}`;
        check(
          rr.status === 206 && rr.body.equals(expected) && rr.contentRange === contentRange,
          `[${tag}] v${exp.versionId} range ${p.label} [${p.start},${p.end}] exact (${p.end - p.start + 1} B, 206)`,
          { status: rr.status, contentRange: rr.contentRange },
        );
      }
    } else {
      const r = await httpRequest(port, 'GET', contentPath);
      let body: any = {};
      try { body = JSON.parse(r.body.toString('utf8')); } catch { /* non-json */ }
      const e = body.error ?? {};
      const reasonOk = !exp.reason || e.reason === exp.reason;
      check(
        r.status === 409 && e.code === 'VERSION_NOT_READABLE' && e.status === exp.status && reasonOk,
        `[${tag}] v${exp.versionId} content refused 409 as ${exp.status}/${exp.reason ?? '-'}`,
        { http: r.status, error: e },
      );
    }
  }
}

async function assertOffByOne(port: number, plan: InstrumentPlan, tag: string): Promise<void> {
  const t = plan.tamper;
  if (!t) throw new Error('off-by-one plan missing tamper info');
  const base = `/api/v1/archives/${plan.archiveId}`;

  const d5 = await getJson(port, `${base}/versions/${t.versionId}`);
  const v5 = d5?.version;
  check(v5?.status === 'corrupt' && v5?.reason === 'RESTORED_SIZE_MISMATCH',
    `[${tag}] faulty last edit v${t.versionId} reported version-self corrupt/RESTORED_SIZE_MISMATCH`, v5 ? { status: v5.status, reason: v5.reason } : null);
  check(t.declaredSize === t.trueSize + 1, 'tamper fixture itself is exactly +1', { trueSize: t.trueSize, declaredSize: t.declaredSize });
  check(v5?.restoredSize === t.declaredSize,
    `[${tag}] v${t.versionId} persisted declared size ${t.declaredSize} (actual ${t.trueSize})`, v5?.restoredSize);
  check(typeof v5?.message === 'string'
    && v5.message.includes(`restores to ${t.trueSize}`)
    && v5.message.includes(`declares ${t.declaredSize}`),
    `[${tag}] v${t.versionId} message pins actual ${t.trueSize} vs declared ${t.declaredSize} (one more)`, v5?.message);

  const c5 = await httpRequest(port, 'GET', `${base}/versions/${t.versionId}/content`);
  const e5 = JSON.parse(c5.body.toString('utf8')).error ?? {};
  check(c5.status === 409 && e5.status === 'corrupt' && e5.reason === 'RESTORED_SIZE_MISMATCH',
    `[${tag}] corrupt v${t.versionId} content endpoint returns 409 corrupt/RESTORED_SIZE_MISMATCH`, { http: c5.status, error: e5 });

  const childId = plan.childVersionId!;
  const d6 = await getJson(port, `${base}/versions/${childId}`);
  const v6 = d6?.version;
  check(v6?.status === 'blocked' && v6?.reason === 'PARENT_UNREADABLE'
    && v6?.blockedBy?.versionId === t.versionId && v6?.blockedBy?.reason === 'RESTORED_SIZE_MISMATCH',
    `[${tag}] child v${childId} blocked by corrupt v${t.versionId}`, v6 ? { status: v6.status, reason: v6.reason, blockedBy: v6.blockedBy } : null);
  check(d6?.rootCause?.versionId === t.versionId && d6?.rootCause?.reason === 'RESTORED_SIZE_MISMATCH',
    `[${tag}] child v${childId} rootCause is the faulty v${t.versionId}`, d6?.rootCause);
  const c6 = await httpRequest(port, 'GET', `${base}/versions/${childId}/content`);
  const e6 = JSON.parse(c6.body.toString('utf8')).error ?? {};
  check(c6.status === 409 && e6.status === 'blocked' && e6.rootCause?.versionId === t.versionId,
    `[${tag}] blocked child v${childId} content 409 with rootCause v${t.versionId}`, { http: c6.status, error: e6 });

  for (const vid of plan.sideVersionIds) {
    const d = await getJson(port, `${base}/versions/${vid}`);
    check(d?.version?.status === 'readable', `[${tag}] intact side-branch v${vid} readable after the fault`, d?.version?.status);
  }
  const v7probe = plan.probes.get(plan.sideRootVersionId!) ?? [];
  const deep = v7probe.find((p) => p.label.startsWith('side-deep')) ?? v7probe[0];
  if (deep) {
    const rr = await rangeGet(port, `${base}/versions/${plan.sideRootVersionId}/content`, deep.start, deep.end);
    const expected = plan.oracle.get(plan.sideRootVersionId!)!.slice(deep.start, deep.end + 1);
    check(rr.status === 206 && rr.body.equals(expected),
      `[${tag}] side branch root v${plan.sideRootVersionId} deep range ${deep.label} still exact (192MiB heritage)`,
      { status: rr.status });
  }
}

async function checkStorageAndSpools(port: number, plans: { small: InstrumentPlan; big: InstrumentPlan; bad: InstrumentPlan }): Promise<void> {
  // Class-1 budget: retained top-level blobs = 1 MiB original + compressed deltas.
  const stSmall = await getJson(port, `/api/v1/archives/${SMALL_ARCHIVE_ID}/storage`);
  check(!!stSmall, 'inst-small /storage responds');
  const topBlobs = (stSmall.files ?? []).filter((f: any) => f.path.startsWith('blobs/') && !f.path.startsWith('blobs/spool/'));
  const topBlobBytes = topBlobs.reduce((a: number, f: any) => a + f.size, 0);
  const expectedSmallBytes = ORIGINAL_BYTES + plans.small.compressedDeltaBytes;
  log(`inst-small compressed delta sum = ${(plans.small.compressedDeltaBytes / MIB).toFixed(3)} MiB (limit 4 MiB); top-level blob bytes=${topBlobBytes}`);
  check(plans.small.compressedDeltaBytes < SMALL_DELTA_COMPRESSED_LIMIT,
    `class-1 incremental compression ${(plans.small.compressedDeltaBytes / MIB).toFixed(3)} MiB < 4 MiB`,
    plans.small.compressedDeltaBytes);
  check(topBlobBytes === expectedSmallBytes,
    'inst-small retained blobs equal 1 MiB original + the measured compressed delta payloads',
    { topBlobBytes, expectedSmallBytes });

  for (const plan of [plans.big, plans.bad]) {
    const st = await getJson(port, `/api/v1/archives/${plan.archiveId}/storage`);
    const spool = (st.files ?? []).find((f: any) => f.path === 'blobs/spool/2.op0.bin');
    check(!!spool && spool.size === BIG_INSERT_BYTES,
      `${plan.archiveId}: the 192 MiB INSERT is spooled raw (blobs/spool/2.op0.bin = 192 MiB, no full materialization)`,
      spool ? spool.size : null);
    const payloadBlob = (st.files ?? []).find((f: any) => f.path === 'blobs/2.bin');
    check(!!payloadBlob && payloadBlob.size > 128 * MIB,
      `${plan.archiveId}: compressed v2 payload blob retained (~192 MiB wire)`, payloadBlob?.size);
    log(`${plan.archiveId} storage logicalBytes=${(st.logicalBytes / MIB).toFixed(1)} MiB files=${st.fileCount}`);
  }
}

function countStatuses(plan: InstrumentPlan): { readable: number; corrupt: number; blocked: number } {
  return plan.expectations.reduce((acc, e) => {
    acc[e.status] += 1;
    return acc;
  }, { readable: 0, corrupt: 0, blocked: 0 });
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main(): Promise<number> {
  console.log('LAB INSTRUMENT ARCHIVE — two-class comparison + off-by-one isolation + RSS gate');
  console.log(`repo=${REPO_ROOT}`);
  console.log(`data=${DATA_DIR}`);
  console.log(`budget=${REPLAY_BUDGET_MS / 1000}s, RSS limit=${SERVICE_RSS_LIMIT_BYTES / MIB} MiB per service incarnation`);

  fs.rmSync(DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(DATA_DIR, { recursive: true });

  const buildT = Date.now();
  const plans = buildAllInstrumentPlans();
  log(`plans built in ${Date.now() - buildT}ms: small=${plans.small.expectations.length} versions (compressed deltas ${(plans.small.compressedDeltaBytes / MIB).toFixed(3)} MiB), big=${plans.big.expectations.length}, bad=${plans.bad.expectations.length}`);

  const handles: ServiceHandle[] = [];

  try {
    // ---- Incarnation #1: upload + full comparison -------------------------
    const svc1 = await startService(DATA_DIR, 'run-1');
    handles.push(svc1);
    const port1 = svc1.port;

    const health1 = await getJson(port1, '/health');
    check(health1?.status === 'ok', 'run-1 /health ok', health1);
    check(typeof health1?.peakRssBytes === 'number' && health1.peakRssBytes > 0, 'run-1 /health reports VmHWM peak RSS', health1?.peakRssBytes);

    await phase('upload class-1 archive (1 MiB original + <4 MiB compressed deltas)', async () => {
      const up = await uploadChunks(port1, SMALL_ARCHIVE_ID, plans.small.chunks);
      check(up.status === 200, 'inst-small upload HTTP 200', up.status);
      const want = countStatuses(plans.small);
      const s = up.report?.summary;
      check(s?.recordCount === plans.small.expectations.length, `inst-small recordCount=${plans.small.expectations.length}`, s);
      check(s?.readable === want.readable && s?.corrupt === 0 && s?.blocked === 0,
        `inst-small all ${want.readable} versions readable`, s);
    });

    await phase('upload class-2 archive (1 MiB original + single 192 MiB insert + edits)', async () => {
      const up = await uploadChunks(port1, BIG_ARCHIVE_ID, plans.big.chunks);
      check(up.status === 200, 'inst-big upload HTTP 200 (192 MiB streaming frame)', up.status);
      const want = countStatuses(plans.big);
      const s = up.report?.summary;
      check(s?.recordCount === plans.big.expectations.length && s?.readable === want.readable,
        `inst-big all ${want.readable} versions verified readable under RSS gate`, s);
    });

    await phase('upload off-by-one corruption topology', async () => {
      const up = await uploadChunks(port1, BAD_ARCHIVE_ID, plans.bad.chunks);
      check(up.status === 200, 'inst-offbyone upload HTTP 200 (per-version faults reported)', up.status);
      const want = countStatuses(plans.bad);
      const s = up.report?.summary;
      check(s?.recordCount === plans.bad.expectations.length, `bad archive recordCount=${plans.bad.expectations.length}`, s);
      check(s?.readable === want.readable && s?.corrupt === want.corrupt && s?.blocked === want.blocked,
        `bad archive counts readable=${want.readable} corrupt=${want.corrupt} blocked=${want.blocked} (got ${JSON.stringify({ r: s?.readable, c: s?.corrupt, b: s?.blocked })})`, s);
      const v5rec = up.report?.records?.find((r: any) => r.versionId === 5);
      check(v5rec?.status === 'corrupt' && v5rec?.reason === 'RESTORED_SIZE_MISMATCH',
        'upload report flags v5 (the +1 last edit) corrupt/RESTORED_SIZE_MISMATCH', v5rec);
      const v6rec = up.report?.records?.find((r: any) => r.versionId === 6);
      check(v6rec?.status === 'blocked' && v6rec?.blockedBy?.versionId === 5,
        'upload report flags v6 child blockedBy v5', v6rec);
    });

    await phase('full CRC + range comparison for all versions (run-1)', async () => {
      await verifyPlan(port1, plans.small, 'run1-small');
      await verifyPlan(port1, plans.big, 'run1-big');
      await verifyPlan(port1, plans.bad, 'run1-bad');
      await assertOffByOne(port1, plans.bad, 'run1');
    });

    await phase('storage budget + spool artifacts', async () => {
      await checkStorageAndSpools(port1, plans);
    });

    const health1b = await getJson(port1, '/health');
    check((health1b?.peakRssBytes ?? 0) <= SERVICE_RSS_LIMIT_BYTES,
      `run-1 health self-reported peak ${((health1b?.peakRssBytes ?? 0) / MIB).toFixed(1)} MiB <= 160 MiB`,
      health1b?.peakRssBytes);
    assertRssLimit(svc1, 'run-1');

    // ---- Restart with the same data directory ----------------------------
    await phase('restart service process and re-verify consistency', async () => {
      await svc1.stop();
      const svc2 = await startService(DATA_DIR, 'run-2');
      handles.push(svc2);
      const port2 = svc2.port;

      const health2 = await getJson(port2, '/health');
      check(health2?.status === 'ok', 'run-2 (restarted) /health ok');

      const list = await getJson(port2, '/api/v1/archives');
      const ids: string[] = (list?.archives ?? []).map((a: any) => a.id);
      for (const id of [SMALL_ARCHIVE_ID, BIG_ARCHIVE_ID, BAD_ARCHIVE_ID]) {
        check(ids.includes(id), `archive ${id} still listed after restart (original archives not retained)`, ids);
      }

      // Matrix + all range probes again; full CRC for the cheap class-1 set
      // and the large insert/terminal versions of the two big archives.
      await verifyPlan(port2, plans.small, 'run2-small');
      await verifyPlan(port2, plans.big, 'run2-big', { fullCrcOnly: new Set([2, 8]) });
      await verifyPlan(port2, plans.bad, 'run2-bad', { fullCrcOnly: new Set([2, 9]) });
      await assertOffByOne(port2, plans.bad, 'run2');

      // Explicit restart consistency spot checks on the deepest bytes.
      const deepBig = await rangeGet(port2, `/api/v1/archives/${BIG_ARCHIVE_ID}/versions/8/content`,
        ORIGINAL_BYTES + 128 * MIB, ORIGINAL_BYTES + 128 * MIB + 4095);
      check(deepBig.status === 206
        && deepBig.body.equals(plans.big.oracle.get(8)!.slice(ORIGINAL_BYTES + 128 * MIB, ORIGINAL_BYTES + 128 * MIB + 4096)),
        'after restart: inst-big v8 deep 128 MiB window exact');
      const deepSide = await rangeGet(port2, `/api/v1/archives/${BAD_ARCHIVE_ID}/versions/9/content`,
        ORIGINAL_BYTES + 150 * MIB, ORIGINAL_BYTES + 150 * MIB + 4095);
      check(deepSide.status === 206
        && deepSide.body.equals(plans.bad.oracle.get(9)!.slice(ORIGINAL_BYTES + 150 * MIB, ORIGINAL_BYTES + 150 * MIB + 4096)),
        'after restart: intact side branch v9 deep window exact');

      const health2b = await getJson(port2, '/health');
      check((health2b?.peakRssBytes ?? 0) <= SERVICE_RSS_LIMIT_BYTES,
        `run-2 health self-reported peak ${((health2b?.peakRssBytes ?? 0) / MIB).toFixed(1)} MiB <= 160 MiB`,
        health2b?.peakRssBytes);
      assertRssLimit(svc2, 'run-2');
    });
  } catch (err) {
    failures.push(`replay harness exception: ${(err as Error).stack ?? err}`);
    console.error('\nREPLAY HARNESS ERROR:', err);
  } finally {
    for (const h of [...handles].reverse()) {
      await h.stop().catch(() => undefined);
    }
  }

  const totalMs = elapsed();
  console.log(`\n------------------------------------------------------------`);
  console.log(`assertions passed: ${passCount}, failed: ${failures.length}`);
  console.log(`replay wall time: ${(totalMs / 1000).toFixed(2)}s (budget ${REPLAY_BUDGET_MS / 1000}s)`);
  if (totalMs > REPLAY_BUDGET_MS) {
    failures.push(`replay took ${totalMs}ms, exceeding the ${REPLAY_BUDGET_MS}ms budget`);
  }
  if (failures.length > 0) {
    console.log('\nREPLAY_FAILED');
    for (const f of failures) console.log(`  - ${f}`);
    return 1;
  }
  console.log('REPLAY_OK — two instrument archive classes verified ( <4MiB compressed deltas; 192MiB single insert + later edits),');
  console.log('           off-by-one v5 corrupt / v6 blocked / v7-v9 side branch readable, restart consistent,');
  console.log('           both service incarnations peak RSS <= 160 MiB and the run stayed within 80s.');
  return 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error('FATAL', err);
  process.exit(2);
});
