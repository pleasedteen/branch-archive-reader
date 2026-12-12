/**
 * Service-side counterpart of the offline inspection:
 *   1. starts ONE server process (with the RSS preload hook) on a fresh data dir;
 *   2. streams the headline archive to it;
 *   3. asserts per-version verdicts equal both the sidecar expectations and the
 *      offline inspect result (readable / corrupt(reason) / blocked);
 *   4. range-reads every readable side branch and compares exact bytes;
 *   5. asserts corrupt/blocked content is refused with 409 and the right reason;
 *   6. SIGTERMs the server and reads its kernel peak RSS (VmHWM).
 */
const http = require('node:http');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');

const REPO = path.resolve(__dirname, '..');
const WORK = process.argv[2] || '/tmp/labarc-work';
const DATA = path.join(WORK, 'service-data');
const RSS = path.join(WORK, 'service-rss.json');
const ARCHIVE = path.join(WORK, 'headline.labarc');
const sidecar = JSON.parse(fs.readFileSync(path.join(WORK, 'headline.expectations.json'), 'utf8'));
const inspectResult = JSON.parse(fs.readFileSync(path.join(WORK, 'inspect-result.json'), 'utf8'));

const failures = [];
function check(cond, name, detail) {
  if (cond) console.log(`  ✓ ${name}`);
  else { failures.push(`${name}${detail ? ' :: ' + JSON.stringify(detail) : ''}`); console.log(`  ✗ ${name}`, detail ?? ''); }
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const p = srv.address().port;
      srv.close(() => resolve(p));
    });
    srv.on('error', reject);
  });
}

function request(port, method, urlPath, opts = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, method, path: urlPath, headers: opts.headers || {} }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
    });
    req.on('error', reject);
    if (opts.body) req.end(opts.body);
    else req.end();
  });
}

function uploadFile(port, archiveId, file) {
  const total = fs.statSync(file).size;
  return new Promise((resolve, reject) => {
    const req = http.request({
      host: '127.0.0.1', port, method: 'PUT',
      path: `/api/v1/archives/${archiveId}/archive`,
      headers: { 'Content-Type': 'application/octet-stream', 'Content-Length': String(total) },
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, report: JSON.parse(Buffer.concat(chunks).toString()) }));
    });
    req.on('error', reject);
    // Stream from disk in bounded chunks — the client never holds the archive.
    const rs = fs.createReadStream(file, { highWaterMark: 1024 * 1024 });
    rs.on('data', (c) => { if (!req.write(c)) rs.pause(); req.once('drain', () => rs.resume()); });
    rs.on('end', () => req.end());
    rs.on('error', reject);
  });
}

async function waitReady(port) {
  for (let i = 0; i < 100; i += 1) {
    try {
      const r = await request(port, 'GET', '/health');
      if (r.status === 200) return;
    } catch { /* not yet */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error('server never became ready');
}

async function main() {
  fs.rmSync(DATA, { recursive: true, force: true });
  fs.mkdirSync(DATA, { recursive: true });
  const port = await freePort();
  const child = spawn(process.execPath, ['--require', path.join(REPO, 'tests', 'rss-hook.js'), path.join(REPO, 'dist', 'server.js')], {
    cwd: REPO,
    env: { ...process.env, LAB_ARCHIVE_DATA_DIR: DATA, PORT: String(port), HOST: '127.0.0.1', LAB_RSS_REPORT: RSS },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let serverErr = '';
  child.stderr.on('data', (d) => { serverErr += d; });
  child.stdout.on('data', () => {});

  try {
    await waitReady(port);
    console.log(`server up on ${port}, data=${DATA}`);

    const up = await uploadFile(port, 'headline', ARCHIVE);
    check(up.status === 200, 'upload returns 200', up.status);
    console.log('  ingest summary:', JSON.stringify(up.report.summary));

    // Map inspect verdicts by version.
    const inspectById = new Map(inspectResult.versions.map((v) => [v.versionId, v]));

    for (const exp of sidecar.expectations) {
      const r = await request(port, 'GET', `/api/v1/archives/headline/versions/${exp.versionId}`);
      check(r.status === 200, `v${exp.versionId} detail present`, r.status);
      const v = JSON.parse(r.body.toString()).version;
      check(v.status === exp.status, `v${exp.versionId} service status=${exp.status}`, v.status);
      if (exp.reason) check(v.reason === exp.reason, `v${exp.versionId} reason=${exp.reason}`, v.reason);
      if (exp.blockedByVersion !== undefined) {
        check(v.blockedBy && v.blockedBy.versionId === exp.blockedByVersion,
          `v${exp.versionId} blockedBy v${exp.blockedByVersion}`, v.blockedBy);
      }
      // Cross-entry consistency: service verdict must equal offline inspect.
      const iv = inspectById.get(exp.versionId);
      check(!!iv && iv.status === v.status && (iv.reason ?? null) === (v.reason ?? null),
        `v${exp.versionId} inspect==service verdict`, { inspect: iv, service: { status: v.status, reason: v.reason } });
    }

    // Content refusals for every non-readable version.
    for (const exp of sidecar.expectations.filter((e) => e.status !== 'readable')) {
      const r = await request(port, 'GET', `/api/v1/archives/headline/versions/${exp.versionId}/content`);
      const e = JSON.parse(r.body.toString()).error || {};
      check(r.status === 409 && e.status === exp.status && e.reason === exp.reason,
        `v${exp.versionId} content refused 409 ${exp.status}/${exp.reason}`, { http: r.status, e });
    }

    // Exact range readback for readable versions (incl. the branch after damage).
    for (const [vidStr, probes] of Object.entries(sidecar.ranges)) {
      const vid = Number(vidStr);
      const detail = JSON.parse((await request(port, 'GET', `/api/v1/archives/headline/versions/${vid}`)).body.toString());
      const restoredSize = detail.version.restoredSize;
      for (const p of probes) {
        const r = await request(port, 'GET',
          `/api/v1/archives/headline/versions/${vid}/content?start=${p.start}&end=${p.end}`);
        const want = Buffer.from(p.base64, 'base64');
        check(r.status === 206 && r.body.equals(want) &&
          r.headers['content-range'] === `bytes ${p.start}-${p.end}/${restoredSize}`,
          `v${vid} range [${p.start},${p.end}] exact (${want.length} B, CR ${r.headers['content-range']})`, r.status);
      }
      // One header Range request too.
      const p0 = probes[0];
      const rr = await new Promise((resolve, reject) => {
        const req = http.request({ host: '127.0.0.1', port, method: 'GET',
          path: `/api/v1/archives/headline/versions/${vid}/content`, headers: { Range: `bytes=${p0.start}-${p0.end}` } },
          (res) => { const c = []; res.on('data', (d) => c.push(d)); res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(c), cr: res.headers['content-range'] })); });
        req.on('error', reject); req.end();
      });
      check(rr.status === 206 && rr.body.equals(Buffer.from(p0.base64, 'base64')),
        `v${vid} Range-header read exact`, rr.status);
    }
  } finally {
    // Shut down cleanly so the RSS hook writes VmHWM.
    await new Promise((resolve) => {
      child.on('exit', resolve);
      child.kill('SIGTERM');
      setTimeout(() => { child.kill('SIGKILL'); resolve(); }, 5000);
    });
    if (serverErr) console.log('server stderr:', serverErr);
  }

  if (fs.existsSync(RSS)) {
    const rss = JSON.parse(fs.readFileSync(RSS, 'utf8'));
    console.log('service peak RSS (VmHWM):', rss.vmHwmMiB, 'MiB');
    check(rss.vmHwmMiB !== null && rss.vmHwmMiB < 192, 'service peak RSS < 192 MiB', rss);
  } else {
    check(false, 'RSS report written');
  }

  console.log(`\nservice checks: ${failures.length ? 'FAILED' : 'OK'} (${failures.length} failure(s))`);
  for (const f of failures) console.log('  -', f);
  process.exit(failures.length ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(2); });
