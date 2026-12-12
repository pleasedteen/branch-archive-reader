#!/usr/bin/env node
/**
 * End-to-end gate for the cross-entry consistency and 192 MiB RSS requirements.
 *
 * It builds (or reuses) an archive containing one 256 MiB near-incompressible
 * FULL version, small deltas, a record whose DEFLATE stream never ends, a
 * blocked child, a good side branch descending from a readable ancestor after
 * the damage, and a record cut mid-frame. Then it:
 *
 *   1. runs the OFFLINE inspector and records its start-to-exit peak RSS;
 *   2. runs the single-process SERVICE through upload + range readback and
 *      records its start-to-exit peak RSS;
 *   3. asserts both entry points reach the identical per-version verdict
 *      (readable / corrupt(reason) / blocked) and that good side branches
 *      after a bad record read back by range exactly.
 *
 * Fails (non-zero exit) if either peak RSS reaches 192 MiB or any verdict or
 * byte comparison differs. All generated data lands in a directory passed as
 * the first argument (default /tmp/labarc-work), never inside the repo.
 */
const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

const REPO = path.resolve(__dirname, '..');
const WORK = process.argv[2] || '/tmp/labarc-work';
const LIMIT_MIB = 192;
fs.mkdirSync(WORK, { recursive: true });

function run(cmd, args, envAdd = {}) {
  const r = spawnSync(cmd, args, {
    cwd: REPO,
    env: { ...process.env, ...envAdd },
    encoding: 'utf8',
  });
  return r;
}

let failed = false;
function fail(msg) { console.error(`  ✗ ${msg}`); failed = true; }
function pass(msg) { console.log(`  ✓ ${msg}`); }

// 0. Build the archive + sidecar (rebuild each run so it is self-contained).
console.log('== building headline archive ==');
{
  const r = run(process.execPath, [path.join(REPO, 'tests', 'build-headline.js'), WORK]);
  if (r.status !== 0) { console.error(r.stdout, r.stderr); process.exit(2); }
  process.stdout.write(r.stdout);
}

// 1. Offline inspect (start-to-exit RSS).
console.log('\n== offline inspect (start-to-exit RSS) ==');
const inspectRssPath = path.join(WORK, 'inspect-rss.json');
const inspectOut = path.join(WORK, 'inspect-result.json');
{
  fs.rmSync(inspectRssPath, { force: true });
  const r = run(process.execPath,
    ['--require', path.join(REPO, 'tests', 'rss-hook.js'), path.join(REPO, 'dist', 'cli.js'),
      'inspect', '--json', path.join(WORK, 'headline.labarc')],
    { LAB_RSS_REPORT: inspectRssPath });
  if (r.stderr) process.stderr.write(r.stderr);
  if (r.status !== 0) { fail(`inspect exited ${r.status}`); }
  else { pass('inspect exited 0'); fs.writeFileSync(inspectOut, r.stdout); }
  if (fs.existsSync(inspectRssPath)) {
    const rss = JSON.parse(fs.readFileSync(inspectRssPath, 'utf8'));
    console.log(`  inspect peak RSS: ${rss.vmHwmMiB} MiB`);
    if (rss.vmHwmMiB < LIMIT_MIB) pass(`inspect peak RSS < ${LIMIT_MIB} MiB`);
    else fail(`inspect peak RSS ${rss.vmHwmMiB} >= ${LIMIT_MIB} MiB`);
  } else fail('inspect RSS report missing');
}

// 2. Single-process service through upload + range readback (start-to-exit RSS).
console.log('\n== single-process service: upload + range readback RSS ==');
{
  const r = run(process.execPath, [path.join(REPO, 'tests', 'service-check.js'), WORK]);
  process.stdout.write(r.stdout);
  if (r.stderr) process.stderr.write(r.stderr);
  if (r.status !== 0) fail('service-check reported failures');
  else pass('service consistency + range readback all matched');
  const rssPath = path.join(WORK, 'service-rss.json');
  if (fs.existsSync(rssPath)) {
    const rss = JSON.parse(fs.readFileSync(rssPath, 'utf8'));
    console.log(`  service peak RSS: ${rss.vmHwmMiB} MiB`);
    if (rss.vmHwmMiB < LIMIT_MIB) pass(`service peak RSS < ${LIMIT_MIB} MiB`);
    else fail(`service peak RSS ${rss.vmHwmMiB} >= ${LIMIT_MIB} MiB`);
  } else fail('service RSS report missing');
}

console.log(`\n${failed ? 'RSS/CONSISTENCY GATE FAILED' : 'RSS/CONSISTENCY GATE OK'} (limit ${LIMIT_MIB} MiB)`);
process.exit(failed ? 1 : 0);
