#!/usr/bin/env node
/**
 * labarc command-line reference tool.
 *
 *   node dist/cli.js create --profile good|corrupt|trunc --out <file.labarc>
 *   node dist/cli.js inspect <file.labarc>
 *
 * `create --profile good` produces the same 256 MiB + 24 derived storage-limit
 * archive used by the replay command, as a standalone file you can upload with
 * curl, e.g.:
 *   curl -X PUT --data-binary @good.labarc http://127.0.0.1:8787/api/v1/archives/demo/archive
 */
import fs from 'node:fs';
import path from 'node:path';
import { crc32 } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  FRAME_PREFIX_SIZE,
  RECORD_HEADER_SIZE,
  TRAILER_SIZE,
  parseArchiveHeaderFixed,
  parseRecordHeader,
} from './format';
import { buildCorruptArchive, buildGoodArchive, buildTruncatedTailArchive } from './builder';
import {
  buildSmallInstrumentPlan,
  buildBigInstrumentPlan,
  buildOffByOnePlan,
} from './instrument';

function usage(): void {
  console.log(`labarc — LABARC/1 archive tool

Usage:
  node dist/cli.js create --profile <good|corrupt|trunc|inst-small|inst-big|inst-bad> --out <file>
  node dist/cli.js inspect <file>

Profiles:
  good         256 MiB near-incompressible FULL + 24 derived versions (<=64 KiB new each)
  corrupt      corruption isolation matrix (truncated deflate / bad checksums / size mismatch)
  trunc        one good version plus a record cut mid-frame
  inst-small   1 MiB original + 24 edits; aggregate compressed deltas < 4 MiB
  inst-big     1 MiB original + one 192 MiB INSERT + six later edits into that segment
  inst-bad     inst-big topology with the last edit declaring restoredSize = actual + 1
`);
}

function parseFlags(args: string[]): { profile?: string; out?: string; positional: string[] } {
  const positional: string[] = [];
  let profile: string | undefined;
  let out: string | undefined;
  for (let i = 0; i < args.length; i += 1) {
    const a = args[i];
    if (a === '--profile') profile = args[++i];
    else if (a.startsWith('--profile=')) profile = a.slice('--profile='.length);
    else if (a === '--out') out = args[++i];
    else if (a.startsWith('--out=')) out = a.slice('--out='.length);
    else positional.push(a);
  }
  return { profile, out, positional };
}

async function cmdCreate(args: string[]): Promise<number> {
  const { profile = 'good', out } = parseFlags(args);
  if (!out) {
    console.error('error: --out <file> is required');
    usage();
    return 2;
  }
  const built = profile === 'good'
    ? buildGoodArchive()
    : profile === 'corrupt'
      ? buildCorruptArchive()
      : profile === 'trunc'
        ? buildTruncatedTailArchive()
        : profile === 'inst-small'
          ? buildSmallInstrumentPlan()
          : profile === 'inst-big'
            ? buildBigInstrumentPlan()
            : profile === 'inst-bad'
              ? buildOffByOnePlan()
              : null;
  if (!built) {
    console.error(`error: unknown profile '${profile}' (want good|corrupt|trunc|inst-small|inst-big|inst-bad)`);
    return 2;
  }
  const total = built.chunks.reduce((a, c) => a + c.length, 0);
  // Sequential streaming write avoids an extra full-archive concat buffer.
  const fh = await fs.promises.open(out, 'w');
  try {
    for (const chunk of built.chunks) {
      await fh.write(chunk, 0, chunk.length, null);
    }
  } finally {
    await fh.close();
  }
  console.log(`wrote ${profile} archive '${out}' (${total} bytes, ${built.expectations.length} versions)`);
  for (const e of built.expectations) {
    console.log(`  v${String(e.versionId).padStart(2)} ${e.recordType === 1 ? 'FULL ' : 'DELTA'} parent=${String(e.parentId).padStart(2)} ` +
      `size=${String(e.restoredSize).padStart(12)} expected=${e.status}${e.reason ? ` (${e.reason})` : ''}`);
  }
  console.log(`\nupload example:\n  curl -X PUT --data-binary @${path.basename(out)} http://127.0.0.1:8787/api/v1/archives/${built.archiveId}/archive`);
  return 0;
}

function cmdInspect(file: string): number {
  const buf = fs.readFileSync(file);
  if (buf.length < ARCHIVE_HEADER_FIXED_SIZE) {
    console.error('file too small to be a LABARC archive');
    return 1;
  }
  let header;
  try {
    header = parseArchiveHeaderFixed(buf.subarray(0, ARCHIVE_HEADER_FIXED_SIZE));
  } catch (err) {
    console.error('bad archive header:', (err as Error).message);
    return 1;
  }
  const label = buf.subarray(ARCHIVE_HEADER_FIXED_SIZE, header.totalLength).toString('utf8');
  console.log(`LABARC/1 archive: ${file}`);
  console.log(`  label: ${label}`);
  console.log(`  createdAt: ${new Date(header.createdAtMs).toISOString()}`);
  let pos = header.totalLength;
  let seq = 0;
  while (pos < buf.length) {
    if (buf.length - pos < FRAME_PREFIX_SIZE) {
      console.log(`  [seq ${seq}] TRUNCATED frame prefix (${buf.length - pos} bytes left)`);
      break;
    }
    const frameLength = buf.readUInt32LE(pos);
    pos += FRAME_PREFIX_SIZE;
    if (pos + frameLength > buf.length) {
      console.log(`  [seq ${seq}] frame declares ${frameLength} bytes but only ${buf.length - pos} remain -> RECORD_TRUNCATED`);
      break;
    }
    const body = buf.subarray(pos, pos + frameLength);
    pos += frameLength;
    try {
      const h = parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
      const expectedLen = RECORD_HEADER_SIZE + h.payloadLength + TRAILER_SIZE;
      const lengthOk = frameLength === expectedLen;
      const payload = body.subarray(RECORD_HEADER_SIZE, RECORD_HEADER_SIZE + h.payloadLength);
      const trailer = body.subarray(RECORD_HEADER_SIZE + h.payloadLength, expectedLen);
      const frameCrcOk = trailer.length === TRAILER_SIZE &&
        trailer.readUInt32LE(0) === (crc32(body.subarray(0, body.length - TRAILER_SIZE)) >>> 0);
      const payloadCrcOk = (crc32(payload) >>> 0) === (h.payloadCrc32 >>> 0);
      console.log(
        `  [seq ${seq}] v${h.versionId} ${h.recordType === 1 ? 'FULL ' : 'DELTA'} parent=${h.parentId} ` +
        `size=${h.restoredSize} codec=${h.codec} payload=${h.payloadLength} ` +
        `hdrCrc=${h.headerCrcValid ? 'ok' : 'BAD'} frameCrc=${frameCrcOk ? 'ok' : 'BAD'} ` +
        `payloadCrc=${payloadCrcOk ? 'ok' : 'BAD'} len=${lengthOk ? 'ok' : 'MISMATCH'}`,
      );
    } catch (err) {
      console.log(`  [seq ${seq}] unparsable record: ${(err as Error).message}`);
    }
    seq += 1;
  }
  console.log(`inspected ${seq} record frame(s), stream ends at ${pos}/${buf.length} bytes`);
  return 0;
}

async function main(): Promise<number> {
  const [cmd, ...rest] = process.argv.slice(2);
  if (cmd === 'create') return cmdCreate(rest);
  if (cmd === 'inspect') {
    const file = rest.find((a) => !a.startsWith('--'));
    if (!file) { usage(); return 2; }
    return cmdInspect(file);
  }
  usage();
  return cmd ? 2 : 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error(err);
  process.exit(1);
});
