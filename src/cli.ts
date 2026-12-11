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
  CODEC_CHUNKED_DEFLATE,
  parseArchiveHeaderFixed,
  parseRecordHeader,
} from './format';
import {
  buildCorruptArchive,
  buildGoodArchive,
  buildTruncatedTailArchive,
  buildChunkedRepairPlan,
  buildChunkedUploadCorruptArchive,
} from './builder';
import { diagnoseChunkedContainer } from './chunked';

function usage(): void {
  console.log(`labarc — LABARC/1 + LABARC/2 archive tool

Usage:
  node dist/cli.js create --profile <good|corrupt|trunc|chunked|chunked-corrupt> --out <file>
  node dist/cli.js inspect <file>

Profiles:
  good              256 MiB near-incompressible FULL + 24 derived versions (<=64 KiB new each) [LABARC/1]
  corrupt           corruption isolation matrix (truncated deflate / bad checksums / size mismatch) [LABARC/1]
  trunc             one good version plus a record cut mid-frame [LABARC/1]
  chunked           32 MiB near-incompressible LABARC/2 FULL in 32 x 1 MiB LCK1 chunks + 6 branches
  chunked-corrupt   4 MiB LABARC/2 chunked FULL with chunk #2 truncated (ingest classification demo)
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
        : profile === 'chunked'
          ? buildChunkedRepairPlan('cli-chunked')
          : profile === 'chunked-corrupt'
            ? buildChunkedUploadCorruptArchive('cli-chunked-corrupt')
            : null;
  if (!built) {
    console.error(`error: unknown profile '${profile}' (want good|corrupt|trunc|chunked|chunked-corrupt)`);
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
  console.log(`LABARC/${header.formatMajor} archive: ${file}`);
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
        `size=${h.restoredSize} codec=${h.codec}${h.codec === CODEC_CHUNKED_DEFLATE ? '(CHUNKED-LCK1)' : ''} payload=${h.payloadLength} ` +
        `hdrCrc=${h.headerCrcValid ? 'ok' : 'BAD'} frameCrc=${frameCrcOk ? 'ok' : 'BAD'} ` +
        `payloadCrc=${payloadCrcOk ? 'ok' : 'BAD'} len=${lengthOk ? 'ok' : 'MISMATCH'}`,
      );
      if (h.codec === CODEC_CHUNKED_DEFLATE) {
        const d = diagnoseChunkedContainer(payload);
        if (!d.containerValid) {
          console.log(`    LCK1 container INVALID: ${d.containerError?.code} ${d.containerError?.message ?? ''}`);
        } else {
          console.log(`    LCK1 chunks=${d.chunkCount} plainChunkSize=${d.chunkPlainSize} restored=${d.restoredSize} ` +
            `contentCrc=0x${(d.contentCrc32 >>> 0).toString(16)} ok=${d.ok} bad=[${d.badIndexes.join(',')}]`);
          for (const c of d.chunks) {
            const mark = c.state === 'ok' ? 'ok ' : `BAD(${c.state}:${c.reason})`;
            console.log(`      chunk ${String(c.index).padStart(2)} ${mark} ` +
              `plain=${c.plainLength} compressed=${c.compressedLength} ` +
              `plainCrc=0x${(c.plainCrc32 >>> 0).toString(16)} compCrc=0x${(c.compressedCrc32 >>> 0).toString(16)}` +
              (c.detail ? `  ${c.detail}` : ''));
          }
        }
      }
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
