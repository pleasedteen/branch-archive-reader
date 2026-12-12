#!/usr/bin/env node
/**
 * labarc command-line reference tool.
 *
 *   node dist/cli.js create --profile good|corrupt|trunc|resync --out <file.labarc>
 *   node dist/cli.js inspect <file.labarc>
 *
 * `inspect` streams the file through the same FrameReader/FrameSink state
 * machine the online service uses (FileByteSource, fixed-size windows), so its
 * verdict for every record — including MISSING_TRAILER_CHECKSUM vs
 * RECORD_TRUNCATED and recovery of records after a damaged frame — matches the
 * upload path byte for byte. A 256 MiB archive is inspected without ever being
 * loaded into memory.
 *
 * `create --profile good` produces the 256 MiB + 24 derived storage-limit
 * archive as a standalone file you can upload with curl.
 */
import fs from 'node:fs';
import fssync from 'node:fs';
import path from 'node:path';
import { Crc32Hasher } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  RECORD_HEADER_SIZE,
  TRAILER_SIZE,
  parseArchiveHeaderFixed,
  parseRecordHeader,
} from './format';
import { FileByteSource } from './source';
import { FrameReader, type FrameSink } from './scanner';
import {
  buildCorruptArchive,
  buildGoodArchive,
  buildResyncArchive,
  buildTruncatedTailArchive,
} from './builder';

function usage(): void {
  console.log(`labarc — LABARC/1 archive tool

Usage:
  node dist/cli.js create --profile <good|corrupt|trunc|resync> --out <file>
  node dist/cli.js inspect <file>

Profiles:
  good     256 MiB near-incompressible FULL + 24 derived versions (<=64 KiB new each)
  corrupt  corruption isolation matrix (truncated deflate / bad checksums / size mismatch)
  trunc    one good version plus a record cut mid-frame
  resync   short records (missing trailer vs last-frame truncation) with recoverable successors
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
        : profile === 'resync'
          ? buildResyncArchive()
          : null;
  if (!built) {
    console.error(`error: unknown profile '${profile}' (want good|corrupt|trunc|resync)`);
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

interface InspectRow {
  seq: number;
  versionId: number;
  recordType: number;
  parentId: number;
  restoredSize: number;
  codec: number;
  payloadLength: number;
  status: string;
  reason?: string;
  hdrCrc: boolean;
  frameCrc: boolean;
  payloadCrc: boolean;
  lengthOk: boolean;
  resyncGap?: number;
  expectedPayloadCrc?: number;
}

/** Streaming sink that checksums payloads in windows and records one row per frame. */
class InspectSink implements FrameSink {
  readonly rows: InspectRow[] = [];
  malformed = 0;
  private frameHasher = new Crc32Hasher();
  private payloadHasher = new Crc32Hasher();
  private row: InspectRow | null = null;

  async onFrameStart(
    sequence: number,
    frameLength: number,
    header: ReturnType<typeof parseRecordHeader>,
    headerBytes: Buffer,
  ): Promise<void> {
    this.frameHasher = new Crc32Hasher();
    this.payloadHasher = new Crc32Hasher();
    // Frame CRC covers header + payload.
    this.frameHasher.update(headerBytes);
    const expectedLen = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
    this.row = {
      seq: sequence,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: header.parentId,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      status: 'readable?',
      hdrCrc: header.headerCrcValid,
      frameCrc: false,
      payloadCrc: false,
      lengthOk: frameLength === expectedLen,
      expectedPayloadCrc: header.payloadCrc32 >>> 0,
    };
  }

  async onPayloadChunk(chunk: Buffer): Promise<void> {
    this.frameHasher.update(chunk);
    this.payloadHasher.update(chunk);
  }

  async onFrameEnd(_sequence: number, trailer: Buffer): Promise<void> {
    const row = this.row;
    this.row = null;
    if (!row) return;
    row.frameCrc = (trailer.readUInt32LE(0) >>> 0) === (this.frameHasher.digest() >>> 0);
    row.payloadCrc = (this.payloadHasher.digest() >>> 0) === row.expectedPayloadCrc;
    row.status = row.hdrCrc && row.frameCrc && row.payloadCrc && row.lengthOk ? 'ok' : 'corrupt';
    this.rows.push(row);
  }

  async onShort(event: {
    sequence: number;
    frameLength: number;
    partialHeader: Buffer;
    header?: ReturnType<typeof parseRecordHeader>;
    reason: string;
    resynchronized: boolean;
    gapBytes: number;
    connectionAborted?: boolean;
  }): Promise<void> {
    const h = event.header;
    this.rows.push({
      seq: event.sequence,
      versionId: h?.versionId ?? 0,
      recordType: h?.recordType ?? 0,
      parentId: h?.parentId ?? 0,
      restoredSize: h?.restoredSize ?? 0,
      codec: h?.codec ?? 0,
      payloadLength: h?.payloadLength ?? 0,
      status: 'corrupt',
      reason: event.reason,
      hdrCrc: h?.headerCrcValid ?? false,
      frameCrc: false,
      payloadCrc: false,
      lengthOk: false,
      resyncGap: event.gapBytes,
    });
    if (!event.resynchronized) this.malformed += 1;
  }

  async onPrefixTruncated(sequence: number, bytes: number): Promise<void> {
    this.malformed += 1;
    console.log(`  [seq ${sequence}] TRUNCATED frame prefix (${bytes} byte tail)`);
  }

  async onBadPrefix(sequence: number, frameLength: number, message: string): Promise<void> {
    this.malformed += 1;
    console.log(`  [seq ${sequence}] BAD FRAME PREFIX len=${frameLength}: ${message}`);
  }

  async onEnd(): Promise<void> {
    /* done */
  }
}

async function cmdInspect(file: string): Promise<number> {
  const stat = fs.statSync(file);
  const fd = fssync.openSync(file, 'r');
  try {
    const fixedBuf = Buffer.alloc(ARCHIVE_HEADER_FIXED_SIZE);
    const read = fssync.readSync(fd, fixedBuf, 0, ARCHIVE_HEADER_FIXED_SIZE, 0);
    if (read < ARCHIVE_HEADER_FIXED_SIZE) {
      console.error('file too small to be a LABARC archive');
      return 1;
    }
    let header;
    try {
      header = parseArchiveHeaderFixed(fixedBuf);
    } catch (err) {
      console.error('bad archive header:', (err as Error).message);
      return 1;
    }
    const labelBuf = Buffer.alloc(header.labelLength);
    fssync.readSync(fd, labelBuf, 0, header.labelLength, ARCHIVE_HEADER_FIXED_SIZE);
    const label = labelBuf.toString('utf8');

    console.log(`LABARC/1 archive: ${file}`);
    console.log(`  file size: ${stat.size} bytes (streamed, not buffered)`);
    console.log(`  label: ${label}`);
    console.log(`  createdAt: ${new Date(header.createdAtMs).toISOString()}`);

    const source = new FileByteSource(fd, stat.size);
    // Skip the already-read archive header so the scanner starts at frame 1.
    await source.seek(header.totalLength);
    const reader = new FrameReader(source);
    const sink = new InspectSink();
    await reader.run(sink);

    for (const row of sink.rows) {
      const kind = row.recordType === 1 ? 'FULL ' : row.recordType === 2 ? 'DELTA' : '?????';
      const verdict = row.reason
        ? `${row.status}/${row.reason}${row.resyncGap ? ` (resync gap=${row.resyncGap})` : ''}`
        : row.status;
      console.log(
        `  [seq ${String(row.seq).padStart(2)}] v${String(row.versionId).padStart(2)} ${kind} parent=${String(row.parentId).padStart(2)} ` +
        `size=${String(row.restoredSize).padStart(12)} codec=${row.codec} payload=${row.payloadLength} ` +
        `hdrCrc=${row.hdrCrc ? 'ok' : 'BAD'} frameCrc=${row.frameCrc ? 'ok' : 'BAD'} ` +
        `payloadCrc=${row.payloadCrc ? 'ok' : 'BAD'} len=${row.lengthOk ? 'ok' : 'MISMATCH'} -> ${verdict}`,
      );
    }
    console.log(`inspected ${sink.rows.length} record frame(s), ${sink.malformed} terminal framing problem(s), stream ends at ${reader.bytesConsumed() + header.totalLength}/${stat.size} bytes`);
    return 0;
  } finally {
    fssync.closeSync(fd);
  }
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
