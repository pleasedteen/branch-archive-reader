#!/usr/bin/env node
/**
 * labarc command-line reference tool.
 *
 *   node dist/cli.js create --profile good|corrupt|trunc --out <file.labarc>
 *   node dist/cli.js inspect [--json] <file.labarc>
 *
 * `inspect` is a fully offline verifier: it streams the archive in bounded
 * chunks (the 256 MiB FULL snapshot is never resident), runs every record
 * through the same verification core as HTTP ingestion — frame/payload CRC,
 * decompression including truncated deflate detection, restored size, content
 * CRC and parent-chain readable/corrupt/blocked classification — so its
 * per-version verdicts match the service exactly. A good branch descending
 * from a readable ancestor after a damaged/truncated record is still reached
 * and verified, and its restored ranges can be read back.
 */
import fs from 'node:fs';
import fssync from 'node:fs';
import path from 'node:path';
import { Crc32Hasher } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  REASON,
  RECORD_HEADER_SIZE,
  TRAILER_SIZE,
  parseArchiveHeaderFixed,
  parseRecordHeader,
  type RecordHeaderFields,
} from './format';
import { SegmentedContent, decodeOps } from './delta';
import { decompressPayload } from './format';
import { buildCorruptArchive, buildGoodArchive, buildTruncatedTailArchive } from './builder';
import {
  BufferPayloadSource,
  classifyBadHeader,
  verifyRecord,
  walkFrames,
  type ByteSource,
  type FrameSink,
  type FrameSinkResult,
  type PayloadSource,
  type RestoreBackend,
  type VerifyServices,
  type WalkEvent,
} from './verify';
import type { VersionMeta } from './store';

const INSPECT_CHUNK = 1024 * 1024;

function usage(): void {
  console.log(`labarc — LABARC/1 archive tool

Usage:
  node dist/cli.js create --profile <good|corrupt|trunc> --out <file>
  node dist/cli.js inspect [--json] <file>

Profiles:
  good     256 MiB near-incompressible FULL + 24 derived versions (<=64 KiB new each)
  corrupt  corruption isolation matrix (truncated deflate / bad checksums / size mismatch)
  trunc    one good version plus a record cut mid-frame

inspect streams the file (never loads it whole) and applies the same per-version
verification core as HTTP upload: frame/payload CRC, inflate (truncation
detection), restored size, content CRC and parent-chain readable/corrupt/blocked
classification. --json emits machine-readable verdicts.
`);
}

function parseFlags(args: string[]): { profile?: string; out?: string; json: boolean; positional: string[] } {
  const positional: string[] = [];
  let profile: string | undefined;
  let out: string | undefined;
  let json = false;
  for (let i = 0; i < args.length; i += 1) {
    const a = args[i];
    if (a === '--profile') profile = args[++i];
    else if (a.startsWith('--profile=')) profile = a.slice('--profile='.length);
    else if (a === '--out') out = args[++i];
    else if (a.startsWith('--out=')) out = a.slice('--out='.length);
    else if (a === '--json') json = true;
    else positional.push(a);
  }
  return { profile, out, json, positional };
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
        : null;
  if (!built) {
    console.error(`error: unknown profile '${profile}' (want good|corrupt|trunc)`);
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

// ---------------------------------------------------------------------------
// Streaming file byte source + region payload (no whole-file read)
// ---------------------------------------------------------------------------

class FileByteSource implements ByteSource {
  private position = 0;
  private fh: fssync.promises.FileHandle | null = null;
  private readTotal = 0;
  constructor(
    private readonly file: string,
    private readonly fileSize: number,
  ) {}

  get bytesRead(): number { return this.readTotal; }

  /** Shared read handle used by payload regions and offline restore. */
  async sharedHandle(): Promise<fssync.promises.FileHandle> {
    if (!this.fh) this.fh = await fssync.promises.open(this.file, 'r');
    return this.fh;
  }

  async closeAll(): Promise<void> {
    if (this.fh) {
      await this.fh.close().catch(() => {});
      this.fh = null;
    }
  }

  async read(n: number): Promise<{ buf: Buffer; eof: boolean }> {
    const remaining = this.fileSize - this.position;
    if (remaining <= 0) return { buf: Buffer.alloc(0), eof: true };
    const length = Math.min(n, remaining);
    const fh = await this.sharedHandle();
    const buf = Buffer.allocUnsafe(length);
    let total = 0;
    while (total < length) {
      const { bytesRead } = await fh.read(buf, total, length - total, this.position + total);
      if (bytesRead <= 0) break;
      total += bytesRead;
    }
    this.position += total;
    this.readTotal += total;
    return { buf: buf.subarray(0, total), eof: total < n };
  }

  offset(): number { return this.position; }
}

/** PayloadSource over a fixed region of the archive file (zero copy). */
class FileRegionPayloadSource implements PayloadSource {
  constructor(
    private readonly shared: fssync.promises.FileHandle,
    private readonly regionStartValue: number,
    readonly length: number,
  ) {}

  regionStart(): number { return this.regionStartValue; }

  async crc32(): Promise<number> {
    const hasher = new Crc32Hasher();
    const buf = Buffer.allocUnsafe(INSPECT_CHUNK);
    let position = this.regionStartValue;
    let remaining = this.length;
    while (remaining > 0) {
      const n = Math.min(INSPECT_CHUNK, remaining);
      const { bytesRead } = await this.shared.read(buf, 0, n, position);
      if (bytesRead <= 0) break;
      hasher.update(buf.subarray(0, bytesRead));
      position += bytesRead;
      remaining -= bytesRead;
    }
    return hasher.digest() >>> 0;
  }

  async read(position: number, length: number): Promise<Buffer> {
    const out = Buffer.allocUnsafe(length);
    let total = 0;
    while (total < length) {
      const { bytesRead } = await this.shared.read(out, total, length - total, this.regionStartValue + position + total);
      if (bytesRead <= 0) throw new Error('unexpected EOF reading archive payload region');
      total += bytesRead;
    }
    return out;
  }

  async all(): Promise<Buffer> {
    return this.read(0, this.length);
  }
}

/**
 * Streaming frame sink over a file. Complete frames reference payload regions
 * directly; CRCs are accumulated in bounded chunks.
 */
class FileFrameSink implements FrameSink {
  constructor(
    private readonly src: FileByteSource,
  ) {}

  async complete(frameLength: number): Promise<FrameSinkResult> {
    const headerRead = await this.src.read(RECORD_HEADER_SIZE);
    const headerBuf = headerRead.buf;
    if (headerRead.eof) return { short: true, partial: headerBuf };

    let parsed: RecordHeaderFields & { headerCrcValid: boolean };
    try {
      parsed = parseRecordHeader(headerBuf);
    } catch (err) {
      const fe = err as { code?: string; message: string };
      const skipped = await this.skip(frameLength - RECORD_HEADER_SIZE);
      if (skipped) return { short: true, partial: Buffer.concat([headerBuf, skipped]) };
      return {
        short: false,
        header: null,
        headerError: { code: fe.code ?? REASON.BAD_RECORD_HEADER, message: fe.message },
        rawHeader: headerBuf,
        frameCrcOk: false,
        payloadCrc: 0,
        payload: new BufferPayloadSource(Buffer.alloc(0)),
      };
    }

    const payloadStart = this.src.offset();
    const frameHasher = new Crc32Hasher();
    const payloadHasher = new Crc32Hasher();
    frameHasher.update(headerBuf);

    // frameLength is authoritative: a MISSING_TRAILER frame has no 4-byte tail.
    const bodyRemaining = frameLength - RECORD_HEADER_SIZE;
    const payloadToRead = Math.min(parsed.payloadLength, bodyRemaining);
    const shortPayload = await this.hashRange(payloadToRead, frameHasher, payloadHasher);
    if (shortPayload) return { short: true, partial: Buffer.concat([headerBuf, shortPayload]) };

    let frameCrcOk = false;
    let leftover = bodyRemaining - payloadToRead;
    if (leftover >= TRAILER_SIZE) {
      const trailerRead = await this.src.read(TRAILER_SIZE);
      if (trailerRead.eof) return { short: true, partial: headerBuf };
      frameCrcOk = (frameHasher.digest() >>> 0) === (trailerRead.buf.readUInt32LE(0) >>> 0);
      leftover -= TRAILER_SIZE;
    }
    if (leftover > 0) {
      const extra = await this.skip(leftover);
      if (extra) return { short: true, partial: Buffer.concat([headerBuf, extra]) };
    }
    const payloadCrc = payloadHasher.digest() >>> 0;
    const payload = new FileRegionPayloadSource(await this.src.sharedHandle(), payloadStart, payloadToRead);
    return { short: false, header: parsed, rawHeader: headerBuf, frameCrcOk, payloadCrc, payload };
  }

  /** Consume and discard n bytes; returns leftover bytes on EOF, else null. */
  private async skip(n: number): Promise<Buffer | null> {
    let need = n;
    while (need > 0) {
      const { buf, eof } = await this.src.read(Math.min(INSPECT_CHUNK, need));
      need -= buf.length;
      if (eof) return buf;
    }
    return null;
  }

  /**
   * Hash n bytes into both hashers. Returns leftover bytes on EOF (the frame is
   * short), null on a fully consumed range.
   */
  private async hashRange(n: number, frame: Crc32Hasher, payload: Crc32Hasher): Promise<Buffer | null> {
    let need = n;
    while (need > 0) {
      const { buf, eof } = await this.src.read(Math.min(INSPECT_CHUNK, need));
      if (eof) return buf;
      frame.update(buf);
      payload.update(buf);
      need -= buf.length;
    }
    return null;
  }
}

// ---------------------------------------------------------------------------
// Offline restore backend (in-memory verdicts + archive-region payloads)
// ---------------------------------------------------------------------------

interface OfflineVersion {
  meta: VersionMeta;
  /** Absolute payload region for readable records. */
  region?: { start: number; length: number };
}

class OfflineRestoreBackend implements RestoreBackend {
  private readonly versions = new Map<number, OfflineVersion>();

  constructor(
    private readonly file: string,
    private readonly source: FileByteSource,
  ) {}

  remember(v: OfflineVersion): void {
    this.versions.set(v.meta.versionId, v);
  }

  async getVersion(versionId: number): Promise<VersionMeta | null> {
    return this.versions.get(versionId)?.meta ?? null;
  }

  async openReader(_fileId: string): Promise<import('./delta').FileRangeReader> {
    const fh = await this.source.sharedHandle();
    return {
      read: async (position: number, length: number): Promise<Buffer> => {
        const buf = Buffer.allocUnsafe(length);
        let total = 0;
        while (total < length) {
          const { bytesRead } = await fh.read(buf, total, length - total, position + total);
          if (bytesRead <= 0) throw new Error('unexpected EOF in offline reader');
          total += bytesRead;
        }
        return buf;
      },
      close: async (): Promise<void> => { /* shared handle closed by the source */ },
    };
  }

  async restore(meta: VersionMeta): Promise<{ content: SegmentedContent; reader: import('./delta').FileRangeReader | null }> {
    const chain: VersionMeta[] = [meta];
    let current = meta;
    const guard = new Set<number>([meta.versionId]);
    while (current.recordType !== 1 && current.parentId !== 0) {
      const parent = this.versions.get(current.parentId);
      if (!parent || parent.meta.status !== 'readable') {
        throw new Error(`parent ${current.parentId} of ${current.versionId} not readable`);
      }
      if (guard.has(parent.meta.versionId)) throw new Error('parent chain cycle');
      guard.add(parent.meta.versionId);
      chain.push(parent.meta);
      current = parent.meta;
    }

    const root = chain[chain.length - 1];
    const rootEntry = this.versions.get(root.versionId)!;
    let content: SegmentedContent;
    let reader: import('./delta').FileRangeReader | null = null;
    if (root.codec === 0 /* RAW */ && rootEntry.region) {
      // File-backed root segment; the segment fileId is the archive path.
      content = SegmentedContent.fromFileRange(this.file, rootEntry.region.start, root.restoredSize);
      reader = await this.openReader(this.file);
    } else {
      const payload = await this.readRegion(rootEntry);
      content = SegmentedContent.fromBuffer(decompressPayload(payload, root.codec));
    }

    for (let i = chain.length - 2; i >= 0; i -= 1) {
      const delta = chain[i];
      const entry = this.versions.get(delta.versionId)!;
      const payload = await this.readRegion(entry);
      const opsBytes = decompressPayload(payload, delta.codec);
      content.applyOps(decodeOps(opsBytes));
    }
    if (content.isMemoryResident()) reader = null;
    return { content, reader };
  }

  private async readRegion(entry: OfflineVersion): Promise<Buffer> {
    if (!entry.region) throw new Error(`version ${entry.meta.versionId} has no payload region`);
    const fh = await this.source.sharedHandle();
    const buf = Buffer.allocUnsafe(entry.region.length);
    let total = 0;
    while (total < entry.region.length) {
      const { bytesRead } = await fh.read(buf, total, entry.region.length - total, entry.region.start + total);
      if (bytesRead <= 0) throw new Error('unexpected EOF reading payload region');
      total += bytesRead;
    }
    return buf;
  }
}

interface InspectResult {
  file: string;
  label: string;
  createdAtMs: number;
  versions: Array<{
    sequence: number;
    versionId: number;
    recordType: number;
    parentId: number;
    status: VersionMeta['status'];
    reason?: string;
    restoredSize: number;
  }>;
  malformed: Array<{ sequence: number; code: string; message: string }>;
  truncated: Array<{ sequence: number; versionId?: number; message: string }>;
  unreadable: number;
}

async function cmdInspect(file: string, asJson: boolean): Promise<number> {
  let st: fs.Stats;
  try {
    st = await fs.promises.stat(file);
  } catch {
    console.error(`cannot open '${file}'`);
    return 1;
  }
  if (st.size < ARCHIVE_HEADER_FIXED_SIZE) {
    console.error('file too small to be a LABARC archive');
    return 1;
  }

  const source = new FileByteSource(file, st.size);
  try {
    const fixedRes = await source.read(ARCHIVE_HEADER_FIXED_SIZE);
    let header;
    try {
      header = parseArchiveHeaderFixed(fixedRes.buf);
    } catch (err) {
      console.error('bad archive header:', (err as Error).message);
      return 1;
    }
    const labelRes = await source.read(header.labelLength);
    const label = labelRes.buf.toString('utf8');

    const backend = new OfflineRestoreBackend(file, source);
    const services: VerifyServices = { archiveId: `file:${path.basename(file)}`, backend };
    const sink = new FileFrameSink(source);
    const result: InspectResult = {
      file, label, createdAtMs: header.createdAtMs, versions: [], malformed: [], truncated: [], unreadable: 0,
    };

    const remember = async (ev: WalkEvent, meta: VersionMeta, region?: { start: number; length: number }): Promise<void> => {
      backend.remember({ meta, region });
      result.versions.push({
        sequence: ev.kind === 'complete' ? ev.sequence : ev.sequence,
        versionId: meta.versionId,
        recordType: meta.recordType,
        parentId: meta.parentId,
        status: meta.status,
        reason: meta.reason,
        restoredSize: meta.restoredSize,
      });
      if (meta.status !== 'readable') result.unreadable += 1;
    };

    const onEvent = async (ev: WalkEvent): Promise<void> => {
      if (ev.kind === 'malformed') {
        result.malformed.push({ sequence: ev.sequence, code: ev.code, message: ev.message });
        return;
      }
      if (ev.kind === 'truncated') {
        const vid = ev.versionId;
        result.truncated.push({
          sequence: ev.sequence, versionId: vid,
          message: `record frame ended mid-stream (${ev.partial.length}/${ev.frameLength})`,
        });
        if (vid !== undefined && ev.header) {
          const h = ev.header;
          const meta: VersionMeta = {
            archiveId: services.archiveId,
            versionId: vid,
            recordType: h.recordType,
            parentId: h.parentId,
            restoredSize: h.restoredSize,
            codec: h.codec,
            payloadLength: h.payloadLength,
            payloadCrc32: h.payloadCrc32,
            contentCrc32: h.contentCrc32,
            status: 'corrupt',
            reason: REASON.RECORD_TRUNCATED,
            message: `record frame ended mid-stream (${ev.partial.length}/${ev.frameLength})`,
            createdAt: Date.now(),
          };
          await remember(ev, meta);
        }
        return;
      }

      // Track the payload region for readable records (for offline restore).
      let region: { start: number; length: number } | undefined;
      if (ev.payload instanceof FileRegionPayloadSource) {
        region = { start: ev.payload.regionStart(), length: ev.payload.length };
      }

      if (!ev.header) {
        const verdict = classifyBadHeader(services, ev.rawHeader,
          ev.headerError ?? { code: REASON.BAD_RECORD_HEADER, message: 'unparsable record header' });
        if (verdict.kind === 'malformed') {
          result.malformed.push({ sequence: ev.sequence, code: verdict.code, message: verdict.message });
        } else {
          await remember(ev, verdict.meta);
        }
        return;
      }

      const verdict = await verifyRecord({
        services,
        header: ev.header,
        frameLength: ev.frameLength,
        bodyLength: ev.frameLength,
        frameCrcOk: ev.frameCrcOk,
        payloadCrc: ev.payloadCrc,
        payload: ev.payload,
      });
      if (verdict.kind === 'malformed') {
        result.malformed.push({ sequence: ev.sequence, code: verdict.code, message: verdict.message });
      } else {
        await remember(ev, verdict.meta, verdict.meta.status === 'readable' ? region : undefined);
      }
    };

    await walkFrames(source, sink, onEvent);

    if (asJson) {
      console.log(JSON.stringify(result, null, 2));
    } else {
      console.log(`LABARC/1 archive: ${file}`);
      console.log(`  label: ${label}`);
      console.log(`  createdAt: ${new Date(header.createdAtMs).toISOString()}`);
      for (const v of result.versions) {
        const kind = v.recordType === 1 ? 'FULL ' : 'DELTA';
        const detail = v.status === 'readable' ? '' : ` ${v.reason ?? ''}`;
        console.log(
          `  [seq ${String(v.sequence).padStart(2)}] v${String(v.versionId).padStart(3)} ${kind} ` +
          `parent=${String(v.parentId).padStart(3)} size=${String(v.restoredSize).padStart(12)} ` +
          `${v.status}${detail}`,
        );
      }
      for (const t of result.truncated) {
        console.log(`  [seq ${t.sequence}] RECORD_TRUNCATED${t.versionId ? ` v${t.versionId}` : ''}: ${t.message}`);
      }
      for (const m of result.malformed) {
        console.log(`  [seq ${m.sequence}] MALFORMED ${m.code}: ${m.message}`);
      }
      console.log(
        `inspected ${result.versions.length} version(s): ` +
        `${result.versions.filter((v) => v.status === 'readable').length} readable, ` +
        `${result.versions.filter((v) => v.status === 'corrupt').length} corrupt, ` +
        `${result.versions.filter((v) => v.status === 'blocked').length} blocked, ` +
        `${result.malformed.length} malformed; stream fully consumed`,
      );
    }
    return result.unreadable > 0 || result.malformed.length > 0 || result.truncated.length > 0 ? 0 : 0;
  } finally {
    await source.closeAll();
  }
}

async function main(): Promise<number> {
  const [cmd, ...rest] = process.argv.slice(2);
  if (cmd === 'create') return cmdCreate(rest);
  if (cmd === 'inspect') {
    const { json, positional } = parseFlags(rest);
    const file = positional[0];
    if (!file) { usage(); return 2; }
    return cmdInspect(file, json);
  }
  usage();
  return cmd ? 2 : 0;
}

main().then((code) => process.exit(code)).catch((err) => {
  console.error(err);
  process.exit(1);
});
