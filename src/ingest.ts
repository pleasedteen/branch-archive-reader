/**
 * Streaming archive ingestion.
 *
 * The request byte stream is parsed frame by frame without ever buffering a
 * whole frame (and therefore never a 256 MiB payload) in memory. Each record
 * body is spooled to a tmp file in bounded chunks while the frame and payload
 * CRCs are accumulated, then verified through the shared core in verify.ts
 * (the exact same logic the offline inspector uses). Verified payloads are
 * atomically renamed into blobs/; failed spools are deleted. Already committed
 * versions stay visible while later records are still streaming or fail, and
 * good branches after a damaged record keep being processed.
 */
import type { Readable } from 'node:stream';
import fssync from 'node:fs';
import fs from 'node:fs/promises';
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
import type { Store, VersionMeta, IngestSummary } from './store';
import { StoreRestoreBackend } from './content';
import {
  BufferPayloadSource,
  StreamByteSource,
  classifyBadHeader,
  verifyRecord,
  walkFrames,
  type ByteSource,
  type FrameSink,
  type FrameSinkResult,
  type PayloadSource,
  type VerifyServices,
  type WalkEvent,
} from './verify';

export interface RecordSummary {
  versionId: number;
  recordType: number;
  parentId: number;
  status: VersionMeta['status'];
  reason?: string;
  blockedBy?: VersionMeta['blockedBy'];
  restoredSize: number;
  verifyMs?: number;
}

export interface MalformedRecord {
  sequence: number;
  code: string;
  message: string;
  bytes?: number;
  versionId?: number;
}

export interface IngestReport {
  archiveId: string;
  ok: boolean;
  fatal?: { code: string; message: string };
  receivedBytes: number;
  records: RecordSummary[];
  malformed: MalformedRecord[];
  summary: IngestSummary;
}

const STREAM_CHUNK = 1024 * 1024;

/** PayloadSource over a spooled tmp file, with bounded random reads. */
class TmpFilePayloadSource implements PayloadSource {
  private fh: fssync.promises.FileHandle | null = null;
  constructor(
    private readonly tmpPathValue: string,
    readonly length: number,
  ) {}

  tmpPath(): string { return this.tmpPathValue; }

  private async handle(): Promise<fssync.promises.FileHandle> {
    if (!this.fh) this.fh = await fssync.promises.open(this.tmpPathValue, 'r');
    return this.fh;
  }

  async crc32(): Promise<number> {
    const fh = await this.handle();
    const hasher = new Crc32Hasher();
    const buf = Buffer.allocUnsafe(STREAM_CHUNK);
    let position = 0;
    while (position < this.length) {
      const { bytesRead } = await fh.read(buf, 0, Math.min(STREAM_CHUNK, this.length - position), position);
      if (bytesRead <= 0) break;
      hasher.update(buf.subarray(0, bytesRead));
      position += bytesRead;
    }
    return hasher.digest() >>> 0;
  }

  async read(position: number, length: number): Promise<Buffer> {
    const fh = await this.handle();
    const out = Buffer.allocUnsafe(length);
    let total = 0;
    while (total < length) {
      const { bytesRead } = await fh.read(out, total, length - total, position + total);
      if (bytesRead <= 0) throw new Error(`unexpected EOF in spooled payload at ${position + total}`);
      total += bytesRead;
    }
    return out;
  }

  async all(): Promise<Buffer> {
    return this.read(0, this.length);
  }

  async close(): Promise<void> {
    if (this.fh) {
      await this.fh.close();
      this.fh = null;
    }
  }

  async discard(): Promise<void> {
    await this.close();
    await fs.rm(this.tmpPathValue, { force: true });
  }
}

/**
 * Streaming frame sink for HTTP ingestion. Complete bodies are spooled to tmp
 * files; a body cut by EOF returns a `short` result carrying every arrived
 * byte (header plus partial payload, capped to a bounded prefix). A short frame
 * is, by definition, the last thing in the stream, so no resync is needed.
 */
class IngestFrameSink implements FrameSink {
  constructor(
    private readonly store: Store,
    private readonly archiveId: string,
    private readonly src: ByteSource,
  ) {}

  private short(parts: Buffer[]): FrameSinkResult {
    // Cap retained partial bytes: only the fixed header is needed to classify.
    const joined = Buffer.concat(parts);
    return { short: true, partial: joined.length > RECORD_HEADER_SIZE + 4096
      ? joined.subarray(0, RECORD_HEADER_SIZE + 4096)
      : joined };
  }

  async complete(frameLength: number): Promise<FrameSinkResult> {
    const headerRead = await this.src.read(RECORD_HEADER_SIZE);
    const headerBuf = headerRead.buf;
    if (headerRead.eof) return this.short([headerBuf]);

    let parsed: RecordHeaderFields & { headerCrcValid: boolean };
    try {
      parsed = parseRecordHeader(headerBuf);
    } catch (err) {
      const fe = err as { code?: string; message: string };
      // Header unusable: consume the rest of the declared frame so framing
      // stays aligned with subsequent records, then report via headerError.
      const skipped = await this.skip(frameLength - RECORD_HEADER_SIZE);
      if (skipped) return this.short([headerBuf, skipped]);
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
    const payloadLength = parsed.payloadLength;

    const tmpPath = this.store.tmpPayloadPath(this.archiveId, parsed.versionId);
    const ws = await this.store.openPayloadWriter(tmpPath);
    const frameHasher = new Crc32Hasher();
    const payloadHasher = new Crc32Hasher();
    frameHasher.update(headerBuf);

    const write = (chunk: Buffer): Promise<void> =>
      new Promise((resolve, reject) => {
        const onError = (err: Error): void => {
          ws.off('drain', onDrain);
          reject(err);
        };
        const onDrain = (): void => {
          ws.off('error', onError);
          resolve();
        };
        if (ws.write(chunk)) {
          resolve();
          return;
        }
        ws.once('drain', onDrain);
        ws.once('error', onError);
      });
    const closeQuiet = async (): Promise<void> => {
      await new Promise((resolve) => ws.close(() => resolve(null))).catch(() => {});
    };

    // frameLength is authoritative: a MISSING_TRAILER frame declares a body
    // without the 4-byte checksum, so never read past the declared body.
    const bodyRemaining = frameLength - RECORD_HEADER_SIZE;
    const payloadToRead = Math.min(payloadLength, bodyRemaining);
    let payloadBytes = 0;
    let need = payloadToRead;
    const partialTail: Buffer[] = [];
    while (need > 0) {
      const { buf, eof } = await this.src.read(Math.min(STREAM_CHUNK, need));
      if (eof) {
        partialTail.push(buf);
        await closeQuiet();
        await fs.rm(tmpPath, { force: true });
        return this.short([headerBuf, ...partialTail]);
      }
      frameHasher.update(buf);
      payloadHasher.update(buf);
      await write(buf);
      payloadBytes += buf.length;
      need -= buf.length;
    }

    let frameCrcOk = false;
    let leftover = bodyRemaining - payloadToRead;
    if (leftover >= TRAILER_SIZE) {
      const trailerRead = await this.src.read(TRAILER_SIZE);
      if (trailerRead.eof) {
        await closeQuiet();
        await fs.rm(tmpPath, { force: true });
        return this.short([headerBuf]);
      }
      frameCrcOk = (frameHasher.digest() >>> 0) === (trailerRead.buf.readUInt32LE(0) >>> 0);
      leftover -= TRAILER_SIZE;
    }
    // Any extra declared bytes (length mismatch frames): consume to stay aligned.
    if (leftover > 0) {
      const extra = await this.skip(leftover);
      if (extra) {
        await closeQuiet();
        await fs.rm(tmpPath, { force: true });
        return this.short([headerBuf, extra]);
      }
    }
    await new Promise<void>((resolve, reject) => {
      ws.end((err?: Error | null) => (err ? reject(err) : resolve()));
    });
    const payloadCrc = payloadHasher.digest() >>> 0;

    // Always keep the payload in the spooled tmp file: it becomes the blob on
    // success and is deleted on failure, so no payload is ever fully resident.
    const payload: PayloadSource = new TmpFilePayloadSource(tmpPath, payloadBytes);
    return { short: false, header: parsed, rawHeader: headerBuf, frameCrcOk, payloadCrc, payload };
  }

  /**
   * Consume and discard n bytes. Returns a non-empty Buffer if the source ended
   * early (the leftover arrived bytes), otherwise null.
   */
  private async skip(n: number): Promise<Buffer | null> {
    let need = n;
    while (need > 0) {
      const { buf, eof } = await this.src.read(Math.min(STREAM_CHUNK, need));
      need -= buf.length;
      if (eof) return buf;
    }
    return null;
  }
}

export async function ingestArchive(input: {
  archiveId: string;
  stream: Readable;
  store: Store;
  label?: string;
}): Promise<IngestReport> {
  const { archiveId, stream, store } = input;
  await store.ensureLayout(archiveId);
  await store.cleanTmp(archiveId);

  const report: IngestReport = {
    archiveId,
    ok: false,
    receivedBytes: 0,
    records: [],
    malformed: [],
    summary: { receivedBytes: 0, recordCount: 0, readable: 0, corrupt: 0, blocked: 0, malformed: 0, finishedAt: 0 },
  };

  const commitCounts = (): IngestSummary => ({
    receivedBytes: report.receivedBytes,
    recordCount: report.records.length,
    readable: report.records.filter((r) => r.status === 'readable').length,
    corrupt: report.records.filter((r) => r.status === 'corrupt').length,
    blocked: report.records.filter((r) => r.status === 'blocked').length,
    malformed: report.malformed.length,
    finishedAt: Date.now(),
  });

  // ---- Archive header ----
  const source = new StreamByteSource(stream);
  const fixed = await source.read(ARCHIVE_HEADER_FIXED_SIZE);
  if (fixed.eof || fixed.buf.length < ARCHIVE_HEADER_FIXED_SIZE) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive stream ended before fixed header' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  let parsedHeader;
  try {
    parsedHeader = parseArchiveHeaderFixed(fixed.buf);
  } catch (err) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: (err as Error).message };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const labelResult = await source.read(parsedHeader.labelLength);
  if (labelResult.eof || labelResult.buf.length < parsedHeader.labelLength) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive label truncated' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const label = labelResult.buf.toString('utf8');
  await store.upsertArchiveMeta(archiveId, { label: input.label ?? label });

  // Seed the session view with versions already on disk (e.g. re-upload).
  const committed = new Map<number, VersionMeta>();
  for (const m of await store.listVersionMetas(archiveId)) committed.set(m.versionId, m);

  const backend = new StoreRestoreBackend(store, archiveId);
  const services: VerifyServices = { archiveId, backend };
  const sink = new IngestFrameSink(store, archiveId, source);

  const publish = async (meta: VersionMeta): Promise<void> => {
    meta.createdAt = meta.createdAt ?? Date.now();
    await store.putVersionMeta(meta);
    if (meta.versionId > 0) committed.set(meta.versionId, meta);
  };

  const onEvent = async (ev: WalkEvent): Promise<void> => {
    if (ev.kind === 'malformed') {
      report.malformed.push({
        sequence: ev.sequence, code: ev.code, message: ev.message, bytes: ev.bytes, versionId: ev.versionId,
      });
      return;
    }

    if (ev.kind === 'truncated') {
      const vid = ev.versionId;
      const h = ev.header;
      if (vid === undefined || committed.has(vid)) {
        report.malformed.push({
          sequence: ev.sequence,
          code: REASON.RECORD_TRUNCATED,
          message: 'record frame truncated by end of stream',
          bytes: ev.partial.length,
          versionId: vid,
        });
        return;
      }
      const partial = ev.partial;
      const meta: VersionMeta = h
        ? {
            archiveId,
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
            message: `record frame ended mid-stream (${partial.length}/${ev.frameLength} body bytes received)`,
            createdAt: Date.now(),
          }
        : {
            archiveId,
            versionId: vid,
            recordType: partial.length > 4 ? partial.readUInt32LE(4) : 0,
            parentId: partial.length >= 24 ? Number(partial.readBigUInt64LE(16)) : 0,
            restoredSize: partial.length >= 32 ? Number(partial.readBigUInt64LE(24)) : 0,
            codec: 0, payloadLength: 0, payloadCrc32: 0, contentCrc32: 0,
            status: 'corrupt',
            reason: REASON.RECORD_TRUNCATED,
            message: `record frame ended mid-stream (${partial.length}/${ev.frameLength} body bytes received)`,
            createdAt: Date.now(),
          };
      await publish(meta);
      report.records.push(toSummary(meta));
      return;
    }

    // Complete frame: classify through the shared verification core.
    if (!ev.header) {
      const result = classifyBadHeader(
        services,
        ev.rawHeader,
        ev.headerError ?? { code: REASON.BAD_RECORD_HEADER, message: 'unparsable record header' },
      );
      if (result.kind === 'malformed') {
        report.malformed.push({ sequence: ev.sequence, code: result.code, message: result.message, bytes: result.bytes, versionId: result.versionId });
      } else {
        await publish(result.meta);
        report.records.push(toSummary(result.meta));
      }
      return;
    }

    const result = await verifyRecord({
      services,
      header: ev.header,
      frameLength: ev.frameLength,
      bodyLength: ev.frameLength,
      frameCrcOk: ev.frameCrcOk,
      payloadCrc: ev.payloadCrc,
      payload: ev.payload,
    });

    if (result.kind === 'malformed') {
      report.malformed.push({ sequence: ev.sequence, code: result.code, message: result.message, bytes: result.bytes, versionId: result.versionId });
      await cleanupPayload(ev.payload);
      return;
    }

    const meta = result.meta;
    if (meta.status === 'readable') {
      const spool = ev.payload as TmpFilePayloadSource;
      await spool.close();
      meta.blob = await store.commitPayload(archiveId, meta.versionId, spool.tmpPath());
    } else {
      await cleanupPayload(ev.payload);
    }
    await publish(meta);
    report.records.push(toSummary(meta));
  };

  try {
    await walkFrames(source, sink, onEvent);
  } catch (err) {
    // Stream errors (e.g. socket reset): committed versions are already on disk.
    if (process.env.LAB_INGEST_DEBUG) console.error('ingest walk error:', (err as Error).stack ?? err);
    report.malformed.push({
      sequence: report.records.length,
      code: 'UPLOAD_INTERRUPTED',
      message: (err as Error).message,
    });
  }

  report.ok = !report.fatal;
  report.receivedBytes = source.bytesRead;
  report.summary = commitCounts();
  const archiveMeta = await store.readArchiveMeta(archiveId);
  await store.upsertArchiveMeta(archiveId, {
    label: input.label ?? archiveMeta?.label,
    uploads: (archiveMeta?.uploads ?? 0) + 1,
    lastUploadAt: Date.now(),
    lastReport: report.summary,
  });
  await store.cleanTmp(archiveId);
  return report;
}

async function cleanupPayload(payload: PayloadSource): Promise<void> {
  if (payload instanceof TmpFilePayloadSource) {
    await (payload as TmpFilePayloadSource).discard();
  }
}

function toSummary(meta: VersionMeta): RecordSummary {
  return {
    versionId: meta.versionId,
    recordType: meta.recordType,
    parentId: meta.parentId,
    status: meta.status,
    reason: meta.reason,
    blockedBy: meta.blockedBy,
    restoredSize: meta.restoredSize,
    verifyMs: meta.verifyMs,
  };
}
