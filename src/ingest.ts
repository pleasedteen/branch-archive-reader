/**
 * Streaming archive ingestion.
 *
 * The request byte stream is parsed frame by frame without buffering the whole
 * archive. Each record is fully verified (frame CRC -> payload CRC ->
 * decompression -> restored size -> content CRC -> delta parent chain) before
 * its version metadata is published. Already committed versions stay visible
 * while later records are still streaming or fail.
 */
import { PassThrough, type Readable, type Writable } from 'node:stream';
import fsp from 'node:fs/promises';
import zlib from 'node:zlib';
import { Crc32Hasher, crc32 } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_SIZE,
  REASON,
  TRAILER_SIZE,
  CODEC_DEFLATE_RAW,
  RECORD_TYPE_FULL,
  RECORD_TYPE_DELTA,
  decompressPayload,
  parseArchiveHeaderFixed,
  parseRecordHeader,
  FormatError,
  type RecordHeaderFields,
} from './format';
import { decodeOps } from './delta';
import {
  buildRestoredModel,
  parseOpsByteStream,
  rememberModelOps,
  IO_CHUNK,
  type ModelOp,
  type LargeOpHandler,
  type LargeSink,
} from './segments';
import type { Store, VersionMeta, IngestSummary, FileSink } from './store';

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

interface ReadResult {
  buf: Buffer;
  /** true when the stream ended before n bytes were available. */
  eof: boolean;
}

/** Read exactly n bytes from a paused-mode Readable, or the short tail at EOF. */
export function readExact(stream: Readable, n: number): Promise<ReadResult> {
  return new Promise((resolve, reject) => {
    if (n <= 0) {
      resolve({ buf: Buffer.alloc(0), eof: false });
      return;
    }
    const parts: Buffer[] = [];
    let got = 0;
    let settled = false;

    const cleanup = (): void => {
      stream.off('readable', onReadable);
      stream.off('end', onEnd);
      stream.off('error', onError);
      stream.off('close', onClose);
    };
    const finish = (eof: boolean): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({ buf: Buffer.concat(parts, got), eof });
    };
    const onError = (err: unknown): void => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };
    const onClose = (): void => {
      // Some streams close without a final 'end' after an abort; resolve with
      // whatever was accumulated so the caller can classify a partial frame.
      if (!settled && got < n) finish(true);
    };
    const drain = (): void => {
      while (got < n) {
        let chunk: Buffer | null;
        try {
          chunk = stream.read(n - got) as Buffer | null;
        } catch (err) {
          onError(err);
          return;
        }
        if (chunk === null) break;
        parts.push(chunk);
        got += chunk.length;
        if (got >= n) {
          finish(false);
          return;
        }
      }
    };
    const onReadable = (): void => drain();
    const onEnd = (): void => {
      drain();
      if (!settled) finish(got < n);
    };

    stream.on('readable', onReadable);
    stream.on('end', onEnd);
    stream.on('error', onError);
    stream.on('close', onClose);
    drain();
  });
}

function peekVersionId(body: Buffer): number | undefined {
  if (body.length < RECORD_HEADER_SIZE) return undefined;
  try {
    const id = Number(body.readBigUInt64LE(8));
    return Number.isSafeInteger(id) && id > 0 ? id : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Frames at or below this body length use the proven whole-body path. Larger
 * frames (e.g. the 192 MiB single INSERT) are processed chunk-by-chunk with
 * bounded memory: CRCs are incremental, the payload is spooled to its blob
 * tmp file while streaming through inflate, and large op data is spooled.
 */
const LARGE_FRAME_THRESHOLD = 4 * 1024 * 1024;

/**
 * Even a small *wire* frame can declare a huge restored version (a 192 MiB
 * insert of highly compressible data compresses to a small payload). Route by
 * declared restored size as well so such records also stay memory-bounded.
 */
const LARGE_DECLARED_SIZE = 32 * 1024 * 1024;

/** Read at most `max` bytes from a paused-mode stream in one chunk; null at EOF/close. */
function readOneChunk(stream: Readable, max: number): Promise<Buffer | null> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const cleanup = (): void => {
      stream.off('readable', onReadable);
      stream.off('error', onError);
      stream.off('close', onClose);
    };
    const done = (value: Buffer | null): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(value);
    };
    const onError = (err: unknown): void => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };
    const onClose = (): void => done(null);
    const tryRead = (): void => {
      let chunk: Buffer | null;
      try {
        chunk = stream.read(max) as Buffer | null;
      } catch (err) {
        onError(err);
        return;
      }
      if (chunk !== null) done(chunk);
    };
    const onReadable = (): void => tryRead();
    stream.on('readable', onReadable);
    stream.on('error', onError);
    stream.on('close', onClose);
    tryRead();
  });
}

function waitDrain(writable: Writable): Promise<void> {
  return new Promise((resolve, reject) => {
    writable.once('drain', () => {
      writable.removeListener('error', onErr);
      resolve();
    });
    const onErr = (err: Error): void => reject(err);
    writable.once('error', onErr);
  });
}

/** Consume and discard up to `n` remaining frame bytes (resync after a bad header). */
async function drainFrameBytes(stream: Readable, n: number): Promise<void> {
  let remaining = n;
  while (remaining > 0) {
    const chunk = await readOneChunk(stream, Math.min(IO_CHUNK, remaining));
    if (chunk === null) return;
    remaining -= chunk.length;
  }
}

interface LargeOutcome {
  meta?: VersionMeta;
  malformed?: MalformedRecord;
  /** True when the frame ended mid-stream and a RECORD_TRUNCATED meta was published. */
  truncated?: boolean;
}

interface ProcessContext {
  archiveId: string;
  store: Store;
  committed: Map<number, VersionMeta>;
}

async function publishMeta(meta: VersionMeta, store: Store): Promise<VersionMeta> {
  meta.createdAt = meta.createdAt ?? Date.now();
  await store.putVersionMeta(meta);
  return meta;
}

async function markCorrupt(
  ctx: ProcessContext,
  h: RecordHeaderFields | null,
  reason: string,
  message: string,
  extra?: Partial<VersionMeta>,
): Promise<VersionMeta> {
  const now = Date.now();
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: h?.versionId ?? extra?.versionId ?? 0,
    recordType: h?.recordType ?? extra?.recordType ?? 0,
    parentId: h?.parentId ?? extra?.parentId ?? 0,
    restoredSize: h?.restoredSize ?? extra?.restoredSize ?? 0,
    codec: h?.codec ?? extra?.codec ?? 0,
    payloadLength: h?.payloadLength ?? extra?.payloadLength ?? 0,
    payloadCrc32: h?.payloadCrc32 ?? extra?.payloadCrc32 ?? 0,
    contentCrc32: h?.contentCrc32 ?? extra?.contentCrc32 ?? 0,
    status: 'corrupt',
    reason,
    message,
    createdAt: now,
    ...extra,
  };
  const saved = await publishMeta(meta, ctx.store);
  if (saved.versionId > 0) ctx.committed.set(saved.versionId, saved);
  return saved;
}

async function processRecord(
  ctx: ProcessContext,
  body: Buffer,
  frameLength: number,
): Promise<{ meta: VersionMeta } | { malformed: MalformedRecord }> {
  const started = Date.now();
  let header: RecordHeaderFields & { headerCrcValid: boolean };
  try {
    header = parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
  } catch (err) {
    const fe = err as FormatError;
    const versionId = peekVersionId(body);
    if (versionId !== undefined) {
      const meta = await markCorrupt(ctx, null, fe.code || REASON.BAD_RECORD_HEADER, fe.message, {
        versionId,
        recordType: body.length > 4 ? body.readUInt32LE(4) : 0,
        parentId: body.length >= 24 ? Number(body.readBigUInt64LE(16)) : 0,
        restoredSize: body.length >= 32 ? Number(body.readBigUInt64LE(24)) : 0,
        verifyMs: Date.now() - started,
      });
      return { meta };
    }
    return {
      malformed: {
        sequence: 0,
        code: fe.code || REASON.BAD_RECORD_HEADER,
        message: fe.message,
        bytes: body.length,
      },
    };
  }

  const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
  if (frameLength !== expectedLength || body.length !== frameLength) {
    const missingTrailer = body.length >= RECORD_HEADER_SIZE + header.payloadLength &&
      body.length < expectedLength;
    const reason = missingTrailer ? REASON.MISSING_TRAILER_CHECKSUM : REASON.FRAME_LENGTH_MISMATCH;
    const meta = await markCorrupt(ctx, header, reason,
      `frame length ${frameLength} / body ${body.length} does not match header expectation ${expectedLength}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  const payload = body.subarray(RECORD_HEADER_SIZE, RECORD_HEADER_SIZE + header.payloadLength);
  const trailer = body.subarray(RECORD_HEADER_SIZE + header.payloadLength, expectedLength);

  if (!header.headerCrcValid) {
    const meta = await markCorrupt(ctx, header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  // Trailing frame checksum covers header + payload.
  const storedFrameCrc = trailer.readUInt32LE(0);
  const actualFrameCrc = crc32(body.subarray(0, body.length - TRAILER_SIZE)) >>> 0;
  if (storedFrameCrc !== actualFrameCrc) {
    const meta = await markCorrupt(ctx, header, REASON.TRAILER_CRC_MISMATCH,
      `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${(actualFrameCrc >>> 0).toString(16)}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  // Payload checksum.
  const payloadCrc = crc32(payload) >>> 0;
  if (payloadCrc !== (header.payloadCrc32 >>> 0)) {
    const meta = await markCorrupt(ctx, header, REASON.PAYLOAD_CRC_MISMATCH,
      `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${payloadCrc.toString(16)}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  // Decompress (catches truncated compressed streams).
  let decoded: Buffer;
  try {
    decoded = decompressPayload(payload, header.codec);
  } catch (err) {
    const fe = err as FormatError;
    const meta = await markCorrupt(ctx, header, fe.code || REASON.COMPRESSION_FAILED, fe.message, {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  if (header.recordType === 1) {
    // FULL snapshot.
    if (decoded.length !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `declared restoredSize ${header.restoredSize} but decompressed ${decoded.length}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }
    const contentCrc = crc32(decoded) >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }
    const blob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: 0,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'readable',
      blob,
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // DELTA record: decode ops first (own structural validity).
  let ops;
  try {
    ops = decodeOps(decoded);
  } catch (err) {
    const fe = err as FormatError;
    const meta = await markCorrupt(ctx, header, fe.code || REASON.DELTA_OPS_MALFORMED, fe.message, {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  const parent = ctx.committed.get(header.parentId) ?? (await ctx.store.getVersionMeta(ctx.archiveId, header.parentId));
  if (!parent) {
    const meta = await markCorrupt(ctx, header, REASON.PARENT_NOT_FOUND,
      `delta references parent version ${header.parentId} which is absent from the archive`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  if (parent.status !== 'readable') {
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: header.parentId,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'blocked',
      reason: REASON.PARENT_UNREADABLE,
      message: `cannot restore delta because parent version ${parent.versionId} is ${parent.status}${parent.reason ? ` (${parent.reason})` : ''}`,
      blockedBy: { versionId: parent.versionId, reason: parent.reason ?? parent.status },
      opsCount: ops.length,
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // Validate the delta by applying it to the parent's restored model. The
  // model is buffer/file-backed and its splices never mutate shared backing
  // buffers; a 192 MiB ancestor insert stays on its spool file.
  try {
    const candidate = await buildRestoredModel(ctx.store, ctx.archiveId, parent);
    candidate.applyOps(ops);
    if (candidate.size !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${candidate.size} bytes but header declares ${header.restoredSize}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
      return { meta };
    }
    const contentCrc = (await candidate.crc32()) >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${header.contentCrc32.toString(16)}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
      return { meta };
    }
  } catch (err) {
    const fe = err as FormatError;
    const code = fe.code === REASON.DELTA_APPLY_FAILED ? REASON.DELTA_APPLY_FAILED : REASON.DELTA_APPLY_FAILED;
    const meta = await markCorrupt(ctx, header, code, `delta application failed: ${(err as Error).message}`, {
      opsCount: ops.length,
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  const blob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: header.parentId,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: header.payloadCrc32,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    blob,
    opsCount: ops.length,
    createdAt: Date.now(),
    verifyMs: Date.now() - started,
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  return { meta };
}

type DecodeResult =
  | { kind: 'full'; decodedSize: number; contentCrc: number; rootSpool?: string }
  | { kind: 'delta'; ops: ModelOp[] };

/**
 * Consume the decoded side of a large frame: stream CRC/size for FULL records
 * (spooling a huge DEFLATE root) or parse the ops stream with large data
 * routed to spool files for DELTA records.
 */
async function consumeLargeDecoded(
  decoder: Writable & AsyncIterable<Buffer>,
  header: RecordHeaderFields,
  ctx: ProcessContext,
  spoolRefs: Array<{ opIndex: number; file: string; dataLength: number }>,
  committedSpools: string[],
): Promise<DecodeResult> {
  if (header.recordType === RECORD_TYPE_FULL) {
    const hasher = new Crc32Hasher();
    let size = 0;
    const spoolLarge = header.codec === CODEC_DEFLATE_RAW && header.restoredSize > LARGE_ROOT_SPOOL_LIMIT;
    let sink: FileSink | null = null;
    for await (const chunk of decoder) {
      size += chunk.length;
      hasher.update(chunk);
      if (spoolLarge) {
        if (!sink) sink = await ctx.store.createFileSink(ctx.archiveId, ctx.store.rootSpoolRelPath(header.versionId));
        await sink.write(chunk);
      }
    }
    if (sink) {
      const rel = await sink.commit();
      committedSpools.push(ctx.store.archiveAbsPath(ctx.archiveId, rel));
      return { kind: 'full', decodedSize: size, contentCrc: hasher.digest() >>> 0, rootSpool: rel };
    }
    return { kind: 'full', decodedSize: size, contentCrc: hasher.digest() >>> 0 };
  }

  const handler: LargeOpHandler = {
    async begin(opIndex, dataLength): Promise<LargeSink> {
      const rel = ctx.store.spoolRelPath(header.versionId, opIndex);
      const sink = await ctx.store.createFileSink(ctx.archiveId, rel);
      return {
        write: (c: Buffer) => sink.write(c),
        close: async () => {
          const committedRel = await sink.commit();
          const abs = ctx.store.archiveAbsPath(ctx.archiveId, committedRel);
          committedSpools.push(abs);
          spoolRefs.push({ opIndex, file: committedRel, dataLength });
          return { file: abs, start: 0, len: dataLength };
        },
      };
    },
  };
  const ops = await parseOpsByteStream(decoder as AsyncIterable<Buffer>, handler);
  return { kind: 'delta', ops };
}

const LARGE_ROOT_SPOOL_LIMIT = 16 * 1024 * 1024;

/**
 * Streaming counterpart of `processRecord` for frames larger than
 * LARGE_FRAME_THRESHOLD. The 56-byte header is already read; the remaining
 * `frameLength - 56` bytes (payload + 4-byte trailer) are pumped in 1 MiB
 * chunks through incremental CRCs, a blob temp sink and (for compressed
 * records) a streaming inflate / ops parser. Peak service memory stays bounded
 * even for a 192 MiB single INSERT.
 */
async function processLargeRecord(
  ctx: ProcessContext,
  stream: Readable,
  headerBuf: Buffer,
  frameLength: number,
  report: IngestReport,
): Promise<LargeOutcome> {
  const started = Date.now();
  const now = (): number => Date.now() - started;

  let header: RecordHeaderFields & { headerCrcValid: boolean };
  try {
    header = parseRecordHeader(headerBuf);
  } catch (err) {
    await drainFrameBytes(stream, frameLength - RECORD_HEADER_SIZE);
    const fe = err as FormatError;
    const versionId = peekVersionId(headerBuf);
    if (versionId !== undefined) {
      const meta = await markCorrupt(ctx, null, fe.code || REASON.BAD_RECORD_HEADER, fe.message, {
        versionId,
        recordType: headerBuf.length > 4 ? headerBuf.readUInt32LE(4) : 0,
        parentId: headerBuf.length >= 24 ? Number(headerBuf.readBigUInt64LE(16)) : 0,
        restoredSize: headerBuf.length >= 32 ? Number(headerBuf.readBigUInt64LE(24)) : 0,
        verifyMs: now(),
      });
      return { meta };
    }
    return {
      malformed: { sequence: 0, code: fe.code || REASON.BAD_RECORD_HEADER, message: fe.message, bytes: headerBuf.length },
    };
  }

  const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
  if (frameLength !== expectedLength) {
    await drainFrameBytes(stream, frameLength - RECORD_HEADER_SIZE);
    const meta = await markCorrupt(ctx, header, REASON.FRAME_LENGTH_MISMATCH,
      `frame length ${frameLength} / header expectation ${expectedLength}`,
      { verifyMs: now() });
    return { meta };
  }

  if (!header.headerCrcValid) {
    await drainFrameBytes(stream, header.payloadLength + TRAILER_SIZE);
    const meta = await markCorrupt(ctx, header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', { verifyMs: now() });
    return { meta };
  }

  const frameHasher = new Crc32Hasher();
  frameHasher.update(headerBuf);
  const payloadHasher = new Crc32Hasher();

  const blobSink: FileSink = await ctx.store.createBlobSink(ctx.archiveId, header.versionId);
  const committedSpools: string[] = [];
  const spoolRefs: Array<{ opIndex: number; file: string; dataLength: number }> = [];

  const discardArtifacts = async (): Promise<void> => {
    await blobSink.discard().catch(() => undefined);
    for (const p of committedSpools) {
      await fsp.rm(p, { force: true }).catch(() => undefined);
    }
  };

  const needsDecoder = header.recordType === RECORD_TYPE_DELTA || header.codec === CODEC_DEFLATE_RAW;
  let decoder: (Writable & AsyncIterable<Buffer>) | null = null;
  let decodePromise: Promise<DecodeResult> | null = null;
  if (needsDecoder) {
    decoder = header.codec === CODEC_DEFLATE_RAW ? zlib.createInflateRaw() : new PassThrough();
    decodePromise = consumeLargeDecoded(decoder, header, ctx, spoolRefs, committedSpools);
    // The pump may bail before this promise is awaited (stream error); keep the
    // rejection handled so it cannot crash the process.
    decodePromise.catch(() => undefined);
  }

  let received = 0;
  let streamError: unknown = null;
  try {
    while (received < header.payloadLength) {
      const want = Math.min(IO_CHUNK, header.payloadLength - received);
      const chunk = await readOneChunk(stream, want);
      if (chunk === null) break;
      received += chunk.length;
      report.receivedBytes += chunk.length;
      frameHasher.update(chunk);
      payloadHasher.update(chunk);
      await blobSink.write(chunk);
      if (decoder && !decoder.write(chunk)) {
        await waitDrain(decoder);
      }
    }
  } catch (err) {
    streamError = err;
  }
  if (decoder) decoder.end();

  if (streamError) {
    await discardArtifacts();
    throw streamError;
  }

  if (received < header.payloadLength) {
    await discardArtifacts();
    const meta = await markCorrupt(
      ctx, header, REASON.RECORD_TRUNCATED,
      `record frame ended mid-stream (${received}/${header.payloadLength} payload bytes received)`,
      { verifyMs: now() },
    );
    return { meta, truncated: true };
  }

  const trailerRead = await readExact(stream, TRAILER_SIZE);
  report.receivedBytes += trailerRead.buf.length;
  if (trailerRead.eof || trailerRead.buf.length < TRAILER_SIZE) {
    await discardArtifacts();
    const meta = await markCorrupt(ctx, header, REASON.RECORD_TRUNCATED, 'record frame trailer ended mid-stream', { verifyMs: now() });
    return { meta, truncated: true };
  }
  const trailer = trailerRead.buf;

  // Trailing frame checksum covers header + payload.
  const storedFrameCrc = trailer.readUInt32LE(0);
  const actualFrameCrc = frameHasher.digest() >>> 0;
  if (storedFrameCrc !== actualFrameCrc) {
    await discardArtifacts();
    const meta = await markCorrupt(ctx, header, REASON.TRAILER_CRC_MISMATCH,
      `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${actualFrameCrc.toString(16)}`,
      { verifyMs: now() });
    return { meta };
  }

  const payloadCrc = payloadHasher.digest() >>> 0;
  if (payloadCrc !== (header.payloadCrc32 >>> 0)) {
    await discardArtifacts();
    const meta = await markCorrupt(ctx, header, REASON.PAYLOAD_CRC_MISMATCH,
      `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${payloadCrc.toString(16)}`,
      { verifyMs: now() });
    return { meta };
  }

  let decoded: DecodeResult;
  try {
    decoded = decodePromise
      ? await decodePromise
      : { kind: 'full' as const, decodedSize: received, contentCrc: payloadCrc };
  } catch (err) {
    await discardArtifacts();
    const fe = err as FormatError;
    const code = fe?.code || REASON.COMPRESSION_FAILED;
    const meta = await markCorrupt(ctx, header, code, fe?.message ?? String(err), { verifyMs: now() });
    return { meta };
  }

  if (header.recordType === RECORD_TYPE_FULL) {
    if (decoded.kind !== 'full') throw new Error('internal error: FULL record produced delta decode result');
    if (decoded.decodedSize !== header.restoredSize) {
      await discardArtifacts();
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `declared restoredSize ${header.restoredSize} but decompressed ${decoded.decodedSize}`,
        { verifyMs: now() });
      return { meta };
    }
    const contentCrc = decoded.contentCrc >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      await discardArtifacts();
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
        { verifyMs: now() });
      return { meta };
    }
    const blob = await blobSink.commit();
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: 0,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'readable',
      blob,
      ...(decoded.rootSpool ? { rootSpool: decoded.rootSpool } : {}),
      createdAt: Date.now(),
      verifyMs: now(),
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // DELTA record.
  if (decoded.kind !== 'delta') throw new Error('internal error: DELTA record produced full decode result');
  const ops = decoded.ops;

  const parent = ctx.committed.get(header.parentId) ?? (await ctx.store.getVersionMeta(ctx.archiveId, header.parentId));
  if (!parent) {
    await discardArtifacts();
    const meta = await markCorrupt(ctx, header, REASON.PARENT_NOT_FOUND,
      `delta references parent version ${header.parentId} which is absent from the archive`,
      { opsCount: ops.length, verifyMs: now() });
    return { meta };
  }

  if (parent.status !== 'readable') {
    await discardArtifacts();
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: header.parentId,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'blocked',
      reason: REASON.PARENT_UNREADABLE,
      message: `cannot restore delta because parent version ${parent.versionId} is ${parent.status}${parent.reason ? ` (${parent.reason})` : ''}`,
      blockedBy: { versionId: parent.versionId, reason: parent.reason ?? parent.status },
      opsCount: ops.length,
      createdAt: Date.now(),
      verifyMs: now(),
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  try {
    const candidate = await buildRestoredModel(ctx.store, ctx.archiveId, parent);
    candidate.applyOps(ops);
    if (candidate.size !== header.restoredSize) {
      await discardArtifacts();
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${candidate.size} bytes but header declares ${header.restoredSize}`,
        { opsCount: ops.length, verifyMs: now() });
      return { meta };
    }
    const contentCrc = await candidate.crc32();
    if ((contentCrc >>> 0) !== (header.contentCrc32 >>> 0)) {
      await discardArtifacts();
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${(contentCrc >>> 0).toString(16)}`,
        { opsCount: ops.length, verifyMs: now() });
      return { meta };
    }
  } catch (err) {
    await discardArtifacts();
    const meta = await markCorrupt(ctx, header, REASON.DELTA_APPLY_FAILED,
      `delta application failed: ${(err as Error).message}`,
      { opsCount: ops.length, verifyMs: now() });
    return { meta };
  }

  const blob = await blobSink.commit();
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: header.parentId,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: header.payloadCrc32,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    blob,
    opsCount: ops.length,
    ...(spoolRefs.length > 0 ? { largeOps: spoolRefs } : {}),
    createdAt: Date.now(),
    verifyMs: now(),
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  rememberModelOps(ctx.archiveId, header.versionId, ops);
  return { meta };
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

  const commitCounts = (): IngestSummary => {
    const summaries = report.records;
    return {
      receivedBytes: report.receivedBytes,
      recordCount: summaries.length,
      readable: summaries.filter((r) => r.status === 'readable').length,
      corrupt: summaries.filter((r) => r.status === 'corrupt').length,
      blocked: summaries.filter((r) => r.status === 'blocked').length,
      malformed: report.malformed.length,
      finishedAt: Date.now(),
    };
  };

  // ---- Archive header ----
  const fixed = await readExact(stream, ARCHIVE_HEADER_FIXED_SIZE);
  report.receivedBytes += fixed.buf.length;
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
  const labelResult = await readExact(stream, parsedHeader.labelLength);
  report.receivedBytes += labelResult.buf.length;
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
  const ctx: ProcessContext = { archiveId, store, committed };

  // ---- Records ----
  let sequence = 0;
  for (;;) {
    const prefix = await readExact(stream, FRAME_PREFIX_SIZE);
    report.receivedBytes += prefix.buf.length;
    if (prefix.eof && prefix.buf.length === 0) break; // clean end of archive
    if (prefix.eof || prefix.buf.length < FRAME_PREFIX_SIZE) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_PREFIX_TRUNCATED,
        message: 'frame length prefix truncated by end of stream',
        bytes: prefix.buf.length,
      });
      break;
    }
    const frameLength = prefix.buf.readUInt32LE(0);
    if (frameLength < RECORD_HEADER_SIZE + TRAILER_SIZE || frameLength > MAX_FRAME_LENGTH) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_LENGTH_MISMATCH,
        message: `implausible frameLength ${frameLength}`,
      });
      break; // cannot resynchronize a length-framed stream
    }

    sequence += 1;

    // Read the fixed 56-byte record header first. Routing then considers both
    // the wire frame length and the declared restored size, so a 192 MiB
    // insert of highly compressible data (small compressed frame) still takes
    // the bounded streaming path.
    const headerRead = await readExact(stream, RECORD_HEADER_SIZE);
    report.receivedBytes += headerRead.buf.length;
    if (headerRead.eof || headerRead.buf.length < RECORD_HEADER_SIZE) {
      const partial = headerRead.buf;
      const vid = peekVersionId(partial);
      if (vid !== undefined && !committed.has(vid)) {
        const meta = await markCorrupt(ctx, null, REASON.RECORD_TRUNCATED,
          `record header ended mid-stream (${partial.length}/${RECORD_HEADER_SIZE} header bytes)`,
          { versionId: vid, verifyMs: 0 });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({
          sequence,
          code: REASON.RECORD_TRUNCATED,
          message: 'record header truncated by end of stream',
          bytes: partial.length,
          versionId: vid,
        });
      }
      break;
    }
    const headerBuf = headerRead.buf;
    let declaredSize = 0;
    try {
      declaredSize = parseRecordHeader(headerBuf).restoredSize;
    } catch {
      // An unparseable header is classified by processLargeRecord/processRecord.
    }

    if (frameLength > LARGE_FRAME_THRESHOLD || declaredSize > LARGE_DECLARED_SIZE) {
      const largeOutcome = await processLargeRecord(ctx, stream, headerBuf, frameLength, report);
      if (largeOutcome.meta) {
        report.records.push(toSummary(largeOutcome.meta));
      } else if (largeOutcome.malformed) {
        report.malformed.push({ ...largeOutcome.malformed, sequence });
      }
      if (largeOutcome.truncated) break;
      continue;
    }

    // Small frame: consume the remainder and use the proven whole-body path.
    const restLength = frameLength - RECORD_HEADER_SIZE;
    const restResult = await readExact(stream, restLength);
    report.receivedBytes += restResult.buf.length;

    if (restResult.eof || restResult.buf.length < restLength) {
      // Outer frame never completed: if its header is present we can still
      // record the version as corrupt (upload interrupted mid-record).
      const partial = Buffer.concat([headerBuf, restResult.buf]);
      const vid = peekVersionId(partial);
      if (vid !== undefined && !committed.has(vid)) {
        const h = safeHeader(partial);
        const meta = await markCorrupt(ctx, h, REASON.RECORD_TRUNCATED,
          `record frame ended mid-stream (${partial.length}/${frameLength} body bytes received)`,
          { verifyMs: 0 });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({
          sequence,
          code: REASON.RECORD_TRUNCATED,
          message: 'record frame truncated by end of stream',
          bytes: partial.length,
          versionId: vid,
        });
      }
      break;
    }

    const body = Buffer.concat([headerBuf, restResult.buf]);
    const outcome = await processRecord(ctx, body, frameLength);
    if ('malformed' in outcome) {
      report.malformed.push({ ...outcome.malformed, sequence });
    } else {
      report.records.push(toSummary(outcome.meta));
    }
  }

  report.ok = !report.fatal;
  report.summary = commitCounts();
  const archiveMeta = await store.readArchiveMeta(archiveId);
  await store.upsertArchiveMeta(archiveId, {
    label: input.label ?? archiveMeta?.label,
    uploads: (archiveMeta?.uploads ?? 0) + 1,
    lastUploadAt: Date.now(),
    lastReport: report.summary,
  });
  return report;
}

function safeHeader(body: Buffer): RecordHeaderFields | null {
  try {
    return parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
  } catch {
    return null;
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
