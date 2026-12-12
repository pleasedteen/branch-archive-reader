/**
 * Shared record verification core.
 *
 * Both entry points — streaming HTTP ingestion (`ingest.ts`) and offline file
 * inspection (`cli.ts inspect`) — walk and classify every record through the
 * exact same logic here, so their per-version verdicts can never drift. A
 * version is one of:
 *
 *   readable — the frame is complete and every check / restoration passes;
 *   corrupt  — the record itself is locatable but invalid (or cut mid-frame);
 *   blocked  — the record is valid but an ancestor version is not readable.
 *
 * Payloads never have to be resident: the walker hashes them through a
 * {@link ByteSource}, RAW FULL snapshots verify straight from the byte source,
 * and restored content may live in file-backed segments (see delta.ts).
 */
import type { Readable } from 'node:stream';
import { Crc32Hasher } from './crc';
import {
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_SIZE,
  REASON,
  TRAILER_SIZE,
  decompressPayload,
  parseRecordHeader,
  FormatError,
  type RecordHeaderFields,
} from './format';
import { decodeOps, SegmentedContent, type FileRangeReader } from './delta';
import type { VersionMeta } from './store';

// ---------------------------------------------------------------------------
// Byte sources
// ---------------------------------------------------------------------------

/**
 * Sequential byte source shared by the stream ingester and the file inspector.
 * `read(n)` returns up to n bytes; `eof` is true when the source ended before
 * the request could be fully satisfied.
 */
export interface ByteSource {
  read(n: number): Promise<{ buf: Buffer; eof: boolean }>;
  /** Total bytes delivered through read() since construction. */
  readonly bytesRead: number;
}

/**
 * Paused/flowing hybrid adapter with a persistent pump. Listeners stay attached
 * for the whole lifetime (an 'end' emitted while no one is awaiting a read must
 * not be lost), and backpressure pauses the source while the internal queue is
 * above the high-water mark so a 256 MiB upload cannot buffer in memory.
 */
export class StreamByteSource implements ByteSource {
  private readonly queue: Buffer[] = [];
  private buffered = 0;
  private ended = false;
  private failed: Error | null = null;
  private waiters: Array<() => void> = [];
  private readonly highWater: number;
  private readonly lowWater: number;
  private readTotal = 0;

  get bytesRead(): number { return this.readTotal; }

  constructor(
    private readonly stream: Readable,
    highWater = 4 * 1024 * 1024,
  ) {
    this.highWater = highWater;
    this.lowWater = highWater >>> 1;
    stream.on('data', (chunk: Buffer) => {
      this.queue.push(chunk);
      this.buffered += chunk.length;
      if (this.buffered >= this.highWater) stream.pause();
      this.wake();
    });
    const softEof = (): void => {
      // An aborted/closed socket still leaves every already-received byte
      // valid: surface it as EOF so the frame walker classifies the partial
      // record instead of failing the whole ingestion.
      this.ended = true;
      this.wake();
    };
    stream.on('end', softEof);
    stream.on('close', softEof);
    stream.on('error', (err: Error) => {
      // 'aborted' (client disconnect) is expected mid-upload; any buffered
      // bytes must be processed first. Other errors only fail reads once the
      // queue is drained.
      if ((err as { code?: string }).code === 'ABORT_ERR' || err.message === 'aborted') {
        softEof();
        return;
      }
      this.failed = err;
      this.wake();
    });
  }

  private wake(): void {
    const pending = this.waiters;
    this.waiters = [];
    for (const fn of pending) fn();
  }

  private pump(): void {
    if (!this.ended && !this.failed && this.buffered < this.lowWater && this.stream.isPaused()) {
      this.stream.resume();
    }
  }

  async read(n: number): Promise<{ buf: Buffer; eof: boolean }> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    while (this.buffered < n && !this.ended && !this.failed) {
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
    // Drain every received byte before surfacing a terminal error.
    if (this.buffered === 0) {
      if (this.failed) throw this.failed;
      if (this.ended) return { buf: Buffer.alloc(0), eof: true };
    }

    const take = Math.min(n, this.buffered);
    const head = this.queue[0];
    let buf: Buffer;
    if (head.length >= take) {
      buf = head.subarray(0, take);
      if (head.length === take) this.queue.shift();
      else this.queue[0] = head.subarray(take);
    } else {
      const parts: Buffer[] = [];
      let need = take;
      while (need > 0) {
        const c = this.queue[0];
        if (c.length <= need) {
          parts.push(c);
          need -= c.length;
          this.queue.shift();
        } else {
          parts.push(c.subarray(0, need));
          this.queue[0] = c.subarray(need);
          need = 0;
        }
      }
      buf = Buffer.concat(parts, take);
    }
    this.buffered -= take;
    this.readTotal += take;
    const eof = (this.ended || this.failed !== null) && take < n;
    this.pump();
    return { buf, eof };
  }
}

// ---------------------------------------------------------------------------
// Payload access
// ---------------------------------------------------------------------------

/**
 * A payload that can be hashed / read in bounded chunks without materializing
 * the whole thing. Ingestion implements this over a spooled tmp file; offline
 * inspect implements it over a region of the archive file.
 */
export interface PayloadSource {
  readonly length: number;
  /** CRC-32 over the whole payload, computed chunk by chunk. */
  crc32(): Promise<number>;
  /** Read exactly `length` bytes at payload-relative `position`. */
  read(position: number, length: number): Promise<Buffer>;
  /** Materialize the payload (only used for small delta payloads). */
  all(): Promise<Buffer>;
}

export class BufferPayloadSource implements PayloadSource {
  constructor(private readonly buf: Buffer) {}
  get length(): number { return this.buf.length; }
  async crc32(): Promise<number> {
    return new Crc32Hasher().update(this.buf).digest() >>> 0;
  }
  async read(position: number, length: number): Promise<Buffer> {
    return this.buf.subarray(position, position + length);
  }
  async all(): Promise<Buffer> { return this.buf; }
}

// ---------------------------------------------------------------------------
// Verification backend (implemented by the service Store path and by inspect)
// ---------------------------------------------------------------------------

export interface RestoreBackend {
  /** Look up a version's current verdict (null when absent). */
  getVersion(versionId: number): Promise<VersionMeta | null>;
  /** Restore a readable version's segmented content plus a file reader. */
  restore(meta: VersionMeta): Promise<{ content: SegmentedContent; reader: FileRangeReader | null }>;
  /** Open a reader for a file-backed segment id. */
  openReader(fileId: string): Promise<FileRangeReader>;
}

export interface VerifyServices {
  archiveId: string;
  backend: RestoreBackend;
  now?: () => number;
}

export type VerifyResult =
  | { kind: 'meta'; meta: VersionMeta }
  | { kind: 'malformed'; code: string; message: string; bytes?: number; versionId?: number };

function baseMeta(services: VerifyServices, h: RecordHeaderFields, extra?: Partial<VersionMeta>): VersionMeta {
  const now = services.now ? services.now() : Date.now();
  return {
    archiveId: services.archiveId,
    versionId: h.versionId,
    recordType: h.recordType,
    parentId: h.parentId,
    restoredSize: h.restoredSize,
    codec: h.codec,
    payloadLength: h.payloadLength,
    payloadCrc32: h.payloadCrc32,
    contentCrc32: h.contentCrc32,
    status: 'corrupt',
    createdAt: now,
    ...extra,
  };
}

function corrupt(
  services: VerifyServices,
  h: RecordHeaderFields,
  reason: string,
  message: string,
  extra?: Partial<VersionMeta>,
): VerifyResult {
  return { kind: 'meta', meta: baseMeta(services, h, { status: 'corrupt', reason, message, ...extra }) };
}

/**
 * Classify a frame whose fixed header could not be parsed. When a versionId
 * can still be recovered from the raw bytes the version is recorded as
 * corrupt/BAD_RECORD_HEADER; otherwise it is an un-attributable malformed frame.
 */
export function classifyBadHeader(
  services: VerifyServices,
  rawHeader: Buffer,
  headerError: { code: string; message: string },
): VerifyResult {
  const vid = peekVersionId(rawHeader);
  if (vid === undefined) {
    return {
      kind: 'malformed',
      code: headerError.code || REASON.BAD_RECORD_HEADER,
      message: headerError.message,
      bytes: rawHeader.length,
    };
  }
  const meta: VersionMeta = {
    archiveId: services.archiveId,
    versionId: vid,
    recordType: rawHeader.length > 4 ? rawHeader.readUInt32LE(4) : 0,
    parentId: rawHeader.length >= 24 ? Number(rawHeader.readBigUInt64LE(16)) : 0,
    restoredSize: rawHeader.length >= 32 ? Number(rawHeader.readBigUInt64LE(24)) : 0,
    codec: rawHeader.length >= 36 ? rawHeader.readUInt32LE(32) : 0,
    payloadLength: rawHeader.length >= 40 ? rawHeader.readUInt32LE(36) : 0,
    payloadCrc32: rawHeader.length >= 44 ? rawHeader.readUInt32LE(40) : 0,
    contentCrc32: rawHeader.length >= 48 ? rawHeader.readUInt32LE(44) : 0,
    status: 'corrupt',
    reason: headerError.code || REASON.BAD_RECORD_HEADER,
    message: headerError.message,
    createdAt: services.now ? services.now() : Date.now(),
  };
  return { kind: 'meta', meta };
}

/**
 * Verify one complete frame body. `frameCrcOk` / `payloadCrc` are supplied by
 * the frame walker, which computes them while streaming so no 256 MiB buffer
 * is ever assembled.
 */
export async function verifyRecord(args: {
  services: VerifyServices;
  header: RecordHeaderFields & { headerCrcValid: boolean };
  frameLength: number;
  bodyLength: number;
  frameCrcOk: boolean;
  payloadCrc: number;
  payload: PayloadSource;
}): Promise<VerifyResult> {
  const { services, header: h, frameLength, bodyLength, frameCrcOk, payloadCrc, payload } = args;
  const started = services.now ? services.now() : Date.now();
  const elapsed = (): number => (services.now ? services.now() : Date.now()) - started;

  const expectedLength = RECORD_HEADER_SIZE + h.payloadLength + TRAILER_SIZE;
  if (frameLength !== expectedLength || bodyLength !== frameLength) {
    const missingTrailer = bodyLength >= RECORD_HEADER_SIZE + h.payloadLength && bodyLength < expectedLength;
    return corrupt(services, h,
      missingTrailer ? REASON.MISSING_TRAILER_CHECKSUM : REASON.FRAME_LENGTH_MISMATCH,
      `frame length ${frameLength} / body ${bodyLength} does not match header expectation ${expectedLength}`,
      { verifyMs: elapsed() });
  }

  if (!h.headerCrcValid) {
    return corrupt(services, h, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', { verifyMs: elapsed() });
  }
  if (!frameCrcOk) {
    return corrupt(services, h, REASON.TRAILER_CRC_MISMATCH, 'trailing frame checksum mismatch', { verifyMs: elapsed() });
  }
  if (payloadCrc !== (h.payloadCrc32 >>> 0)) {
    return corrupt(services, h, REASON.PAYLOAD_CRC_MISMATCH,
      `payload CRC 0x${(h.payloadCrc32 >>> 0).toString(16)} != computed 0x${payloadCrc.toString(16)}`,
      { verifyMs: elapsed() });
  }

  // ----- FULL snapshot -----------------------------------------------------
  if (h.recordType === 1) {
    if (h.codec === 0 /* RAW */) {
      // Payload bytes ARE the restored content; no decompression buffer.
      if (payload.length !== h.restoredSize) {
        return corrupt(services, h, REASON.RESTORED_SIZE_MISMATCH,
          `declared restoredSize ${h.restoredSize} but payload is ${payload.length}`, { verifyMs: elapsed() });
      }
      if (payloadCrc !== (h.contentCrc32 >>> 0)) {
        return corrupt(services, h, REASON.CONTENT_CRC_MISMATCH,
          `content CRC 0x${(h.contentCrc32 >>> 0).toString(16)} != payload CRC 0x${payloadCrc.toString(16)}`,
          { verifyMs: elapsed() });
      }
      return { kind: 'meta', meta: baseMeta(services, h, { status: 'readable', verifyMs: elapsed() }) };
    }

    let decoded: Buffer;
    try {
      decoded = decompressPayload(await payload.all(), h.codec);
    } catch (err) {
      const fe = err as FormatError;
      return corrupt(services, h, fe.code || REASON.COMPRESSION_FAILED, fe.message, { verifyMs: elapsed() });
    }
    if (decoded.length !== h.restoredSize) {
      return corrupt(services, h, REASON.RESTORED_SIZE_MISMATCH,
        `declared restoredSize ${h.restoredSize} but decompressed ${decoded.length}`, { verifyMs: elapsed() });
    }
    const contentCrc = new Crc32Hasher().update(decoded).digest() >>> 0;
    if (contentCrc !== (h.contentCrc32 >>> 0)) {
      return corrupt(services, h, REASON.CONTENT_CRC_MISMATCH,
        `content CRC 0x${(h.contentCrc32 >>> 0).toString(16)} != computed 0x${contentCrc.toString(16)}`,
        { verifyMs: elapsed() });
    }
    return { kind: 'meta', meta: baseMeta(services, h, { status: 'readable', verifyMs: elapsed() }) };
  }

  // ----- DELTA -------------------------------------------------------------
  let decoded: Buffer;
  try {
    decoded = decompressPayload(await payload.all(), h.codec);
  } catch (err) {
    const fe = err as FormatError;
    return corrupt(services, h, fe.code || REASON.COMPRESSION_FAILED, fe.message, { verifyMs: elapsed() });
  }

  let ops;
  try {
    ops = decodeOps(decoded);
  } catch (err) {
    const fe = err as FormatError;
    return corrupt(services, h, fe.code || REASON.DELTA_OPS_MALFORMED, fe.message, { verifyMs: elapsed() });
  }

  const parent = await services.backend.getVersion(h.parentId);
  if (!parent) {
    return corrupt(services, h, REASON.PARENT_NOT_FOUND,
      `delta references parent version ${h.parentId} which is absent from the archive`, { verifyMs: elapsed() });
  }
  if (parent.status !== 'readable') {
    return {
      kind: 'meta',
      meta: baseMeta(services, h, {
        status: 'blocked',
        reason: REASON.PARENT_UNREADABLE,
        message: `cannot restore delta because parent version ${parent.versionId} is ${parent.status}${parent.reason ? ` (${parent.reason})` : ''}`,
        blockedBy: { versionId: parent.versionId, reason: parent.reason ?? parent.status },
        opsCount: ops.length,
        verifyMs: elapsed(),
      }),
    };
  }

  try {
    const { content, reader } = await services.backend.restore(parent);
    content.applyOps(ops);
    if (content.size !== h.restoredSize) {
      return corrupt(services, h, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${content.size} bytes but header declares ${h.restoredSize}`,
        { opsCount: ops.length, verifyMs: elapsed() });
    }
    const effectiveReader = reader ?? (content.isMemoryResident() ? null : await services.backend.openReader(
      (content.segments.find((s) => s.kind === 'file') as { fileId: string } | undefined)?.fileId ?? '',
    ));
    const contentCrc = await content.crc32Async(effectiveReader);
    if (contentCrc !== (h.contentCrc32 >>> 0)) {
      return corrupt(services, h, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${(h.contentCrc32 >>> 0).toString(16)}`,
        { opsCount: ops.length, verifyMs: elapsed() });
    }
  } catch (err) {
    const fe = err as FormatError;
    return corrupt(services, h, fe.code || REASON.DELTA_APPLY_FAILED,
      `delta application failed: ${(err as Error).message}`, { opsCount: ops.length, verifyMs: elapsed() });
  }

  return {
    kind: 'meta',
    meta: baseMeta(services, h, { status: 'readable', opsCount: ops.length, verifyMs: elapsed() }),
  };
}

// ---------------------------------------------------------------------------
// Frame walking — identical framing behavior for stream ingest and file inspect
// ---------------------------------------------------------------------------

export type WalkEvent =
  | {
      kind: 'complete';
      sequence: number;
      /** Null when the fixed record header is structurally invalid. */
      header: (RecordHeaderFields & { headerCrcValid: boolean }) | null;
      headerError?: { code: string; message: string };
      /** Raw 56-byte header bytes (for versionId recovery on bad headers). */
      rawHeader: Buffer;
      frameLength: number;
      frameCrcOk: boolean;
      payloadCrc: number;
      payload: PayloadSource;
    }
  | {
      kind: 'truncated';
      sequence: number;
      frameLength: number;
      /** Body bytes that did arrive (header often present). */
      partial: Buffer;
      header: (RecordHeaderFields & { headerCrcValid: boolean }) | null;
      versionId?: number;
    }
  | {
      kind: 'malformed';
      sequence: number;
      code: string;
      message: string;
      bytes?: number;
      versionId?: number;
    };

/**
 * Sink that turns raw frame-body bytes into a PayloadSource while computing the
 * frame and payload CRCs incrementally. The streaming implementation spools to
 * a tmp file; the file implementation keeps an archive region reference.
 */
export interface FrameSink {
  /**
   * Consume one frame body. Either a complete body (header, CRC verdicts and a
   * payload source) or, when the byte source ended mid-frame, a `short` result
   * carrying the arrived bytes (usually enough to recover a versionId).
   */
  complete(frameLength: number, src: ByteSource): Promise<FrameSinkResult>;
}

export type FrameSinkResult =
  | {
      short: false;
      header: (RecordHeaderFields & { headerCrcValid: boolean }) | null;
      headerError?: { code: string; message: string };
      /** Raw 56-byte header bytes (for versionId recovery on bad headers). */
      rawHeader: Buffer;
      frameCrcOk: boolean;
      payloadCrc: number;
      payload: PayloadSource;
    }
  | { short: true; partial: Buffer };

export function peekVersionId(body: Buffer): number | undefined {
  if (body.length < RECORD_HEADER_SIZE) return undefined;
  try {
    const id = Number(body.readBigUInt64LE(8));
    return Number.isSafeInteger(id) && id > 0 ? id : undefined;
  } catch {
    return undefined;
  }
}

export function safeParseHeader(body: Buffer): (RecordHeaderFields & { headerCrcValid: boolean }) | null {
  if (body.length < RECORD_HEADER_SIZE) return null;
  try {
    return parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
  } catch {
    return null;
  }
}

/**
 * Walk length-prefixed frames. Frames are fully self-delimiting: a damaged or
 * truncated record is reported and, whenever framing still provides a boundary,
 * the walk continues, so good side branches after a short/corrupt record are
 * never lost.
 */
export async function walkFrames(src: ByteSource, sink: FrameSink, onEvent: (ev: WalkEvent) => Promise<void>): Promise<void> {
  let sequence = 0;
  for (;;) {
    const prefix = await src.read(FRAME_PREFIX_SIZE);
    if (prefix.eof && prefix.buf.length === 0) return; // clean end of archive
    if (prefix.eof || prefix.buf.length < FRAME_PREFIX_SIZE) {
      await onEvent({
        kind: 'malformed',
        sequence,
        code: REASON.FRAME_PREFIX_TRUNCATED,
        message: 'frame length prefix truncated by end of stream',
        bytes: prefix.buf.length,
      });
      return;
    }
    const frameLength = prefix.buf.readUInt32LE(0);
    if (frameLength < RECORD_HEADER_SIZE + TRAILER_SIZE || frameLength > MAX_FRAME_LENGTH) {
      await onEvent({
        kind: 'malformed',
        sequence,
        code: REASON.FRAME_LENGTH_MISMATCH,
        message: `implausible frameLength ${frameLength}`,
      });
      // An invalid length gives no trustworthy boundary to skip to.
      return;
    }

    sequence += 1;
    const outcome = await sink.complete(frameLength, src);

    if (outcome.short) {
      const header = safeParseHeader(outcome.partial);
      await onEvent({
        kind: 'truncated',
        sequence,
        frameLength,
        partial: outcome.partial,
        header,
        versionId: peekVersionId(outcome.partial),
      });
      return; // stream ended; no further frames can exist
    }

    await onEvent({
      kind: 'complete',
      sequence,
      header: outcome.header,
      headerError: outcome.headerError,
      rawHeader: outcome.rawHeader,
      frameLength,
      frameCrcOk: outcome.frameCrcOk,
      payloadCrc: outcome.payloadCrc,
      payload: outcome.payload,
    });
  }
}
