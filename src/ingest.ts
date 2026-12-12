/**
 * Streaming archive ingestion.
 *
 * The request byte stream is parsed frame by frame without buffering the whole
 * archive. Each record is fully verified (frame CRC -> payload CRC ->
 * decompression -> restored size -> content CRC -> delta parent chain) before
 * its version metadata is published. Already committed versions stay visible
 * while later records are still streaming or fail.
 */
import type { Readable } from 'node:stream';
import { crc32, Crc32Hasher } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_SIZE,
  REASON,
  TRAILER_SIZE,
  decompressPayload,
  parseArchiveHeaderFixed,
  parseRecordHeader,
  FormatError,
  type RecordHeaderFields,
} from './format';
import { restoreChain, applyDeltaPayloadStreamed } from './content';
import { FrameSpool } from './spill';
import type { Store, VersionMeta, IngestSummary } from './store';

/**
 * Frames at or above this size are streamed to a spool file instead of being
 * concatenated into one heap Buffer (a 256 MiB concat would briefly need two
 * copies, ~512 MiB RSS). Small frames stay fully in memory.
 */
const FRAME_SPOOL_THRESHOLD = 1024 * 1024;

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

/**
 * Persistent exact-byte reader for one upload stream.
 *
 * The stream stays in PAUSED mode: we only ever call `stream.read(hint)` with
 * a bounded hint, which applies real TCP/HTTP backpressure instead of letting
 * a flowing-mode socket buffer a whole upload in memory.
 *
 * Correctness relies on the documented Readable contract: when 'readable'
 * fires, the consumer must call read() until it returns null; new data later
 * re-emits 'readable'. One reader instance is reused per stream (via a
 * WeakMap) so leftover bytes survive across sequential readExact calls.
 */
class ExactReader {
  /** Bounded per-pull hint preserving socket backpressure. */
  static readonly PULL_CHUNK = 64 * 1024;

  private readonly leftovers: Buffer[] = [];
  private buffered = 0;
  private ended = false;
  private error: Error | null = null;
  /** Resolvers waiting for a 'readable'/'end'/'error' notification. */
  private waiters: Array<(err: Error | null) => void> = [];
  private attached = false;

  constructor(private readonly stream: Readable) {}

  private readonly onReadable = (): void => this.wake();
  private readonly onEnd = (): void => {
    this.ended = true;
    this.wake();
  };
  private readonly onError = (err: Error): void => {
    this.error = err;
    this.wake(err);
  };
  private readonly onClose = (): void => {
    // Some streams close without a final 'end' after an abort.
    this.ended = true;
    this.wake();
  };

  private wake(err: Error | null = null): void {
    const pending = this.waiters.splice(0);
    for (const w of pending) w(err);
  }

  private attach(): void {
    if (this.attached) return;
    this.attached = true;
    this.stream.on('readable', this.onReadable);
    this.stream.on('end', this.onEnd);
    this.stream.on('error', this.onError);
    this.stream.on('close', this.onClose);
  }

  private waitForSignal(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.waiters.push((err) => (err ? reject(err) : resolve()));
    });
  }

  /**
   * Pull currently-available data into the leftover queue. The hint is never
   * larger than what is still needed: some Readables (PassThrough,
   * Readable.from) return null for a `read(hint)` whose hint exceeds their
   * buffered byte count, whereas HTTP/socket streams honor large hints. Using
   * min(needed, cap) works correctly for both and still bounds each pull to
   * PULL_CHUNK, preserving TCP backpressure.
   */
  private pullAvailable(needed: number): boolean {
    let gotAny = false;
    const hint = Math.min(ExactReader.PULL_CHUNK, Math.max(1, needed - this.buffered));
    for (;;) {
      let chunk: Buffer | null;
      try {
        chunk = this.stream.read(hint) as Buffer | null;
      } catch (err) {
        this.error = err as Error;
        throw err;
      }
      if (chunk === null) break;
      if (chunk.length > 0) {
        this.leftovers.push(chunk);
        this.buffered += chunk.length;
        gotAny = true;
      }
      if (this.buffered >= needed) break;
    }
    return gotAny;
  }

  async read(n: number): Promise<ReadResult> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    this.attach();
    // First, consume anything already available without waiting.
    this.pullAvailable(n);
    while (this.buffered < n && !this.ended && !this.error) {
      // Nothing buffered right now: block until the stream signals progress.
      await this.waitForSignal();
      if (this.error) throw this.error;
      this.pullAvailable(n);
    }
    if (this.error) throw this.error;
    if (this.buffered < n) {
      // Short tail at EOF: hand back everything accumulated.
      const out = Buffer.concat(this.leftovers.splice(0, this.leftovers.length), this.buffered);
      this.buffered = 0;
      return { buf: out, eof: true };
    }
    const out = Buffer.allocUnsafe(n);
    let off = 0;
    while (off < n) {
      const head = this.leftovers[0];
      const take = Math.min(head.length, n - off);
      head.copy(out, off, 0, take);
      off += take;
      if (take === head.length) {
        this.leftovers.shift();
      } else {
        this.leftovers[0] = head.subarray(take);
      }
    }
    this.buffered -= n;
    // A surplus may already be sitting in the stream's internal buffer; pull
    // it into our queue so the next readExact can use it without waiting for
    // an event that will not be re-emitted.
    this.pullAvailable(this.buffered + ExactReader.PULL_CHUNK);
    return { buf: out, eof: false };
  }
}

const readers = new WeakMap<Readable, ExactReader>();

/** Read exactly n bytes from a paused-mode Readable, or the short tail at EOF. */
export function readExact(stream: Readable, n: number): Promise<ReadResult> {
  let reader = readers.get(stream);
  if (!reader) {
    reader = new ExactReader(stream);
    readers.set(stream, reader);
  }
  return reader.read(n);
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

  if (header.recordType === 1) {
    // FULL snapshot: one-shot decompression (the 256 MiB storage-limit profile
    // stays RAW; compressed FULL roots in the other profiles are small).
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

  // DELTA record: structural validity and application are verified in one
  // streaming pass, so a delta whose compressed payload expands to 192 MiB
  // never puts 192 MiB on the heap. Large inserts spill to tmp files that are
  // deleted as soon as verification finishes (only the compressed blob is
  // retained).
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
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // Restore the parent chain onto a fresh segmented content; its spill files
  // and ours are disposed on every exit path below.
  let candidate: Awaited<ReturnType<typeof restoreChain>>;
  try {
    candidate = await restoreChain(ctx.store, ctx.archiveId, parent);
  } catch (err) {
    const meta = await markCorrupt(ctx, header, REASON.DELTA_APPLY_FAILED,
      `parent restoration failed: ${(err as Error).message}`, { verifyMs: Date.now() - started });
    return { meta };
  }

  let streamed: { opsCount: number; decodedBytes: number; decodedCrc: number; spilledBytes: number };
  try {
    streamed = await applyDeltaPayloadStreamed({
      payload,
      codec: header.codec,
      parentContent: candidate,
      tmpDir: ctx.store.tmpPath(ctx.archiveId),
      label: `verify-v${header.versionId}`,
    });
  } catch (err) {
    await candidate.dispose();
    const fe = err as FormatError;
    const reason = fe.code ?? REASON.DELTA_OPS_MALFORMED;
    const meta = await markCorrupt(ctx, header, reason, fe.message || `delta stream failed: ${(err as Error).message}`, {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  try {
    if (candidate.size !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${candidate.size} bytes but header declares ${header.restoredSize}`,
        { opsCount: streamed.opsCount, verifyMs: Date.now() - started });
      return { meta };
    }
    const contentCrc = await candidate.crc32Async();
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${header.contentCrc32.toString(16)}`,
        { opsCount: streamed.opsCount, verifyMs: Date.now() - started });
      return { meta };
    }
  } catch (err) {
    const meta = await markCorrupt(ctx, header, REASON.DELTA_APPLY_FAILED,
      `delta verification failed: ${(err as Error).message}`,
      { opsCount: streamed.opsCount, verifyMs: Date.now() - started });
    return { meta };
  } finally {
    await candidate.dispose();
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
    opsCount: streamed.opsCount,
    createdAt: Date.now(),
    verifyMs: Date.now() - started,
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  return { meta };
}

// ---------------------------------------------------------------------------
// Large-frame path: spool a big record frame to disk in bounded chunks.
// ---------------------------------------------------------------------------

interface AcquiredFrame {
  /** Set for small frames (kept fully in memory). */
  body?: Buffer;
  /** Set for large frames (spooled to a tmp file). */
  spool?: FrameSpool;
  /** frameLength announced by the prefix. */
  frameLength: number;
  /** CRC-32 over header+payload (the frame body minus the 4-byte trailer). */
  frameCrc: number;
  /** CRC-32 over the payload region only. */
  payloadCrc: number;
  /** True when the stream ended before the full frame arrived. */
  truncated: boolean;
  /** Bytes actually received when truncated. */
  received: number;
}

/**
 * Read one record frame. Frames under FRAME_SPOOL_THRESHOLD are assembled in
 * memory exactly as before; larger frames are streamed to a FrameSpool while
 * the header/payload/frame CRCs are accumulated incrementally, so peak heap
 * stays bounded to one 64 KiB pull chunk regardless of frame size.
 */
async function acquireFrame(stream: Readable, frameLength: number, tmpDir: string): Promise<AcquiredFrame> {
  if (frameLength < FRAME_SPOOL_THRESHOLD) {
    const result = await readExact(stream, frameLength);
    const body = result.buf;
    if (result.eof || body.length < frameLength) {
      return { frameLength, frameCrc: 0, payloadCrc: 0, truncated: true, received: body.length, body };
    }
    const frameCrc = crc32(body.subarray(0, body.length - TRAILER_SIZE)) >>> 0;
    const header = parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
    const payloadCrc = crc32(body.subarray(RECORD_HEADER_SIZE, RECORD_HEADER_SIZE + header.payloadLength)) >>> 0;
    return { frameLength, frameCrc, payloadCrc, truncated: false, received: body.length, body };
  }

  const spool = await FrameSpool.create(tmpDir, `acq-${Date.now()}`);
  const frameHasher = new Crc32Hasher();
  let received = 0;
  let truncated = false;
  try {
    while (received < frameLength) {
      const want = Math.min(ExactReader.PULL_CHUNK, frameLength - received);
      const r = await readExact(stream, want);
      if (r.buf.length > 0) {
        await spool.append(r.buf);
        // Frame CRC covers everything except the final 4 trailer bytes.
        if (received + r.buf.length <= frameLength - TRAILER_SIZE) {
          frameHasher.update(r.buf);
        } else if (received < frameLength - TRAILER_SIZE) {
          const splitAt = frameLength - TRAILER_SIZE - received;
          frameHasher.update(r.buf.subarray(0, splitAt));
        }
        received += r.buf.length;
      }
      if (r.eof) {
        truncated = true;
        break;
      }
    }
  } catch (err) {
    await spool.dispose();
    throw err;
  }

  let payloadCrc = 0;
  if (!truncated && received >= RECORD_HEADER_SIZE) {
    const headerBuf = Buffer.allocUnsafe(RECORD_HEADER_SIZE);
    await spool.read(headerBuf, 0);
    const header = parseRecordHeader(headerBuf);
    const hasher = new Crc32Hasher();
    let pos = RECORD_HEADER_SIZE;
    const remaining = header.payloadLength;
    const block = Buffer.allocUnsafe(ExactReader.PULL_CHUNK);
    let left = remaining;
    while (left > 0) {
      const take = Math.min(block.length, left);
      const got = await spool.read(block.subarray(0, take), pos);
      if (got !== take) break;
      hasher.update(block.subarray(0, take));
      pos += take;
      left -= take;
    }
    payloadCrc = hasher.digest() >>> 0;
  }

  return {
    spool, frameLength, frameCrc: frameHasher.digest() >>> 0, payloadCrc,
    truncated, received,
  };
}

/** Read the 56-byte record header from a spooled frame. */
async function spooledHeader(spool: FrameSpool): Promise<RecordHeaderFields & { headerCrcValid: boolean }> {
  const headerBuf = Buffer.allocUnsafe(RECORD_HEADER_SIZE);
  await spool.read(headerBuf, 0);
  return parseRecordHeader(headerBuf);
}

/**
 * Verify and publish a spooled frame. Only the streamed RAW FULL case (the
 * 256 MiB storage-limit root) is fully file-backed; any other large frame is
 * read back into memory for the existing one-shot logic after its generic
 * frame checks pass.
 */
async function processSpooledRecord(
  ctx: ProcessContext,
  acquired: AcquiredFrame,
): Promise<{ meta: VersionMeta } | { malformed: MalformedRecord }> {
  const started = Date.now();
  const spool = acquired.spool!;
  let published = false;
  try {
    if (acquired.truncated || acquired.received < acquired.frameLength) {
      const partialHeader = acquired.received >= RECORD_HEADER_SIZE ? await spooledHeader(spool).catch(() => null) : null;
      const vid = partialHeader?.versionId;
      if (vid !== undefined && !ctx.committed.has(vid)) {
        const meta = await markCorrupt(ctx, partialHeader, REASON.RECORD_TRUNCATED,
          `record frame ended mid-stream (${acquired.received}/${acquired.frameLength} body bytes received)`,
          { verifyMs: 0 });
        return { meta };
      }
      return {
        malformed: {
          sequence: 0,
          code: REASON.RECORD_TRUNCATED,
          message: 'record frame truncated by end of stream',
          bytes: acquired.received,
          versionId: vid,
        },
      };
    }

    const header = await spooledHeader(spool);
    const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
    if (acquired.frameLength !== expectedLength) {
      const meta = await markCorrupt(ctx, header, REASON.FRAME_LENGTH_MISMATCH,
        `frame length ${acquired.frameLength} does not match header expectation ${expectedLength}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }

    // Trailer frame CRC (computed incrementally during acquisition).
    const trailerBuf = Buffer.allocUnsafe(TRAILER_SIZE);
    await spool.read(trailerBuf, acquired.frameLength - TRAILER_SIZE);
    const storedFrameCrc = trailerBuf.readUInt32LE(0);
    if (storedFrameCrc !== (acquired.frameCrc >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.TRAILER_CRC_MISMATCH,
        `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${(acquired.frameCrc >>> 0).toString(16)}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }
    if (!header.headerCrcValid) {
      const meta = await markCorrupt(ctx, header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', {
        verifyMs: Date.now() - started,
      });
      return { meta };
    }
    if (acquired.payloadCrc !== (header.payloadCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.PAYLOAD_CRC_MISMATCH,
        `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${acquired.payloadCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }

    // Streamed RAW FULL: verify content CRC over the spooled payload in
    // bounded blocks, then rename the spool straight onto the retained blob.
    if (header.recordType === 1 && header.codec === 0) {
      const contentHasher = new Crc32Hasher();
      let pos = RECORD_HEADER_SIZE;
      let left = header.payloadLength;
      const block = Buffer.allocUnsafe(ExactReader.PULL_CHUNK);
      while (left > 0) {
        const take = Math.min(block.length, left);
        const got = await spool.read(block.subarray(0, take), pos);
        if (got !== take) {
          const meta = await markCorrupt(ctx, header, REASON.RECORD_TRUNCATED, 'spool short read while verifying FULL', {});
          return { meta };
        }
        contentHasher.update(block.subarray(0, take));
        pos += take;
        left -= take;
      }
      if (header.payloadLength !== header.restoredSize) {
        const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
          `RAW FULL payload ${header.payloadLength} != restoredSize ${header.restoredSize}`, {});
        return { meta };
      }
      const contentCrc = contentHasher.digest() >>> 0;
      if (contentCrc !== (header.contentCrc32 >>> 0)) {
        const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
          `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`, {});
        return { meta };
      }
      const blob = await ctx.store.publishSpooledBlob(
        ctx.archiveId, header.versionId, spool, RECORD_HEADER_SIZE, header.payloadLength,
      );
      published = true;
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

    // Any other large frame: fall back to the in-memory processing path.
    const body = Buffer.allocUnsafe(acquired.frameLength);
    const got = await spool.read(body, 0);
    if (got !== acquired.frameLength) throw new Error('spool did not return the full frame body');
    return processRecord(ctx, body, acquired.frameLength);
  } finally {
    // publishSpooledBlob consumed (renamed) the spool on success; otherwise
    // remove the temporary file.
    if (!published && acquired.spool) await acquired.spool.dispose().catch(() => undefined);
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

    const acquired = await acquireFrame(stream, frameLength, store.tmpPath(archiveId));
    report.receivedBytes += acquired.received;
    sequence += 1;

    if (acquired.truncated) {
      if (acquired.spool) {
        const outcome = await processSpooledRecord(ctx, acquired);
        if ('malformed' in outcome) {
          report.malformed.push({ ...outcome.malformed, sequence });
        } else {
          report.records.push(toSummary(outcome.meta));
        }
      } else {
        // Small-frame truncation keeps the original in-memory behavior.
        const partial = acquired.body!;
        const vid = peekVersionId(partial);
        if (vid !== undefined && !committed.has(vid)) {
          const h = partial.length >= RECORD_HEADER_SIZE ? safeHeader(partial) : null;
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
      }
      break;
    }

    const outcome = acquired.spool
      ? await processSpooledRecord(ctx, acquired)
      : await processRecord(ctx, acquired.body!, frameLength);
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
