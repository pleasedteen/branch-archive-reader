/**
 * Per-record verification built on the streaming frame reader.
 *
 * The verifier implements the scanner's FrameSink contract:
 *   - small payloads are accumulated in memory (bounded by PAYLOAD_IN_MEMORY);
 *   - large payloads (the 256 MiB RAW FULL root) are streamed straight into a
 *     temp blob while a running frame-CRC and payload-CRC are computed, so the
 *     large record is never held in a resident buffer;
 *   - a damaged/short frame is classified using the scanner's resync verdict
 *     (MISSING_TRAILER_CHECKSUM vs RECORD_TRUNCATED) and any temp file is
 *     discarded.
 *
 * Verification order matches the format contract: frame trailer CRC ->
 * payload CRC -> decompression -> restored size -> content CRC -> delta
 * parent chain. Every outcome is persisted atomically before the next frame.
 */
import fssync from 'node:fs';
import { Crc32Hasher, crc32 } from './crc';
import {
  CODEC_RAW,
  RECORD_HEADER_SIZE,
  RECORD_TYPE_FULL,
  REASON,
  TRAILER_SIZE,
  decompressPayload,
  FormatError,
  type RecordHeaderFields,
} from './format';
import { decodeOps } from './delta';
import { restoreChain } from './content';
import type { FrameSink } from './scanner';
import type { Store, VersionMeta } from './store';

/** Payloads up to this size are simply accumulated in memory. */
export const PAYLOAD_IN_MEMORY = 4 * 1024 * 1024;

export interface VerifyContext {
  archiveId: string;
  store: Store;
  committed: Map<number, VersionMeta>;
  onOutcome: (meta: VersionMeta) => void;
  onMalformed: (m: { sequence: number; code: string; message: string; bytes?: number; versionId?: number }) => void;
}

interface OpenStream {
  fh: fssync.promises.FileHandle;
  tmpPath: string;
  write: (chunk: Buffer) => Promise<void>;
  bytesWritten: () => number;
}

interface ActiveFrame {
  sequence: number;
  frameLength: number;
  header: RecordHeaderFields & { headerCrcValid: boolean };
  headerBytes: Buffer;
  frameHasher: Crc32Hasher;
  payloadHasher: Crc32Hasher;
  memParts: Buffer[];
  memBytes: number;
  stream: OpenStream | null;
}

export class VerifyingSink implements FrameSink {
  constructor(private readonly ctx: VerifyContext) {}

  private frame: ActiveFrame | null = null;

  async onFrameStart(
    sequence: number,
    frameLength: number,
    header: RecordHeaderFields & { headerCrcValid: boolean },
    headerBytes: Buffer,
  ): Promise<void> {
    const frameHasher = new Crc32Hasher();
    frameHasher.update(headerBytes);
    this.frame = {
      sequence,
      frameLength,
      header,
      headerBytes,
      frameHasher,
      payloadHasher: new Crc32Hasher(),
      memParts: [],
      memBytes: 0,
      stream: null,
    };
  }

  async onPayloadChunk(chunk: Buffer): Promise<void> {
    const f = this.frame;
    if (!f) return;
    f.frameHasher.update(chunk);
    f.payloadHasher.update(chunk);

    if (!f.stream && f.memBytes + chunk.length <= PAYLOAD_IN_MEMORY && f.header.payloadLength <= PAYLOAD_IN_MEMORY) {
      f.memParts.push(chunk);
      f.memBytes += chunk.length;
      return;
    }
    // Switch (or continue) in streaming mode: spill to a temp blob.
    if (!f.stream) {
      f.stream = await this.ctx.store.openBlobStream(this.ctx.archiveId, f.header.versionId);
      for (const part of f.memParts) await f.stream.write(part);
      f.memParts = [];
    }
    await f.stream.write(chunk);
  }

  async onFrameEnd(sequence: number, trailer: Buffer): Promise<void> {
    const f = this.frame;
    this.frame = null;
    if (!f || f.sequence !== sequence) return;
    try {
      await this.verifyComplete(f, trailer);
    } finally {
      // Temporary handles are closed (committed or removed) inside helpers.
    }
  }

  async onShort(event: {
    sequence: number;
    frameLength: number;
    partialHeader: Buffer;
    header?: RecordHeaderFields & { headerCrcValid: boolean };
    reason: string;
    resynchronized: boolean;
    gapBytes: number;
    connectionAborted: boolean;
  }): Promise<void> {
    const f = this.frame;
    this.frame = null;
    if (f?.stream) {
      await f.stream.fh.close().catch(() => { /* ignore */ });
      await fssync.promises.unlink(f.stream.tmpPath).catch(() => { /* ignore */ });
    }
    const header = event.header ?? null;
    const versionId = header?.versionId ?? this.peekId(event.partialHeader);

    // A frame cut by a client disconnect is not a retained record: report it as
    // a malformed tail so the half-sent version is never exposed (404), while a
    // cleanly-ended short frame remains a published corrupt/RECORD_TRUNCATED.
    if (event.connectionAborted && !event.resynchronized) {
      this.ctx.onMalformed({
        sequence: event.sequence,
        code: REASON.RECORD_TRUNCATED,
        message: `upload connection aborted mid record (declared ${event.frameLength}); version not retained`,
        bytes: event.partialHeader.length,
        versionId,
      });
      return;
    }

    if (versionId === undefined) {
      this.ctx.onMalformed({
        sequence: event.sequence,
        code: event.reason,
        message: `short frame with no identifiable versionId (gap=${event.gapBytes})`,
        bytes: event.partialHeader.length,
      });
      return;
    }
    const meta = await this.markCorrupt(header, event.reason,
      `frame physically short (declared ${event.frameLength}); resynchronized=${event.resynchronized} gap=${event.gapBytes}`,
      { versionId });
    this.ctx.onOutcome(meta);
  }

  async onPrefixTruncated(sequence: number, bytes: number): Promise<void> {
    this.ctx.onMalformed({ sequence, code: REASON.FRAME_PREFIX_TRUNCATED, message: 'frame length prefix truncated', bytes });
  }

  async onBadPrefix(sequence: number, frameLength: number, message: string): Promise<void> {
    this.ctx.onMalformed({ sequence, code: REASON.FRAME_LENGTH_MISMATCH, message, bytes: frameLength });
  }

  async onEnd(): Promise<void> {
    /* nothing to flush */
  }

  private peekId(buf: Buffer): number | undefined {
    if (buf.length < 16) return undefined;
    try {
      const id = Number(buf.readBigUInt64LE(8));
      return Number.isSafeInteger(id) && id > 0 ? id : undefined;
    } catch {
      return undefined;
    }
  }

  private async markCorrupt(
    h: RecordHeaderFields | null,
    reason: string,
    message: string,
    extra?: Partial<VersionMeta>,
  ): Promise<VersionMeta> {
    const now = Date.now();
    const meta: VersionMeta = {
      archiveId: this.ctx.archiveId,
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
    await this.ctx.store.putVersionMeta(meta);
    if (meta.versionId > 0) this.ctx.committed.set(meta.versionId, meta);
    return meta;
  }

  private async cleanupStream(stream: OpenStream): Promise<void> {
    await stream.fh.close().catch(() => { /* ignore */ });
    await fssync.promises.unlink(stream.tmpPath).catch(() => { /* ignore */ });
  }

  private async verifyComplete(f: ActiveFrame, trailer: Buffer): Promise<void> {
    const started = Date.now();
    const header = f.header;

    // Header self-CRC.
    if (!header.headerCrcValid) {
      if (f.stream) await this.cleanupStream(f.stream);
      const meta = await this.markCorrupt(header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    // Frame length sanity (prefix vs header declaration).
    const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
    if (f.frameLength !== expectedLength) {
      if (f.stream) await this.cleanupStream(f.stream);
      const meta = await this.markCorrupt(header, REASON.FRAME_LENGTH_MISMATCH,
        `frame length ${f.frameLength} does not match header expectation ${expectedLength}`, { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    // Trailer frame CRC (covers header + payload).
    const storedFrameCrc = trailer.readUInt32LE(0) >>> 0;
    const actualFrameCrc = f.frameHasher.digest() >>> 0;
    if (storedFrameCrc !== actualFrameCrc) {
      if (f.stream) await this.cleanupStream(f.stream);
      const meta = await this.markCorrupt(header, REASON.TRAILER_CRC_MISMATCH,
        `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${actualFrameCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    // Payload CRC.
    const actualPayloadCrc = f.payloadHasher.digest() >>> 0;
    if (actualPayloadCrc !== (header.payloadCrc32 >>> 0)) {
      if (f.stream) await this.cleanupStream(f.stream);
      const meta = await this.markCorrupt(header, REASON.PAYLOAD_CRC_MISMATCH,
        `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${actualPayloadCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    const payloadLength = f.stream ? f.stream.bytesWritten() : f.memBytes;

    // Large RAW FULL: verify size + content CRC by windowed reads over the
    // streamed temp file, then publish it as the blob without reloading.
    if (f.stream && header.recordType === RECORD_TYPE_FULL && header.codec === CODEC_RAW) {
      await this.verifyStreamedRawFull(f, payloadLength, started);
      return;
    }

    // In-memory path: assemble payload (small frames only).
    const payload = f.memParts.length === 1 ? f.memParts[0] : Buffer.concat(f.memParts, f.memBytes);
    if (f.stream) {
      // A streamed non-RAW/large record: finish the temp file and read it back
      // once for decompression (compressed FULLs are compact in this profile).
      await f.stream.fh.sync();
      await f.stream.fh.close();
      const disk = await fssync.promises.readFile(f.stream.tmpPath);
      await fssync.promises.unlink(f.stream.tmpPath).catch(() => { /* ignore */ });
      await this.verifyDecoded(header, disk, payloadLength, started);
      return;
    }
    await this.verifyDecoded(header, payload, payloadLength, started);
  }

  private async verifyStreamedRawFull(f: ActiveFrame, payloadLength: number, started: number): Promise<void> {
    const header = f.header;
    const stream = f.stream!;
    if (payloadLength !== header.payloadLength) {
      await this.cleanupStream(stream);
      const meta = await this.markCorrupt(header, REASON.FRAME_LENGTH_MISMATCH,
        `streamed payload ${payloadLength} != declared ${header.payloadLength}`, { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }
    if (payloadLength !== header.restoredSize) {
      await this.cleanupStream(stream);
      const meta = await this.markCorrupt(header, REASON.RESTORED_SIZE_MISMATCH,
        `declared restoredSize ${header.restoredSize} but RAW payload is ${payloadLength}`,
        { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }
    // Windowed content CRC straight from the temp file handle.
    const stat = await stream.fh.stat();
    const contentCrc = await this.windowedCrcFile(stream.fh, stat.size);
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      await this.cleanupStream(stream);
      const meta = await this.markCorrupt(header, REASON.CONTENT_CRC_MISMATCH,
        `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }
    const blob = await this.ctx.store.commitBlobStream(this.ctx.archiveId, header.versionId, stream, payloadLength);
    const meta: VersionMeta = {
      archiveId: this.ctx.archiveId,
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
    await this.ctx.store.putVersionMeta(meta);
    this.ctx.committed.set(meta.versionId, meta);
    this.ctx.onOutcome(meta);
  }

  private async windowedCrcFile(fh: fssync.promises.FileHandle, total: number): Promise<number> {
    const hasher = new Crc32Hasher();
    const window = Buffer.alloc(256 * 1024);
    let offset = 0;
    while (offset < total) {
      const n = Math.min(window.length, total - offset);
      const { bytesRead } = await fh.read(window, 0, n, offset);
      if (bytesRead <= 0) break;
      hasher.update(bytesRead === window.length ? window : window.subarray(0, bytesRead));
      offset += bytesRead;
    }
    return hasher.digest() >>> 0;
  }

  private async verifyDecoded(
    header: RecordHeaderFields & { headerCrcValid: boolean },
    payload: Buffer,
    payloadLength: number,
    started: number,
  ): Promise<void> {
    let decoded: Buffer;
    try {
      decoded = decompressPayload(payload, header.codec);
    } catch (err) {
      const fe = err as FormatError;
      const meta = await this.markCorrupt(header, fe.code || REASON.COMPRESSION_FAILED, fe.message, { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    if (header.recordType === RECORD_TYPE_FULL) {
      if (decoded.length !== header.restoredSize) {
        const meta = await this.markCorrupt(header, REASON.RESTORED_SIZE_MISMATCH,
          `declared restoredSize ${header.restoredSize} but decompressed ${decoded.length}`,
          { verifyMs: Date.now() - started });
        this.ctx.onOutcome(meta);
        return;
      }
      const contentCrc = crc32(decoded) >>> 0;
      if (contentCrc !== (header.contentCrc32 >>> 0)) {
        const meta = await this.markCorrupt(header, REASON.CONTENT_CRC_MISMATCH,
          `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
          { verifyMs: Date.now() - started });
        this.ctx.onOutcome(meta);
        return;
      }
      const blob = await this.ctx.store.writeBlob(this.ctx.archiveId, header.versionId, payload.subarray(0, payloadLength));
      const meta: VersionMeta = {
        archiveId: this.ctx.archiveId,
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
      await this.ctx.store.putVersionMeta(meta);
      this.ctx.committed.set(meta.versionId, meta);
      this.ctx.onOutcome(meta);
      return;
    }

    // DELTA: structural ops validation first.
    let ops;
    try {
      ops = decodeOps(decoded);
    } catch (err) {
      const fe = err as FormatError;
      const meta = await this.markCorrupt(header, fe.code || REASON.DELTA_OPS_MALFORMED, fe.message, { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    const parent = this.ctx.committed.get(header.parentId) ??
      await this.ctx.store.getVersionMeta(this.ctx.archiveId, header.parentId);
    if (!parent) {
      const meta = await this.markCorrupt(header, REASON.PARENT_NOT_FOUND,
        `delta references parent version ${header.parentId} which is absent from the archive`,
        { verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    if (parent.status !== 'readable') {
      const meta: VersionMeta = {
        archiveId: this.ctx.archiveId,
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
      await this.ctx.store.putVersionMeta(meta);
      this.ctx.committed.set(meta.versionId, meta);
      this.ctx.onOutcome(meta);
      return;
    }

    try {
      const candidate = await restoreChain(this.ctx.store, this.ctx.archiveId, parent);
      candidate.applyOps(ops);
      if (candidate.size !== header.restoredSize) {
        const meta = await this.markCorrupt(header, REASON.RESTORED_SIZE_MISMATCH,
          `delta restores to ${candidate.size} bytes but header declares ${header.restoredSize}`,
          { opsCount: ops.length, verifyMs: Date.now() - started });
        this.ctx.onOutcome(meta);
        return;
      }
      const contentCrc = await candidate.crc32();
      if (contentCrc !== (header.contentCrc32 >>> 0)) {
        const meta = await this.markCorrupt(header, REASON.CONTENT_CRC_MISMATCH,
          `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${header.contentCrc32.toString(16)}`,
          { opsCount: ops.length, verifyMs: Date.now() - started });
        this.ctx.onOutcome(meta);
        return;
      }
    } catch (err) {
      const meta = await this.markCorrupt(header, REASON.DELTA_APPLY_FAILED,
        `delta application failed: ${(err as Error).message}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
      this.ctx.onOutcome(meta);
      return;
    }

    const blob = await this.ctx.store.writeBlob(this.ctx.archiveId, header.versionId, payload.subarray(0, payloadLength));
    const meta: VersionMeta = {
      archiveId: this.ctx.archiveId,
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
    await this.ctx.store.putVersionMeta(meta);
    this.ctx.committed.set(meta.versionId, meta);
    this.ctx.onOutcome(meta);
  }
}
