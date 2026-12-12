/**
 * Delta operation stream and a segmented content model.
 *
 * Delta payload (after codec decompression) is a sequence of operations:
 *
 *   u32le opsVersion = 1
 *   u32le opCount
 *   per op (21-byte fixed header, then optional data):
 *     u8   kind        1 = INSERT, 2 = DELETE, 3 = REPLACE
 *     u64le offset    coordinate in the buffer as it exists immediately
 *                      before this operation is applied (sequential semantics)
 *     u32le dataLength bytes of `data` that follow the fixed header
 *     u64le length    DELETE/REPLACE: number of existing bytes removed;
 *                      INSERT: 0
 *     bytes data[dataLength]
 *                      INSERT/REPLACE: new bytes; DELETE: dataLength == 0
 *
 * Offsets are evaluated sequentially: a later op sees the buffer produced by
 * the earlier ops of the same delta.
 */
import { Crc32Hasher } from './crc';
import { FormatError, REASON } from './format';
import { SpillFile, SPILL_THRESHOLD, type PositionedReadable } from './spill';

export const OPS_VERSION = 1;
export const OP_INSERT = 1;
export const OP_DELETE = 2;
export const OP_REPLACE = 3;

/**
 * Safety ceiling for the decoded size of one delta operation stream. A
 * malicious tiny compressed payload could otherwise expand without bound;
 * the calibration profile (192 MiB of inserted scan data) fits comfortably.
 */
export const MAX_DELTA_DECODED_BYTES = 512 * 1024 * 1024;

export interface Op {
  kind: number;
  /** Offset in the current buffer before applying this op. */
  offset: number;
  /** Bytes removed for DELETE/REPLACE (0 for INSERT). */
  length: number;
  /** New bytes for INSERT/REPLACE (empty for DELETE). */
  data: Buffer;
}

export function insertOp(offset: number, data: Buffer): Op {
  return { kind: OP_INSERT, offset, length: 0, data };
}
export function deleteOp(offset: number, length: number): Op {
  return { kind: OP_DELETE, offset, length, data: Buffer.alloc(0) };
}
export function replaceOp(offset: number, length: number, data: Buffer): Op {
  return { kind: OP_REPLACE, offset, length, data };
}

export function encodeOps(ops: Op[]): Buffer {
  const parts: Buffer[] = [Buffer.alloc(8)];
  parts[0].writeUInt32LE(OPS_VERSION, 0);
  parts[0].writeUInt32LE(ops.length, 4);
  for (const op of ops) {
    const head = Buffer.alloc(21);
    head.writeUInt8(op.kind, 0);
    head.writeBigUInt64LE(BigInt(op.offset), 1);
    head.writeUInt32LE(op.data.length, 9);
    head.writeBigUInt64LE(BigInt(op.length), 13);
    parts.push(head);
    if (op.data.length > 0) parts.push(op.data);
  }
  return Buffer.concat(parts);
}

export function decodeOps(buf: Buffer): Op[] {
  if (buf.length < 8) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `ops stream too short: ${buf.length}`);
  }
  const version = buf.readUInt32LE(0);
  if (version !== OPS_VERSION) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `unsupported ops version ${version}`);
  }
  const count = buf.readUInt32LE(4);
  const ops: Op[] = [];
  let pos = 8;
  for (let i = 0; i < count; i += 1) {
    if (pos + 21 > buf.length) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i} header truncated`);
    }
    const kind = buf.readUInt8(pos);
    const offset = Number(buf.readBigUInt64LE(pos + 1));
    const dataLength = buf.readUInt32LE(pos + 9);
    const length = Number(buf.readBigUInt64LE(pos + 13));
    pos += 21;
    if (kind !== OP_INSERT && kind !== OP_DELETE && kind !== OP_REPLACE) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: unknown kind ${kind}`);
    }
    if (dataLength > buf.length - pos) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: data truncated`);
    }
    const data = buf.subarray(pos, pos + dataLength);
    pos += dataLength;
    if (kind === OP_DELETE && dataLength !== 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: DELETE must carry no data`);
    }
    if (kind === OP_INSERT && length !== 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: INSERT length must be 0`);
    }
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: bad offset/length`);
    }
    ops.push({ kind, offset, length, data: Buffer.from(data) });
  }
  if (pos !== buf.length) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `trailing ${buf.length - pos} bytes after ops`);
  }
  return ops;
}

export interface Segment {
  /** Backing buffer for in-memory segments. */
  buf?: Buffer;
  /** Backing file (spill or retained blob) for file-backed segments. */
  file?: PositionedReadable;
  /** Start offset within buf or within the backing file. */
  start: number;
  /** View length. */
  len: number;
  /** Optional cleanup run when the owning SegmentedContent is disposed. */
  release?: () => void;
}

export interface RangeSpan {
  segmentIndex: number;
  /** Start offset inside the segment view (0-based within segment). */
  localStart: number;
  length: number;
}

/** Disposal callback registered for each spill file backing a segment. */
const spillRelease = new WeakMap<PositionedReadable, () => void>();

/**
 * Pull-based byte reader over a paused-mode Readable (a strict inflate engine
 * in practice). Small structural reads and arbitrarily large data reads are
 * served from the same small rolling buffer, so callers never hold the whole
 * decoded stream.
 */
export class StreamByteReader {
  private leftovers: Buffer[] = [];
  private leftoverBytes = 0;
  private ended = false;

  /**
   * Optional classifier for errors emitted by the underlying source (e.g. an
   * inflate engine's Z_BUF_ERROR), so they surface with a format reason code
   * rather than the raw zlib error.
   */
  constructor(
    private readonly source: NodeJS.ReadableStream,
    private readonly errorMapper?: (err: unknown) => Error,
  ) {}

  private async fill(): Promise<void> {
    while (this.leftoverBytes === 0 && !this.ended) {
      const chunk = this.source.read() as Buffer | null;
      if (chunk !== null) {
        if (chunk.length > 0) {
          this.leftovers.push(chunk);
          this.leftoverBytes += chunk.length;
        }
        return;
      }
      await new Promise<void>((resolve, reject) => {
        const onReadable = (): void => {
          cleanup();
          resolve();
        };
        const onEnd = (): void => {
          this.ended = true;
          cleanup();
          resolve();
        };
        const onError = (err: unknown): void => {
          cleanup();
          reject(this.errorMapper ? this.errorMapper(err) : err);
        };
        const cleanup = (): void => {
          this.source.off('readable', onReadable);
          this.source.off('end', onEnd);
          this.source.off('error', onError);
        };
        this.source.on('readable', onReadable);
        this.source.on('end', onEnd);
        this.source.on('error', onError);
      });
    }
  }

  /** Read exactly n bytes; throws DELTA_OPS_MALFORMED if the stream ends early. */
  async readExact(n: number): Promise<Buffer> {
    if (n <= 0) return Buffer.alloc(0);
    const out = Buffer.alloc(n);
    let off = 0;
    while (off < n) {
      if (this.leftoverBytes === 0) {
        if (this.ended) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `ops stream truncated: wanted ${n} got ${off}`);
        }
        await this.fill();
        continue;
      }
      const head = this.leftovers[0];
      const take = Math.min(head.length, n - off);
      head.copy(out, off, 0, take);
      off += take;
      if (take === head.length) {
        this.leftovers.shift();
      } else {
        this.leftovers[0] = head.subarray(take);
      }
      this.leftoverBytes -= take;
    }
    return out;
  }

  /**
   * Stream exactly n bytes into `sink`, one chunk at a time.
   */
  async pipeExact(n: number, sink: (chunk: Buffer) => Promise<void> | void): Promise<void> {
    let remaining = n;
    while (remaining > 0) {
      if (this.leftoverBytes === 0) {
        if (this.ended) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op data truncated: ${remaining} byte(s) short`);
        }
        await this.fill();
        continue;
      }
      const head = this.leftovers[0];
      const take = Math.min(head.length, remaining);
      const piece = take === head.length ? head : head.subarray(0, take);
      await sink(piece);
      if (take === head.length) {
        this.leftovers.shift();
      } else {
        this.leftovers[0] = head.subarray(take);
      }
      this.leftoverBytes -= take;
      remaining -= take;
    }
  }

  get isEnded(): boolean {
    return this.ended;
  }

  get bufferedBytes(): number {
    return this.leftoverBytes;
  }

  /**
   * Pull any remaining bytes and return the count left after the stream ends.
   * Enforces the exact-consumption rule: a well-formed ops stream must leave
   * zero bytes after its last operation.
   */
  async drainRemaining(): Promise<number> {
    // First drain everything synchronously available.
    for (;;) {
      const chunk = this.source.read() as Buffer | null;
      if (chunk === null) break;
      if (chunk.length > 0) {
        this.leftovers.push(chunk);
        this.leftoverBytes += chunk.length;
      }
    }
    if (this.ended) return this.leftoverBytes;
    // Wait for the end (or a late 'readable'), draining as data arrives.
    await new Promise<void>((resolve, reject) => {
      const onReadable = (): void => {
        for (;;) {
          const c = this.source.read() as Buffer | null;
          if (c === null) break;
          if (c.length > 0) {
            this.leftovers.push(c);
            this.leftoverBytes += c.length;
          }
        }
      };
      const onEnd = (): void => {
        this.ended = true;
        cleanup();
        resolve();
      };
      const onError = (err: unknown): void => {
        cleanup();
        reject(this.errorMapper ? this.errorMapper(err) : err);
      };
      const cleanup = (): void => {
        this.source.off('readable', onReadable);
        this.source.off('end', onEnd);
        this.source.off('error', onError);
      };
      this.source.on('readable', onReadable);
      this.source.on('end', onEnd);
      this.source.on('error', onError);
      // Re-check in case 'end' raced with listener registration.
      if ((this.source as { readableEnded?: boolean }).readableEnded) {
        this.ended = true;
        cleanup();
        resolve();
      }
    });
    for (;;) {
      const c = this.source.read() as Buffer | null;
      if (c === null) break;
      if (c.length > 0) {
        this.leftovers.push(c);
        this.leftoverBytes += c.length;
      }
    }
    return this.leftoverBytes;
  }
}

export class SegmentedContent {
  segments: Segment[] = [];
  size = 0;
  /**
   * Backing-file release callbacks owned by this restoration (spill deletion,
   * blob handle release), each run exactly once on dispose().
   */
  private releases = new Set<() => void>();

  static fromBuffer(buf: Buffer): SegmentedContent {
    const c = new SegmentedContent();
    if (buf.length > 0) c.segments.push({ buf, start: 0, len: buf.length });
    c.size = buf.length;
    return c;
  }

  /** Build a content whose root is a region of a file-backed blob. */
  static fromFile(file: PositionedReadable, start: number, len: number, release?: () => void): SegmentedContent {
    const c = new SegmentedContent();
    if (len > 0) {
      c.segments.push({ file, start, len, release });
      if (release) c.releases.add(release);
    }
    c.size = len;
    return c;
  }

  /** Track a release callback so backing files are freed on dispose(). */
  addRelease(release: () => void): void {
    this.releases.add(release);
  }

  /** Delete/release every backing file used by this restoration. */
  async dispose(): Promise<void> {
    const callbacks = [...this.releases];
    this.releases.clear();
    await Promise.all(
      callbacks.map(async (cb) => {
        try {
          await cb();
        } catch {
          /* best-effort cleanup */
        }
      }),
    );
  }

  private boundaryIndex(offset: number): number {
    if (offset <= 0) return 0;
    let acc = 0;
    for (let i = 0; i < this.segments.length; i += 1) {
      const len = this.segments[i].len;
      if (offset < acc + len) return i; // inside segment i
      if (offset === acc + len) return i + 1; // exact boundary after i
      acc += len;
    }
    return this.segments.length;
  }

  /** Split the segment containing `offset` so a boundary exists there. */
  private splitAt(offset: number): void {
    if (offset <= 0 || offset >= this.size) return;
    let acc = 0;
    for (let i = 0; i < this.segments.length; i += 1) {
      const s = this.segments[i];
      if (offset <= acc + s.len) {
        const local = offset - acc;
        if (local === 0 || local === s.len) return;
        const left: Segment = { buf: s.buf, file: s.file, start: s.start, len: local, release: s.release };
        const right: Segment = { buf: s.buf, file: s.file, start: s.start + local, len: s.len - local, release: s.release };
        this.segments.splice(i, 1, left, right);
        return;
      }
      acc += s.len;
    }
    throw new FormatError(REASON.DELTA_APPLY_FAILED, `split offset ${offset} outside content size ${this.size}`);
  }

  /** Insert an in-memory data buffer as one segment. */
  private insertMemorySegment(index: number, data: Buffer): void {
    if (data.length > 0) {
      this.segments.splice(index, 0, { buf: data, start: 0, len: data.length });
    }
  }

  /** Insert a file-backed region as one segment. */
  private insertFileSegment(
    index: number,
    file: PositionedReadable,
    filePosition: number,
    length: number,
    release?: () => void,
  ): void {
    if (length > 0) {
      this.segments.splice(index, 0, { file, start: filePosition, len: length, release });
      if (release) this.releases.add(release);
    }
  }

  /**
   * Synchronous application for already-decoded in-memory ops (CLI, small
   * deltas and the reference oracle).
   */
  applyOps(ops: Op[]): this {
    for (const op of ops) {
      if (op.kind === OP_INSERT) {
        if (op.offset > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `INSERT offset ${op.offset} > size ${this.size}`);
        }
        this.splitAt(op.offset);
        const i = this.boundaryIndex(op.offset);
        this.insertMemorySegment(i, op.data);
        this.size += op.data.length;
      } else if (op.kind === OP_DELETE) {
        if (op.offset + op.length > this.size) {
          throw new FormatError(
            REASON.DELTA_APPLY_FAILED,
            `DELETE range [${op.offset}, ${op.offset + op.length}) exceeds size ${this.size}`,
          );
        }
        this.splitAt(op.offset);
        this.splitAt(op.offset + op.length);
        const i0 = this.boundaryIndex(op.offset);
        const i1 = this.boundaryIndex(op.offset + op.length);
        this.segments.splice(i0, i1 - i0);
        this.size -= op.length;
      } else {
        const oldLen = op.length;
        if (op.offset + oldLen > this.size) {
          throw new FormatError(
            REASON.DELTA_APPLY_FAILED,
            `REPLACE range [${op.offset}, ${op.offset + oldLen}) exceeds size ${this.size}`,
          );
        }
        this.splitAt(op.offset);
        this.splitAt(op.offset + oldLen);
        const i0 = this.boundaryIndex(op.offset);
        const i1 = this.boundaryIndex(op.offset + oldLen);
        this.segments.splice(i0, i1 - i0);
        this.size -= oldLen;
        const i = this.boundaryIndex(op.offset);
        this.insertMemorySegment(i, op.data);
        this.size += op.data.length;
      }
    }
    return this;
  }

  /**
   * Streaming application of an operation stream straight from a
   * StreamByteReader (typically a strict inflate engine). Inserted data above
   * SPILL_THRESHOLD is spilled to disk; small inserts stay in heap Buffers.
   * The decoded ops stream is never fully materialized, which keeps a 192 MiB
   * calibration delta within the 160 MiB RSS budget.
   *
   * `onDecodedBytes` (optional) receives every decoded byte for CRC/size
   * accounting as it flows through.
   */
  async applyOpsFromStream(
    reader: StreamByteReader,
    opts: {
      tmpDir: string;
      label: string;
      maxDecodedBytes?: number;
      onDecodedBytes?: (chunk: Buffer) => void;
    },
  ): Promise<{ opsCount: number; decodedBytes: number; spilledBytes: number }> {
    const maxDecoded = opts.maxDecodedBytes ?? MAX_DELTA_DECODED_BYTES;
    const head8 = await reader.readExact(8);
    let decodedBytes = 8;
    opts.onDecodedBytes?.(head8);
    const version = head8.readUInt32LE(0);
    if (version !== OPS_VERSION) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `unsupported ops version ${version}`);
    }
    const opCount = head8.readUInt32LE(4);
    if (!Number.isSafeInteger(opCount)) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op count out of range`);
    }
    // Indirection through a holder prevents control-flow narrowing from
    // deciding the spill can only ever be null (assignments happen inside
    // async closures), which would type the catch cleanup as `never`.
    const spillHolder: { current: SpillFile | null } = { current: null };
    let spilledBytes = 0;
    const ensureSpill = async (): Promise<SpillFile> => {
      if (!spillHolder.current) {
        spillHolder.current = await SpillFile.create(opts.tmpDir, opts.label);
      }
      return spillHolder.current;
    };

    try {
      for (let i = 0; i < opCount; i += 1) {
        const head = await reader.readExact(21);
        decodedBytes += 21;
        opts.onDecodedBytes?.(head);
        if (decodedBytes > maxDecoded) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `decoded delta exceeds ${maxDecoded} bytes`);
        }
        const kind = head.readUInt8(0);
        const offset = Number(head.readBigUInt64LE(1));
        const dataLength = head.readUInt32LE(9);
        const length = Number(head.readBigUInt64LE(13));
        if (kind !== OP_INSERT && kind !== OP_DELETE && kind !== OP_REPLACE) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: unknown kind ${kind}`);
        }
        if (kind === OP_DELETE && dataLength !== 0) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: DELETE must carry no data`);
        }
        if (kind === OP_INSERT && length !== 0) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: INSERT length must be 0`);
        }
        if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: bad offset/length`);
        }
        if (BigInt(decodedBytes) + BigInt(dataLength) > BigInt(maxDecoded)) {
          throw new FormatError(REASON.DELTA_OPS_MALFORMED, `decoded delta exceeds ${maxDecoded} bytes`);
        }

        // Validate the edit against the current buffer before consuming data.
        const removeLen = kind === OP_INSERT ? 0 : length;
        if (offset + removeLen > this.size) {
          throw new FormatError(
            REASON.DELTA_APPLY_FAILED,
            `op ${i}: range [${offset}, ${offset + removeLen}) exceeds size ${this.size}`,
          );
        }

        if (dataLength === 0) {
          this.applyEditNoData(kind, offset, length);
          continue;
        }

        if (dataLength <= SPILL_THRESHOLD) {
          // Small insert/replace: accumulate one heap buffer.
          const data = Buffer.alloc(dataLength);
          let off = 0;
          await reader.pipeExact(dataLength, (chunk) => {
            chunk.copy(data, off);
            off += chunk.length;
            opts.onDecodedBytes?.(chunk);
          });
          decodedBytes += dataLength;
          this.applyEditWithData(kind, offset, length, data, -1);
        } else {
          // Large insert/replace: stream straight into a spill file.
          const active = await ensureSpill();
          const filePosition = active.size;
          if (!spillRelease.has(active)) {
            spillRelease.set(active, () => active.dispose());
          }
          await reader.pipeExact(dataLength, async (chunk) => {
            opts.onDecodedBytes?.(chunk);
            await active.append(chunk);
          });
          decodedBytes += dataLength;
          spilledBytes += dataLength;
          this.applyEditWithData(kind, offset, length, null, filePosition, active, dataLength);
        }
      }
      return { opsCount: opCount, decodedBytes, spilledBytes };
    } catch (err) {
      // Dispose only a spill that never made it into a segment (its failure
      // happened mid-stream). Spills referenced by segments are owned by this
      // content and released by dispose() at the caller.
      const orphan = spillHolder.current;
      if (orphan && ![...this.releases].some((cb) => cb === spillRelease.get(orphan))) {
        await orphan.dispose();
      }
      throw err;
    }
  }

  private applyEditNoData(kind: number, offset: number, removeLen: number): void {
    if (kind === OP_INSERT) {
      // zero-length insert: nothing to splice
      return;
    }
    this.splitAt(offset);
    this.splitAt(offset + removeLen);
    const i0 = this.boundaryIndex(offset);
    const i1 = this.boundaryIndex(offset + removeLen);
    this.segments.splice(i0, i1 - i0);
    this.size -= removeLen;
  }

  private applyEditWithData(
    kind: number,
    offset: number,
    removeLen: number,
    data: Buffer | null,
    filePosition: number,
    file?: PositionedReadable,
    dataLength?: number,
  ): void {
    if (kind === OP_INSERT) {
      if (offset > this.size) {
        throw new FormatError(REASON.DELTA_APPLY_FAILED, `INSERT offset ${offset} > size ${this.size}`);
      }
      this.splitAt(offset);
      const i = this.boundaryIndex(offset);
      if (data) this.insertMemorySegment(i, data);
      else if (file && dataLength !== undefined) {
        const release = spillRelease.get(file);
        this.insertFileSegment(i, file, filePosition, dataLength, release);
      }
      this.size += data ? data.length : dataLength ?? 0;
      return;
    }
    // DELETE-with-data is rejected structurally; here kind is REPLACE.
    this.splitAt(offset);
    this.splitAt(offset + removeLen);
    const i0 = this.boundaryIndex(offset);
    const i1 = this.boundaryIndex(offset + removeLen);
    this.segments.splice(i0, i1 - i0);
    this.size -= removeLen;
    const i = this.boundaryIndex(offset);
    if (data) this.insertMemorySegment(i, data);
    else if (file && dataLength !== undefined) {
      const release = spillRelease.get(file);
      this.insertFileSegment(i, file, filePosition, dataLength, release);
    }
    this.size += data ? data.length : dataLength ?? 0;
  }

  /** Return the byte spans covering [start, endExclusive). */
  spans(start: number, endExclusive: number): RangeSpan[] {
    if (!Number.isInteger(start) || !Number.isInteger(endExclusive) || start < 0 || endExclusive < start || endExclusive > this.size) {
      throw new RangeError(`invalid range [${start}, ${endExclusive}) for size ${this.size}`);
    }
    const spans: RangeSpan[] = [];
    let acc = 0;
    for (let i = 0; i < this.segments.length; i += 1) {
      const s = this.segments[i];
      const segEnd = acc + s.len;
      if (segEnd <= start) {
        acc = segEnd;
        continue;
      }
      if (acc >= endExclusive) break;
      const localStart = Math.max(0, start - acc);
      const localEnd = Math.min(s.len, endExclusive - acc);
      if (localEnd > localStart) {
        spans.push({ segmentIndex: i, localStart, length: localEnd - localStart });
      }
      acc = segEnd;
    }
    return spans;
  }

  /** Materialize a range as a fresh Buffer (copies only the requested bytes). */
  slice(start: number, endExclusive: number): Buffer {
    const spans = this.spans(start, endExclusive);
    const out = Buffer.alloc(endExclusive - start);
    let written = 0;
    for (const sp of spans) {
      const s = this.segments[sp.segmentIndex];
      if (!s.buf) {
        throw new Error('file-backed segment cannot be sliced synchronously; use readRange()');
      }
      s.buf.copy(out, written, s.start + sp.localStart, s.start + sp.localStart + sp.length);
      written += sp.length;
    }
    return out;
  }

  /** Async range materialization supporting file-backed segments. */
  async readRange(start: number, endExclusive: number): Promise<Buffer> {
    const spans = this.spans(start, endExclusive);
    const out = Buffer.alloc(endExclusive - start);
    let written = 0;
    for (const sp of spans) {
      const s = this.segments[sp.segmentIndex];
      if (s.buf) {
        s.buf.copy(out, written, s.start + sp.localStart, s.start + sp.localStart + sp.length);
      } else if (s.file) {
        const got = await s.file.readInto(
          out.subarray(written, written + sp.length),
          s.start + sp.localStart,
        );
        if (got !== sp.length) throw new Error('file segment read returned fewer bytes than requested');
      } else {
        throw new Error('segment has neither buffer nor file backing');
      }
      written += sp.length;
    }
    return out;
  }

  /** CRC-32 of the whole restored content, in-memory segments only. */
  crc32(): number {
    const hasher = new Crc32Hasher();
    for (const s of this.segments) {
      if (!s.buf) throw new Error('file-backed segment requires crc32Async()');
      hasher.update(s.buf.subarray(s.start, s.start + s.len));
    }
    return hasher.digest();
  }

  /** Streaming CRC-32 over both heap and file-backed segments. */
  async crc32Async(): Promise<number> {
    const hasher = new Crc32Hasher();
    const block = 256 * 1024;
    for (const s of this.segments) {
      if (s.buf) {
        hasher.update(s.buf.subarray(s.start, s.start + s.len));
      } else if (s.file) {
        let local = 0;
        while (local < s.len) {
          const take = Math.min(block, s.len - local);
          const tmp = Buffer.allocUnsafe(take);
          const got = await s.file.readInto(tmp, s.start + local);
          if (got !== take) throw new Error('file CRC read returned fewer bytes than requested');
          hasher.update(tmp);
          local += take;
        }
      }
    }
    return hasher.digest();
  }

  /**
   * Write [start, endExclusive) to a Writable, honoring backpressure.
   * File-backed segments are read in bounded blocks.
   */
  async writeRange(writable: { write(chunk: Buffer): boolean; once(event: 'drain', cb: () => void): unknown }, start: number, endExclusive: number): Promise<void> {
    const spans = this.spans(start, endExclusive);
    const block = 256 * 1024;
    for (const sp of spans) {
      const s = this.segments[sp.segmentIndex];
      if (s.buf) {
        const chunk = s.buf.subarray(s.start + sp.localStart, s.start + sp.localStart + sp.length);
        if (!writable.write(chunk)) {
          await new Promise<void>((resolve) => writable.once('drain', () => resolve()));
        }
      } else if (s.file) {
        let local = sp.localStart;
        const localEnd = sp.localStart + sp.length;
        while (local < localEnd) {
          const take = Math.min(block, localEnd - local);
          const tmp = Buffer.allocUnsafe(take);
          const got = await s.file.readInto(tmp, s.start + local);
          if (got !== take) throw new Error('file range read returned fewer bytes than requested');
          if (!writable.write(tmp)) {
            await new Promise<void>((resolve) => writable.once('drain', () => resolve()));
          }
          local += take;
        }
      }
    }
  }

  /** Materialize the entire content when every segment is in memory. */
  toBuffer(): Buffer {
    return this.slice(0, this.size);
  }
}

/** Convenience: apply an encoded ops stream to a base buffer. */
export function applyEncodedOps(base: Buffer, opsBytes: Buffer): SegmentedContent {
  const ops = decodeOps(opsBytes);
  return SegmentedContent.fromBuffer(base).applyOps(ops);
}
