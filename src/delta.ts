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

export const OPS_VERSION = 1;
export const OP_INSERT = 1;
export const OP_DELETE = 2;
export const OP_REPLACE = 3;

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
  /** Backing buffer (may be shared). */
  buf: Buffer;
  /** Start offset within buf. */
  start: number;
  /** View length. */
  len: number;
}

export interface RangeSpan {
  segmentIndex: number;
  /** Start offset inside the segment view (0-based within segment). */
  localStart: number;
  length: number;
}

export class SegmentedContent {
  segments: Segment[] = [];
  size = 0;

  static fromBuffer(buf: Buffer): SegmentedContent {
    const c = new SegmentedContent();
    if (buf.length > 0) c.segments.push({ buf, start: 0, len: buf.length });
    c.size = buf.length;
    return c;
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
        const left: Segment = { buf: s.buf, start: s.start, len: local };
        const right: Segment = { buf: s.buf, start: s.start + local, len: s.len - local };
        this.segments.splice(i, 1, left, right);
        return;
      }
      acc += s.len;
    }
    throw new FormatError(REASON.DELTA_APPLY_FAILED, `split offset ${offset} outside content size ${this.size}`);
  }

  applyOps(ops: Op[]): this {
    for (const op of ops) {
      if (op.kind === OP_INSERT) {
        if (op.offset > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `INSERT offset ${op.offset} > size ${this.size}`);
        }
        this.splitAt(op.offset);
        const i = this.boundaryIndex(op.offset);
        if (op.data.length > 0) {
          this.segments.splice(i, 0, { buf: op.data, start: 0, len: op.data.length });
        }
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
        if (op.data.length > 0) {
          this.segments.splice(i, 0, { buf: op.data, start: 0, len: op.data.length });
        }
        this.size += op.data.length;
      }
    }
    return this;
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
    if (spans.length === 1) {
      const sp = spans[0];
      const s = this.segments[sp.segmentIndex];
      return Buffer.from(s.buf.subarray(s.start + sp.localStart, s.start + sp.localStart + sp.length));
    }
    const out = Buffer.alloc(endExclusive - start);
    let written = 0;
    for (const sp of spans) {
      const s = this.segments[sp.segmentIndex];
      s.buf.copy(out, written, s.start + sp.localStart, s.start + sp.localStart + sp.length);
      written += sp.length;
    }
    return out;
  }

  /** CRC-32 of the whole restored content, segment by segment. */
  crc32(): number {
    const hasher = new Crc32Hasher();
    for (const s of this.segments) {
      hasher.update(s.buf.subarray(s.start, s.start + s.len));
    }
    return hasher.digest();
  }

  /**
   * Write [start, endExclusive) to a Writable, honoring backpressure.
   * Returns when all bytes have been flushed.
   */
  async writeRange(writable: { write(chunk: Buffer): boolean; once(event: 'drain', cb: () => void): unknown }, start: number, endExclusive: number): Promise<void> {
    const spans = this.spans(start, endExclusive);
    for (const sp of spans) {
      const s = this.segments[sp.segmentIndex];
      const chunk = s.buf.subarray(s.start + sp.localStart, s.start + sp.localStart + sp.length);
      if (!writable.write(chunk)) {
        await new Promise<void>((resolve) => writable.once('drain', () => resolve()));
      }
    }
  }

  /** Materialize the entire content (mainly for tests / CLI). */
  toBuffer(): Buffer {
    return this.slice(0, this.size);
  }
}

/** Convenience: apply an encoded ops stream to a base buffer. */
export function applyEncodedOps(base: Buffer, opsBytes: Buffer): SegmentedContent {
  const ops = decodeOps(opsBytes);
  return SegmentedContent.fromBuffer(base).applyOps(ops);
}
