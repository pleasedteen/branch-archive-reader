/**
 * Delta operation stream handling.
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
 * Ingest never materialises a whole ops stream: the decompressed stream is
 * parsed incrementally and only the ops' *data* bytes are written to a
 * per-version ops file (headers are validated then dropped). Descriptors
 * (kind/offset/length + data span in the ops file) are persisted with the
 * version's metadata so the file-backed content layout can be rebuilt later.
 */
import { Crc32Hasher } from './crc';
import { FormatError, REASON } from './format';
import type { OpDescriptor } from './layout';
import { OP_INSERT, OP_DELETE, OP_REPLACE } from './layout';


export const OPS_VERSION = 1;
export { OP_INSERT, OP_DELETE, OP_REPLACE };

/** Upper bound on ops per delta; protects metadata/JSON from pathological input. */
export const MAX_OPS = 5_000_000;

/** Test/CLI helper: decode from an in-memory ops stream without a sink. */
export function decodeOpsInMemory(buf: Buffer): OpDescriptor[] {
  if (buf.length < 8) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `ops stream too short: ${buf.length}`);
  }
  const version = buf.readUInt32LE(0);
  if (version !== OPS_VERSION) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `unsupported ops version ${version}`);
  }
  const count = buf.readUInt32LE(4);
  const ops: OpDescriptor[] = [];
  let pos = 8;
  let dataOffset = 0;
  for (let i = 0; i < count; i += 1) {
    if (pos + 21 > buf.length) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i} header truncated`);
    const kind = buf.readUInt8(pos);
    const offset = Number(buf.readBigUInt64LE(pos + 1));
    const dataLength = buf.readUInt32LE(pos + 9);
    const length = Number(buf.readBigUInt64LE(pos + 13));
    pos += 21;
    if (kind !== OP_INSERT && kind !== OP_DELETE && kind !== OP_REPLACE) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: unknown kind ${kind}`);
    }
    if (dataLength > buf.length - pos) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: data truncated`);
    if (kind === OP_DELETE && dataLength !== 0) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: DELETE must carry no data`);
    if (kind === OP_INSERT && length !== 0) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: INSERT length must be 0`);
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: bad offset/length`);
    }
    ops.push({ kind, offset, length, dataOffset, dataLength });
    dataOffset += dataLength;
    pos += dataLength;
  }
  if (pos !== buf.length) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `trailing ${buf.length - pos} bytes after ops`);
  return ops;
}

// ---------------------------------------------------------------------------
// In-memory ops model (archive building and the replay-side oracle).
// ---------------------------------------------------------------------------

/** One op with its data held in memory (builder / oracle side). */
export interface Op {
  kind: number;
  offset: number;
  length: number;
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

interface MemSegment {
  buf: Buffer;
  start: number;
  len: number;
}

/**
 * In-memory segmented content used by builders and the replay oracle. Segments
 * may share a backing buffer, so forking a 256 MiB root for a small edit does
 * not copy the root.
 */
export class SegmentedContent {
  segments: MemSegment[] = [];
  size = 0;

  static fromBuffer(buf: Buffer): SegmentedContent {
    const c = new SegmentedContent();
    if (buf.length > 0) c.segments.push({ buf, start: 0, len: buf.length });
    c.size = buf.length;
    return c;
  }

  fork(): SegmentedContent {
    const child = new SegmentedContent();
    child.segments = this.segments.slice();
    child.size = this.size;
    return child;
  }

  private boundaryIndex(offset: number): number {
    if (offset <= 0) return 0;
    let acc = 0;
    for (let i = 0; i < this.segments.length; i += 1) {
      const len = this.segments[i].len;
      if (offset < acc + len) return i;
      if (offset === acc + len) return i + 1;
      acc += len;
    }
    return this.segments.length;
  }

  private splitAt(offset: number): void {
    if (offset <= 0 || offset >= this.size) return;
    let acc = 0;
    for (let i = 0; i < this.segments.length; i += 1) {
      const s = this.segments[i];
      if (offset <= acc + s.len) {
        const local = offset - acc;
        if (local === 0 || local === s.len) return;
        const left: MemSegment = { buf: s.buf, start: s.start, len: local };
        const right: MemSegment = { buf: s.buf, start: s.start + local, len: s.len - local };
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
        if (op.data.length > 0) this.segments.splice(i, 0, { buf: op.data, start: 0, len: op.data.length });
        this.size += op.data.length;
      } else if (op.kind === OP_DELETE) {
        if (op.offset + op.length > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `DELETE exceeds size ${this.size}`);
        }
        this.splitAt(op.offset);
        this.splitAt(op.offset + op.length);
        const i0 = this.boundaryIndex(op.offset);
        const i1 = this.boundaryIndex(op.offset + op.length);
        this.segments.splice(i0, i1 - i0);
        this.size -= op.length;
      } else {
        if (op.offset + op.length > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `REPLACE exceeds size ${this.size}`);
        }
        this.splitAt(op.offset);
        this.splitAt(op.offset + op.length);
        const i0 = this.boundaryIndex(op.offset);
        const i1 = this.boundaryIndex(op.offset + op.length);
        this.segments.splice(i0, i1 - i0);
        this.size -= op.length;
        const i = this.boundaryIndex(op.offset);
        if (op.data.length > 0) this.segments.splice(i, 0, { buf: op.data, start: 0, len: op.data.length });
        this.size += op.data.length;
      }
    }
    return this;
  }

  slice(start: number, endExclusive: number): Buffer {
    if (start < 0 || endExclusive < start || endExclusive > this.size) {
      throw new RangeError(`invalid range [${start}, ${endExclusive}) for size ${this.size}`);
    }
    const out = Buffer.alloc(endExclusive - start);
    let acc = 0;
    let written = 0;
    for (const s of this.segments) {
      const segEnd = acc + s.len;
      if (segEnd <= start) { acc = segEnd; continue; }
      if (acc >= endExclusive) break;
      const localStart = Math.max(0, start - acc);
      const localEnd = Math.min(s.len, endExclusive - acc);
      if (localEnd > localStart) {
        s.buf.copy(out, written, s.start + localStart, s.start + localEnd);
        written += localEnd - localStart;
      }
      acc = segEnd;
    }
    return out;
  }

  crc32(): number {
    const hasher = new Crc32Hasher();
    for (const s of this.segments) hasher.update(s.buf.subarray(s.start, s.start + s.len));
    return hasher.digest();
  }
}
