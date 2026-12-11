/**
 * File-backed content layout.
 *
 * A restored version is represented as an ordered list of segments. Every
 * segment is a byte span in a file on disk; nothing is materialised in memory.
 *
 *   - the FULL root contributes one segment: `full:<versionId>` offset 0
 *   - a DELTA operation's inserted/replacement bytes contribute one segment
 *     per op: `ops:<versionId>` at the op's data offset inside its ops file
 *
 * Layout arithmetic (splitting and splicing) only touches segment descriptors,
 * so applying a delta with a 192 MiB replacement costs O(number of ops), not
 * O(bytes). Actual bytes are read lazily from the referenced files when a
 * request asks for a range or a full CRC pass.
 */
import type { FileHandle } from 'node:fs/promises';
import { FormatError, REASON } from './format';

export const OP_INSERT = 1;
export const OP_DELETE = 2;
export const OP_REPLACE = 3;

/** One decoded delta op, with its payload located inside the ops file. */
export interface OpDescriptor {
  kind: number;
  /** Offset in the content buffer before this op is applied. */
  offset: number;
  /** Existing bytes removed (DELETE/REPLACE); 0 for INSERT. */
  length: number;
  /** Offset of this op's data inside the version's ops file. */
  dataOffset: number;
  /** Number of data bytes stored in the ops file. */
  dataLength: number;
}

export interface FileSeg {
  /** Source key resolved to an absolute file path by the caller. */
  source: string;
  /** Byte offset inside that file. */
  offset: number;
  len: number;
}

export function fullSource(versionId: number): string {
  return `full:${versionId}`;
}

export function opsSource(versionId: number): string {
  return `ops:${versionId}`;
}

export class ContentLayout {
  readonly segs: FileSeg[] = [];
  size = 0;

  static fromRoot(rootVersionId: number, size: number): ContentLayout {
    const layout = new ContentLayout();
    if (size > 0) layout.segs.push({ source: fullSource(rootVersionId), offset: 0, len: size });
    layout.size = size;
    return layout;
  }

  clone(): ContentLayout {
    const copy = new ContentLayout();
    for (const s of this.segs) copy.segs.push({ source: s.source, offset: s.offset, len: s.len });
    copy.size = this.size;
    return copy;
  }

  private boundaryIndex(offset: number): number {
    if (offset <= 0) return 0;
    let acc = 0;
    for (let i = 0; i < this.segs.length; i += 1) {
      const len = this.segs[i].len;
      if (offset < acc + len) return i;
      if (offset === acc + len) return i + 1;
      acc += len;
    }
    return this.segs.length;
  }

  /** Introduce a segment boundary at `offset` without copying any bytes. */
  private splitAt(offset: number): void {
    if (offset <= 0 || offset >= this.size) return;
    let acc = 0;
    for (let i = 0; i < this.segs.length; i += 1) {
      const s = this.segs[i];
      if (offset <= acc + s.len) {
        const local = offset - acc;
        if (local === 0 || local === s.len) return;
        const left: FileSeg = { source: s.source, offset: s.offset, len: local };
        const right: FileSeg = { source: s.source, offset: s.offset + local, len: s.len - local };
        this.segs.splice(i, 1, left, right);
        return;
      }
      acc += s.len;
    }
    throw new FormatError(REASON.DELTA_APPLY_FAILED, `split offset ${offset} outside content size ${this.size}`);
  }

  /**
   * Apply decoded ops that live in `deltaVersionId`'s ops file. Semantics match
   * docs/FORMAT.md: offsets are sequential coordinates of the current buffer.
   */
  applyOps(ops: readonly OpDescriptor[], deltaVersionId: number): this {
    const src = opsSource(deltaVersionId);
    for (const op of ops) {
      if (op.kind === OP_INSERT) {
        if (op.offset > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `INSERT offset ${op.offset} > size ${this.size}`);
        }
        this.splitAt(op.offset);
        const i = this.boundaryIndex(op.offset);
        if (op.dataLength > 0) {
          this.segs.splice(i, 0, { source: src, offset: op.dataOffset, len: op.dataLength });
        }
        this.size += op.dataLength;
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
        this.segs.splice(i0, i1 - i0);
        this.size -= op.length;
      } else if (op.kind === OP_REPLACE) {
        if (op.offset + op.length > this.size) {
          throw new FormatError(
            REASON.DELTA_APPLY_FAILED,
            `REPLACE range [${op.offset}, ${op.offset + op.length}) exceeds size ${this.size}`,
          );
        }
        this.splitAt(op.offset);
        this.splitAt(op.offset + op.length);
        const i0 = this.boundaryIndex(op.offset);
        const i1 = this.boundaryIndex(op.offset + op.length);
        this.segs.splice(i0, i1 - i0);
        this.size -= op.length;
        const i = this.boundaryIndex(op.offset);
        if (op.dataLength > 0) {
          this.segs.splice(i, 0, { source: src, offset: op.dataOffset, len: op.dataLength });
        }
        this.size += op.dataLength;
      } else {
        throw new FormatError(REASON.DELTA_APPLY_FAILED, `unknown op kind ${op.kind}`);
      }
    }
    this.coalesce();
    return this;
  }

  /** Merge adjacent spans that are contiguous inside the same source file. */
  private coalesce(): void {
    let i = 0;
    while (i + 1 < this.segs.length) {
      const a = this.segs[i];
      const b = this.segs[i + 1];
      if (a.source === b.source && a.offset + a.len === b.offset) {
        this.segs.splice(i, 1, { source: a.source, offset: a.offset, len: a.len + b.len });
      } else {
        i += 1;
      }
    }
  }

  /** Resolve [start, endExclusive) into concrete file spans. */
  resolve(start: number, endExclusive: number): FileSeg[] {
    if (!Number.isInteger(start) || !Number.isInteger(endExclusive) || start < 0 || endExclusive < start || endExclusive > this.size) {
      throw new RangeError(`invalid range [${start}, ${endExclusive}) for size ${this.size}`);
    }
    const out: FileSeg[] = [];
    let acc = 0;
    for (const s of this.segs) {
      const segEnd = acc + s.len;
      if (segEnd <= start) {
        acc = segEnd;
        continue;
      }
      if (acc >= endExclusive) break;
      const localStart = Math.max(0, start - acc);
      const localEnd = Math.min(s.len, endExclusive - acc);
      if (localEnd > localStart) {
        out.push({ source: s.source, offset: s.offset + localStart, len: localEnd - localStart });
      }
      acc = segEnd;
    }
    return out;
  }
}

// ---------------------------------------------------------------------------
// Streaming ops decoder (ingest side).
// ---------------------------------------------------------------------------


/** Upper bound on ops per delta; protects metadata/JSON from pathological input. */
export const MAX_OPS = 5_000_000;

/**
 * Parse an inflated ops stream of unknown length, appending each op's data
 * bytes to `outFd`. The stream must end immediately after the last op's data.
 * Returns descriptors locating the data in the file.
 */
export async function decodeOpsStream(
  reader: { readExact(n: number): Promise<Buffer>; nextPiece(n: number): Promise<Buffer | null> },
  outFd: FileHandle,
): Promise<OpDescriptor[]> {
  const head = await reader.readExact(8);
  if (head.length < 8) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `ops stream too short: ${head.length}`);
  }
  const version = head.readUInt32LE(0);
  if (version !== 1) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `unsupported ops version ${version}`);
  }
  const count = head.readUInt32LE(4);
  if (count > MAX_OPS) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op count ${count} exceeds limit ${MAX_OPS}`);
  }

  let dataOffset = 0;
  const ops: OpDescriptor[] = [];
  for (let i = 0; i < count; i += 1) {
    const headBytes = await reader.readExact(21);
    if (headBytes.length < 21) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i} header truncated`);
    }
    const kind = headBytes.readUInt8(0);
    const offset = Number(headBytes.readBigUInt64LE(1));
    const dataLength = headBytes.readUInt32LE(9);
    const length = Number(headBytes.readBigUInt64LE(13));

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

    let wrote = 0;
    while (wrote < dataLength) {
      const piece = await reader.nextPiece(Math.min(dataLength - wrote, 4 * 1024 * 1024));
      if (piece === null) {
        throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: data truncated`);
      }
      await outFd.write(piece, 0, piece.length, dataOffset + wrote);
      wrote += piece.length;
    }
    ops.push({ kind, offset, length, dataOffset, dataLength });
    dataOffset += dataLength;
  }

  // No bytes may follow the final op.
  const extra = await reader.nextPiece(1);
  if (extra !== null) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, 'trailing bytes after ops');
  }
  return ops;
}
