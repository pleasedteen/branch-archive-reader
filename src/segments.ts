/**
 * Memory-bounded restored-content model.
 *
 * The classic `SegmentedContent` keeps every edited byte in Buffer segments,
 * which is fine for the 256 MiB shared root in the legacy profile but breaks
 * the 160 MiB service RSS budget for a single 192 MiB INSERT: decoding the
 * delta and copying its op data would simultaneously hold several hundred
 * MiB.
 *
 * `SegmentModel` uses the same splice/span semantics, but a segment may be
 * backed by a file (a spooled large op's raw bytes). Range reads and full
 * CRCs touch file segments through 1 MiB pread chunks, so service RSS stays
 * flat regardless of archive size.
 */
import fsp from 'node:fs/promises';
import fssync from 'node:fs';
import zlib from 'node:zlib';
import { Crc32Hasher } from './crc';
import { FormatError, REASON, decompressPayload } from './format';
import { decodeOps, OP_DELETE, OP_INSERT, OP_REPLACE, type Op } from './delta';
import { VersionUnreadableError } from './errors';
import type { Store, VersionMeta } from './store';

/** Bounded I/O chunk size (1 MiB) for file-backed segment reads / CRC. */
export const IO_CHUNK = 1024 * 1024;
/** Op data at or below this is kept as an in-memory Buffer. */
export const SMALL_OP_LIMIT = 2 * 1024 * 1024;
/** A RAW FULL root larger than this is served directly from its blob file. */
export const LARGE_ROOT_LIMIT = 16 * 1024 * 1024;

export interface FileBacking {
  /** Absolute path of the raw bytes file. */
  file: string;
  /** Start offset inside `file`. */
  start: number;
  /** View length. */
  len: number;
}

/** An op whose new bytes are either a small Buffer or a file backing. */
export interface ModelOp {
  kind: number;
  offset: number;
  length: number;
  data: Buffer | FileBacking;
}

export type SegmentDesc =
  | { kind: 'buf'; buf: Buffer; start: number; len: number }
  | { kind: 'file'; file: string; start: number; len: number };

export interface RangeSpan {
  segmentIndex: number;
  localStart: number;
  length: number;
}

function drainWritable(writable: { write(chunk: Buffer): boolean; once(event: 'drain', cb: () => void): unknown }): Promise<void> {
  return new Promise((resolve) => writable.once('drain', () => resolve()));
}

export class SegmentModel {
  segments: SegmentDesc[] = [];
  size = 0;

  static fromBuffer(buf: Buffer): SegmentModel {
    const m = new SegmentModel();
    if (buf.length > 0) m.segments.push({ kind: 'buf', buf, start: 0, len: buf.length });
    m.size = buf.length;
    return m;
  }

  static fromFile(file: string, len: number, start = 0): SegmentModel {
    const m = new SegmentModel();
    if (len > 0) m.segments.push({ kind: 'file', file, start, len });
    m.size = len;
    return m;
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
        if (s.kind === 'buf') {
          const left: SegmentDesc = { kind: 'buf', buf: s.buf, start: s.start, len: local };
          const right: SegmentDesc = { kind: 'buf', buf: s.buf, start: s.start + local, len: s.len - local };
          this.segments.splice(i, 1, left, right);
        } else {
          const left: SegmentDesc = { kind: 'file', file: s.file, start: s.start, len: local };
          const right: SegmentDesc = { kind: 'file', file: s.file, start: s.start + local, len: s.len - local };
          this.segments.splice(i, 1, left, right);
        }
        return;
      }
      acc += s.len;
    }
    throw new FormatError(REASON.DELTA_APPLY_FAILED, `split offset ${offset} outside content size ${this.size}`);
  }

  applyOps(ops: ModelOp[] | Op[]): this {
    for (const rawOp of ops) {
      const op = rawOp as ModelOp;
      const data: Buffer | FileBacking = 'data' in op ? op.data as Buffer | FileBacking : Buffer.alloc(0);
      if (op.kind === OP_INSERT) {
        if (op.offset > this.size) {
          throw new FormatError(REASON.DELTA_APPLY_FAILED, `INSERT offset ${op.offset} > size ${this.size}`);
        }
        this.splitAt(op.offset);
        const i = this.boundaryIndex(op.offset);
        if (!isEmptyData(data)) {
          this.segments.splice(i, 0, dataToSegment(data));
        }
        this.size += dataLength(data);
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
        if (!isEmptyData(data)) {
          this.segments.splice(i, 0, dataToSegment(data));
        }
        this.size += dataLength(data);
      }
    }
    return this;
  }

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
      if (localEnd > localStart) spans.push({ segmentIndex: i, localStart, length: localEnd - localStart });
      acc = segEnd;
    }
    return spans;
  }

  /** Stream [start, endExclusive) to a Writable with backpressure. */
  async writeRange(
    writable: { write(chunk: Buffer): boolean; once(event: 'drain', cb: () => void): unknown },
    start: number,
    endExclusive: number,
  ): Promise<void> {
    const spans = this.spans(start, endExclusive);
    for (const sp of spans) {
      const seg = this.segments[sp.segmentIndex];
      const segStart = seg.start + sp.localStart;
      if (seg.kind === 'buf') {
        const chunk = seg.buf.subarray(segStart, segStart + sp.length);
        if (!writable.write(chunk)) await drainWritable(writable);
      } else {
        const fh = await fsp.open(seg.file, 'r');
        try {
          let pos = segStart;
          let remaining = sp.length;
          while (remaining > 0) {
            const want = Math.min(IO_CHUNK, remaining);
            // Fresh buffer per read: a queued socket write may retain the chunk
            // past the write() call, so a reused scratch buffer could corrupt it.
            const buf = Buffer.alloc(want);
            const { bytesRead } = await fh.read(buf, 0, want, pos);
            if (bytesRead === 0) {
              throw new Error(`unexpected EOF reading file segment ${seg.file} at ${pos}`);
            }
            const piece = bytesRead === want ? buf : buf.subarray(0, bytesRead);
            if (!writable.write(piece)) await drainWritable(writable);
            pos += bytesRead;
            remaining -= bytesRead;
          }
        } finally {
          await fh.close();
        }
      }
    }
  }

  /** CRC-32 of the whole model, streaming file segments in bounded chunks. */
  async crc32(): Promise<number> {
    const hasher = new Crc32Hasher();
    for (const seg of this.segments) {
      if (seg.kind === 'buf') {
        hasher.update(seg.buf.subarray(seg.start, seg.start + seg.len));
      } else {
        const fh = await fsp.open(seg.file, 'r');
        try {
          let pos = seg.start;
          let remaining = seg.len;
          while (remaining > 0) {
            const want = Math.min(IO_CHUNK, remaining);
            const buf = Buffer.allocUnsafe(want);
            const { bytesRead } = await fh.read(buf, 0, want, pos);
            if (bytesRead === 0) throw new Error(`unexpected EOF CRC-reading ${seg.file}`);
            hasher.update(buf.subarray(0, bytesRead));
            pos += bytesRead;
            remaining -= bytesRead;
          }
        } finally {
          await fh.close();
        }
      }
    }
    return hasher.digest() >>> 0;
  }
}

function dataLength(data: Buffer | FileBacking): number {
  return Buffer.isBuffer(data) ? data.length : data.len;
}

function isEmptyData(data: Buffer | FileBacking): boolean {
  return dataLength(data) === 0;
}

function dataToSegment(data: Buffer | FileBacking): SegmentDesc {
  return Buffer.isBuffer(data)
    ? { kind: 'buf', buf: data, start: 0, len: data.length }
    : { kind: 'file', file: data.file, start: data.start, len: data.len };
}

// ---------------------------------------------------------------------------
// Streaming ops parser
// ---------------------------------------------------------------------------

export interface LargeSink {
  write(chunk: Buffer): Promise<void> | void;
  /** Called once after exactly dataLength bytes; returns the backing desc. */
  close(): Promise<FileBacking> | FileBacking;
}

export interface LargeOpHandler {
  begin(opIndex: number, dataLength: number): Promise<LargeSink> | LargeSink;
}

/**
 * Parse a decompressed ops byte stream without materializing large op data.
 * Small op payloads are collected into Buffers; large ones are routed through
 * `handler` (normally a spool file sink). Header validation mirrors
 * `decodeOps` so malformed streams map to the same DELTA_OPS_MALFORMED code.
 */
export async function parseOpsByteStream(
  source: AsyncIterable<Buffer>,
  largeHandler: LargeOpHandler,
  smallLimit = SMALL_OP_LIMIT,
): Promise<ModelOp[]> {
  const iterator = source[Symbol.asyncIterator]();
  let pushback: Buffer | null = null;

  const pull = async (): Promise<Buffer | null> => {
    if (pushback) {
      const b = pushback;
      pushback = null;
      return b;
    }
    const r = await iterator.next();
    return r.done ? null : (r.value as Buffer);
  };

  const readN = async (n: number, what: string): Promise<Buffer> => {
    const out = Buffer.alloc(n);
    let off = 0;
    while (off < n) {
      const c = await pull();
      if (!c) {
        throw new FormatError(REASON.DELTA_OPS_MALFORMED, `ops stream truncated while reading ${what} (${off}/${n})`);
      }
      const take = Math.min(c.length, n - off);
      c.copy(out, off, 0, take);
      off += take;
      if (take < c.length) pushback = c.subarray(take);
    }
    return out;
  };

  const readData = async (opIndex: number, n: number): Promise<Buffer | FileBacking> => {
    if (n <= smallLimit) {
      const parts: Buffer[] = [];
      let got = 0;
      while (got < n) {
        const c = await pull();
        if (!c) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${opIndex}: data truncated (${got}/${n})`);
        const take = Math.min(c.length, n - got);
        parts.push(Buffer.from(c.subarray(0, take)));
        got += take;
        if (take < c.length) pushback = c.subarray(take);
      }
      return Buffer.concat(parts, n);
    }
    const sink = await largeHandler.begin(opIndex, n);
    let got = 0;
    while (got < n) {
      const c = await pull();
      if (!c) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${opIndex}: large data truncated (${got}/${n})`);
      const take = Math.min(c.length, n - got);
      const piece = take === c.length ? c : c.subarray(0, take);
      await sink.write(piece);
      got += take;
      if (take < c.length) pushback = c.subarray(take);
    }
    return await sink.close();
  };

  const head = await readN(8, 'ops header');
  const version = head.readUInt32LE(0);
  const count = head.readUInt32LE(4);
  if (version !== 1) throw new FormatError(REASON.DELTA_OPS_MALFORMED, `unsupported ops version ${version}`);

  const ops: ModelOp[] = [];
  for (let i = 0; i < count; i += 1) {
    const h = await readN(21, `op ${i} header`);
    const kind = h.readUInt8(0);
    const offset = Number(h.readBigUInt64LE(1));
    const dataLength = h.readUInt32LE(9);
    const length = Number(h.readBigUInt64LE(13));
    if (kind !== OP_INSERT && kind !== OP_DELETE && kind !== OP_REPLACE) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: unknown kind ${kind}`);
    }
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(length) || length < 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: bad offset/length`);
    }
    if (kind === OP_DELETE && dataLength !== 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: DELETE must carry no data`);
    }
    if (kind === OP_INSERT && length !== 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `op ${i}: INSERT length must be 0`);
    }
    let data: Buffer | FileBacking = Buffer.alloc(0);
    if (dataLength > 0) data = await readData(i, dataLength);
    ops.push({ kind, offset, length, data });
  }

  const trailing = await pull();
  if (trailing !== null) {
    throw new FormatError(REASON.DELTA_OPS_MALFORMED, 'trailing bytes after ops stream');
  }
  return ops;
}

// ---------------------------------------------------------------------------
// Ops cache + parent-chain model construction for HTTP reads / verification
// ---------------------------------------------------------------------------

const opsCache = new Map<string, ModelOp[]>();

function opsCacheKey(archiveId: string, versionId: number): string {
  return `${archiveId}\u0000${versionId}`;
}

/** Seed the ops cache right after streaming ingestion (same process reads). */
export function rememberModelOps(archiveId: string, versionId: number, ops: ModelOp[]): void {
  opsCache.set(opsCacheKey(archiveId, versionId), ops);
}

async function loadModelOps(store: Store, archiveId: string, meta: VersionMeta): Promise<ModelOp[]> {
  const key = opsCacheKey(archiveId, meta.versionId);
  const cached = opsCache.get(key);
  if (cached) return cached;

  // Small compressed delta: the proven one-shot decode path (bounded size).
  if (meta.payloadLength <= IO_CHUNK * 4 || !meta.largeOps || meta.largeOps.length === 0) {
    const payload = await store.readBlob(archiveId, meta.versionId);
    const opsBytes = decompressPayload(payload, meta.codec);
    const ops: ModelOp[] = decodeOps(opsBytes).map((op: Op) => ({
      kind: op.kind,
      offset: op.offset,
      length: op.length,
      data: op.data,
    }));
    opsCache.set(key, ops);
    return ops;
  }

  // Large delta: stream the compressed blob through inflate and parse ops with
  // large data discarded (the raw bytes already live in spool files).
  const blobPath = store.blobPath(archiveId, meta.versionId);
  const input = fssync.createReadStream(blobPath);
  const inflated = meta.codec === 1 ? input.pipe(zlib.createInflateRaw()) : input;
  const refs = new Map(meta.largeOps.map((r) => [r.opIndex, r]));
  const handler: LargeOpHandler = {
    async begin(opIndex, dataLength): Promise<LargeSink> {
      const ref = refs.get(opIndex);
      const rel = ref?.file ?? store.spoolRelPath(meta.versionId, opIndex);
      const abs = store.archiveAbsPath(archiveId, rel);
      if (fssync.existsSync(abs)) {
        return { write() { /* discard: bytes are in the spool file */ }, close: () => ({ file: abs, start: 0, len: dataLength }) };
      }
      // Self-heal: spool missing (e.g. state copied without spool dir).
      const sink = await store.createFileSink(archiveId, rel);
      return {
        write: (c) => sink.write(c),
        close: async () => {
          await sink.commit();
          return { file: abs, start: 0, len: dataLength };
        },
      };
    },
  };
  const ops = await parseOpsByteStream(inflated as unknown as AsyncIterable<Buffer>, handler);
  opsCache.set(key, ops);
  return ops;
}

/**
 * Build the bounded restored model for a readable target version by walking
 * its parent chain root-most first. Ancestor status/guard rules match
 * `content.restoreChain` (kept for the legacy in-memory path).
 */
export async function buildRestoredModel(store: Store, archiveId: string, target: VersionMeta): Promise<SegmentModel> {
  const chain: VersionMeta[] = [target];
  let current = target;
  const guard = new Set<number>([target.versionId]);
  for (let hops = 0; hops < 100000; hops += 1) {
    if (current.recordType === 1 /* RECORD_TYPE_FULL */ || current.parentId === 0) break;
    const parent = await store.getVersionMeta(archiveId, current.parentId);
    if (!parent) {
      throw new VersionUnreadableError(
        { ...current, status: 'corrupt', reason: REASON.PARENT_NOT_FOUND },
        `parent version ${current.parentId} of ${current.versionId} is missing`,
      );
    }
    if (parent.status !== 'readable') throw new VersionUnreadableError(parent);
    if (guard.has(parent.versionId)) {
      throw new VersionUnreadableError(
        { ...current, status: 'corrupt', reason: 'PARENT_CHAIN_CYCLE' },
        `parent chain cycle at version ${parent.versionId}`,
      );
    }
    guard.add(parent.versionId);
    chain.push(parent);
    current = parent;
  }
  if (current.recordType !== 1 && current.parentId !== 0) {
    throw new VersionUnreadableError(current, 'parent chain too deep');
  }

  const root = chain[chain.length - 1];
  let model: SegmentModel;
  if (root.rootSpool) {
    model = SegmentModel.fromFile(store.archiveAbsPath(archiveId, root.rootSpool), root.restoredSize);
  } else if (root.recordType === 1 && root.codec === 0 /* CODEC_RAW */ && root.restoredSize > LARGE_ROOT_LIMIT) {
    // The RAW blob itself is the restored content: serve it file-backed.
    model = SegmentModel.fromFile(store.blobPath(archiveId, root.versionId), root.restoredSize);
  } else {
    if (!root.blob) throw new Error(`readable root ${root.versionId} has no blob`);
    const rootPayload = await store.readBlob(archiveId, root.versionId);
    const rootContent = decompressPayload(rootPayload, root.codec);
    if (rootContent.length !== root.restoredSize) {
      throw new Error(`root ${root.versionId} restored size ${rootContent.length} != declared ${root.restoredSize}`);
    }
    model = SegmentModel.fromBuffer(rootContent);
  }

  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    const ops = await loadModelOps(store, archiveId, delta);
    model.applyOps(ops);
  }
  if (model.size !== target.restoredSize) {
    throw new Error(`restored size ${model.size} != declared ${target.restoredSize} for v${target.versionId}`);
  }
  return model;
}
