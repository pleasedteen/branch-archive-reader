/**
 * Instrument archive scenarios for the required one-command comparison.
 *
 * Both archive classes are received from the same 1 MiB original FULL:
 *
 *  - `inst-small` (class 1): the 1 MiB original plus 24 derived edits whose
 *    compressed DELTA payloads sum to strictly less than 4 MiB.
 *  - `inst-big`   (class 2): the 1 MiB original plus ONE delta carrying a
 *    single 192 MiB INSERT of near-incompressible instrument samples, followed
 *    by six small edits that touch the inserted segment at deep offsets.
 *  - `inst-offbyone`: the class-2 topology with a surgical fault: the LAST
 *    edit (v5) declares `restoredSize = actual + 1` while every checksum is
 *    recomputed and valid, so the service must classify v5 itself as
 *    `corrupt/RESTORED_SIZE_MISMATCH`; its child v6 is `blocked`; a later
 *    side branch v7→v8→v9 descending from the last intact ancestor v4 stays
 *    fully readable and range-exact.
 *
 * The driver-side oracle uses the same SegmentedContent semantics as the
 * format; the 192 MiB sample buffer and its compressed frame are shared
 * between `inst-big` and `inst-offbyone` to keep generator memory/time low.
 */
import zlib from 'node:zlib';
import { Crc32Hasher, crc32 } from './crc';
import {
  CODEC_DEFLATE_RAW,
  CODEC_RAW,
  RECORD_TYPE_DELTA,
  RECORD_TYPE_FULL,
  buildRecordFrame,
  compressPayload,
  recordFrameChunks,
  writeArchiveHeader,
  type RecordHeaderFields,
} from './format';
import {
  SegmentedContent,
  deleteOp,
  encodeOps,
  insertOp,
  replaceOp,
  type Op,
} from './delta';
import { fillRandom, makeRng, type VersionExpectation } from './builder';

export const MIB = 1024 * 1024;
/** The common 1 MiB original version both archive classes start from. */
export const ORIGINAL_BYTES = 1 * MIB;
/** The single large insertion of class 2. */
export const BIG_INSERT_BYTES = 192 * MIB;
/** Class-1 budget: aggregate compressed incremental payloads < 4 MiB. */
export const SMALL_DELTA_COMPRESSED_LIMIT = 4 * MIB;
/** Service per-incarnation peak RSS hard limit. */
export const SERVICE_RSS_LIMIT_BYTES = 160 * MIB;
/** Whole comparison command budget. */
export const REPLAY_BUDGET_MS = 80_000;

export const SMALL_ARCHIVE_ID = 'inst-small';
export const BIG_ARCHIVE_ID = 'inst-big';
export const BAD_ARCHIVE_ID = 'inst-offbyone';

export interface Probe {
  start: number;
  end: number; // inclusive
  label: string;
}

export interface InstrumentExpectation extends VersionExpectation {
  /** Header-declared restored size (differs from actual for the tampered v5). */
  declaredSize?: number;
  /** Oracle-computed true restored size. */
  actualSize?: number;
}

export interface TamperInfo {
  versionId: number;
  trueSize: number;
  declaredSize: number;
  trueCrc: number;
}

export interface InstrumentPlan {
  archiveId: string;
  label: string;
  chunks: Buffer[];
  expectations: InstrumentExpectation[];
  /** Driver oracle restored models keyed by readable version id. */
  oracle: Map<number, SegmentedContent>;
  /** Exact byte-range probes per readable version. */
  probes: Map<number, Probe[]>;
  /** Sum of compressed DELTA wire payload lengths (class-1 budget metric). */
  compressedDeltaBytes: number;
  bigVersionId: number;
  tamper?: TamperInfo;
  badVersionId?: number;
  childVersionId?: number;
  sideRootVersionId?: number;
  sideVersionIds: number[];
}

// ---------------------------------------------------------------------------
// Shared deterministic data
// ---------------------------------------------------------------------------

let sharedBase: Buffer | null = null;

/** Deterministic 1 MiB instrument original: ASCII identity block + waveform. */
export function instrumentBase(): Buffer {
  if (sharedBase) return sharedBase;
  const buf = Buffer.alloc(ORIGINAL_BYTES);
  const identity = Buffer.from(
    'LABARC/1 INSTRUMENT ORIGINAL v1 — 1 MiB reference sample set (seed 0x1A2B3C4D)\n',
    'ascii',
  );
  identity.copy(buf, 0);
  // Smooth deterministic waveform bytes over the remainder (compressible).
  for (let i = identity.length; i < buf.length; i += 1) {
    const t = i - identity.length;
    buf[i] = (128 + 96 * Math.sin(t / 37) + 48 * Math.sin(t / 11)) | 0;
  }
  sharedBase = buf;
  return buf;
}

let sharedBig: Buffer | null = null;

/** 192 MiB near-incompressible deterministic instrument samples. */
export function instrumentBig(): Buffer {
  if (sharedBig) return sharedBig;
  const buf = Buffer.alloc(BIG_INSERT_BYTES);
  fillRandom(buf, 0x1920bade);
  sharedBig = buf;
  return buf;
}

interface SharedV1Frame {
  chunks: Buffer[];
  header: RecordHeaderFields;
  contentCrc: number;
}

let sharedV1: SharedV1Frame | null = null;

/** The shared 1 MiB RAW FULL v1 frame (identical in all three archives). */
function baseV1Frame(): SharedV1Frame {
  if (sharedV1) return sharedV1;
  const base = instrumentBase();
  const contentCrc = crc32(base) >>> 0;
  const header: RecordHeaderFields = {
    recordType: RECORD_TYPE_FULL,
    versionId: 1,
    parentId: 0,
    restoredSize: base.length,
    codec: CODEC_RAW,
    payloadLength: base.length,
    payloadCrc32: contentCrc,
    contentCrc32: contentCrc,
  };
  const parts = recordFrameChunks(header, base);
  sharedV1 = { chunks: [parts.prefix, parts.header, parts.payload, parts.trailer], header, contentCrc };
  return sharedV1;
}

interface SharedBigV2Frame {
  chunks: Buffer[];
  header: RecordHeaderFields;
  ops: Op[];
  payload: Buffer;
  contentCrc: number;
  restoredSize: number;
}

let sharedBigV2: SharedBigV2Frame | null = null;

/**
 * The shared class-2 v2 frame: one INSERT of exactly 192 MiB at offset 1 MiB
 * (right after the original). Deflate level 1 keeps generation fast; the
 * high-entropy samples stay ~192 MiB on the wire, which is what forces the
 * service's bounded streaming path.
 */
function bigV2Frame(): SharedBigV2Frame {
  if (sharedBigV2) return sharedBigV2;
  const base = instrumentBase();
  const big = instrumentBig();
  const ops: Op[] = [insertOp(base.length, big)];
  const opsBytes = encodeOps(ops);
  const payload = zlib.deflateRawSync(opsBytes, { level: 1 });
  const hasher = new Crc32Hasher();
  hasher.update(base);
  hasher.update(big);
  const contentCrc = hasher.digest() >>> 0;
  const restoredSize = base.length + big.length;
  const header: RecordHeaderFields = {
    recordType: RECORD_TYPE_DELTA,
    versionId: 2,
    parentId: 1,
    restoredSize,
    codec: CODEC_DEFLATE_RAW,
    payloadLength: payload.length,
    payloadCrc32: crc32(payload) >>> 0,
    contentCrc32: contentCrc,
  };
  const parts = recordFrameChunks(header, payload);
  sharedBigV2 = {
    chunks: [parts.prefix, parts.header, parts.payload, parts.trailer],
    header,
    ops,
    payload,
    contentCrc,
    restoredSize,
  };
  return sharedBigV2;
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

function archiveHeader(label: string, createdAtMs: number): Buffer {
  return writeArchiveHeader(label, createdAtMs);
}

interface BuiltDelta {
  chunks: Buffer[];
  header: RecordHeaderFields;
  contentCrc: number;
  compressedBytes: number;
  restored: SegmentedContent;
}

/** Encode one small delta op set against an oracle model and build wire chunks. */
function buildDelta(
  vid: number,
  parentId: number,
  ops: Op[],
  parentOracle: SegmentedContent,
): BuiltDelta {
  const restored = forkModel(parentOracle).applyOps(ops);
  const opsBytes = encodeOps(ops);
  const payload = compressPayload(opsBytes, CODEC_DEFLATE_RAW, 1);
  const contentCrc = restored.crc32() >>> 0;
  const header: RecordHeaderFields = {
    recordType: RECORD_TYPE_DELTA,
    versionId: vid,
    parentId,
    restoredSize: restored.size,
    codec: CODEC_DEFLATE_RAW,
    payloadLength: payload.length,
    payloadCrc32: crc32(payload) >>> 0,
    contentCrc32: contentCrc,
  };
  const parts = recordFrameChunks(header, payload);
  return {
    chunks: [parts.prefix, parts.header, parts.payload, parts.trailer],
    header,
    contentCrc,
    compressedBytes: payload.length,
    restored,
  };
}

function forkModel(parent: SegmentedContent): SegmentedContent {
  const child = new SegmentedContent();
  child.segments = parent.segments.slice();
  child.size = parent.size;
  return child;
}

/** Structured, highly compressible instrument-edit payload with an identity tag. */
function waveEditData(length: number, vid: number, tag: string): Buffer {
  const buf = Buffer.alloc(length);
  const record = Buffer.alloc(64);
  for (let block = 0; block * 64 < length; block += 1) {
    record.writeUInt32LE((vid * 1_000_003 + block) >>> 0, 0);
    record.writeUInt32LE(block >>> 0, 4);
    for (let i = 8; i < 64; i += 1) {
      record[i] = (128 + 100 * Math.sin((block * 64 + i) / 9) + 40 * Math.sin(i / 3)) | 0;
    }
    record.copy(buf, block * 64, 0, Math.min(64, length - block * 64));
  }
  const tagBytes = Buffer.from(`LABARC-INST v${vid} ${tag} `, 'ascii');
  tagBytes.copy(buf, 0, 0, Math.min(tagBytes.length, length));
  return buf;
}

function clampProbe(start: number, len: number, size: number, label: string): Probe | null {
  const s = Math.max(0, Math.min(start, size - 1));
  const e = Math.min(size - 1, s + len - 1);
  if (e < s) return null;
  return { start: s, end: e, label };
}

function standardProbes(size: number, focus?: Probe): Probe[] {
  const probes: Probe[] = [
    { start: 0, end: Math.min(4095, size - 1), label: 'head-4KiB' },
  ];
  const mid = Math.floor(size / 2);
  probes.push({ start: mid, end: Math.min(size - 1, mid + 65535), label: 'mid-64KiB' });
  if (size >= 8192) probes.push({ start: size - 8192, end: size - 1, label: 'tail-8KiB' });
  if (focus) probes.push(focus);
  return probes;
}

/** Focus probe around a single-op delta's effect in the restored coordinates. */
function focusProbe(op: Op, restoredSize: number, label: string): Probe {
  if (op.kind === 2 /* DELETE */) {
    return clampProbe(Math.max(0, op.offset - 512), 1024, restoredSize, label)
      ?? { start: 0, end: Math.min(1023, restoredSize - 1), label };
  }
  const dataLen = op.data.length;
  return clampProbe(op.offset, Math.min(4096, Math.max(1, dataLen)), restoredSize, label)
    ?? { start: 0, end: Math.min(4095, restoredSize - 1), label };
}

// ---------------------------------------------------------------------------
// Archive class 1: 1 MiB original + 24 compressed-small incremental edits
// ---------------------------------------------------------------------------

export function buildSmallInstrumentPlan(archiveId: string = SMALL_ARCHIVE_ID): InstrumentPlan {
  const label = 'labarc instrument class-1: 1MiB original + 24 compressed deltas (<4MiB)';
  const chunks: Buffer[] = [archiveHeader(label, 1_700_000_001_000)];
  const expectations: InstrumentExpectation[] = [];
  const oracle = new Map<number, SegmentedContent>();
  const probes = new Map<number, Probe[]>();
  let compressedDeltaBytes = 0;

  const v1 = baseV1Frame();
  chunks.push(...v1.chunks);
  const base = instrumentBase();
  oracle.set(1, SegmentedContent.fromBuffer(base));
  expectations.push({
    versionId: 1, parentId: 0, recordType: RECORD_TYPE_FULL, status: 'readable',
    restoredSize: base.length, contentCrc: v1.contentCrc,
  });
  probes.set(1, standardProbes(base.length));

  const rng = makeRng(0x51a7c0de);
  const DERIVED = 24;
  for (let vid = 2; vid <= 1 + DERIVED; vid += 1) {
    const parentId = vid - 1;
    const parentOracle = oracle.get(parentId)!;
    const parentSize = parentOracle.size;
    const cycle = (vid - 2) % 3;
    let ops: Op[];
    let focusLabel: string;
    if (cycle === 0) {
      const dataLen = 32 * MIB / 1024 + Math.floor(rng() % (200 * 1024)); // 32..232 KiB
      const data = waveEditData(dataLen, vid, 'INSERT');
      const offset = Math.floor(rng() % (parentSize + 1));
      ops = [insertOp(offset, data)];
      focusLabel = 'insert-site';
    } else if (cycle === 1) {
      const len = 1 + Math.floor(rng() % 4096);
      const offset = Math.floor(rng() % (parentSize - len));
      ops = [deleteOp(offset, len)];
      focusLabel = 'delete-junction';
    } else {
      const oldLen = 1 + Math.floor(rng() % 2048);
      const newLen = 16 * 1024 + Math.floor(rng() % (112 * 1024)); // 16..128 KiB
      const data = waveEditData(newLen, vid, 'REPLACE');
      const offset = Math.floor(rng() % (parentSize - oldLen));
      ops = [replaceOp(offset, oldLen, data)];
      focusLabel = 'replace-site';
    }
    const built = buildDelta(vid, parentId, ops, parentOracle);
    chunks.push(...built.chunks);
    oracle.set(vid, built.restored);
    compressedDeltaBytes += built.compressedBytes;
    expectations.push({
      versionId: vid, parentId, recordType: RECORD_TYPE_DELTA, status: 'readable',
      restoredSize: built.header.restoredSize, contentCrc: built.contentCrc,
    });
    const focus = focusProbe(ops[0], built.restored.size, focusLabel);
    probes.set(vid, standardProbes(built.restored.size, focus));
  }

  if (compressedDeltaBytes >= SMALL_DELTA_COMPRESSED_LIMIT) {
    throw new Error(`class-1 compressed deltas ${compressedDeltaBytes} >= ${SMALL_DELTA_COMPRESSED_LIMIT}`);
  }

  return {
    archiveId, label, chunks, expectations, oracle, probes,
    compressedDeltaBytes, bigVersionId: 0, sideVersionIds: [],
  };
}

// ---------------------------------------------------------------------------
// Archive class 2 (good): 1 MiB original + 192 MiB single insert + later edits
// ---------------------------------------------------------------------------

/** Six small edits applied after the big insertion, all targeting the segment. */
interface BigEditSpec {
  vid: number;
  frac: number; // offset as a fraction of the current restored size
  kind: 'replace' | 'insert' | 'delete';
  oldLen: number;
  newLen: number;
  tag: string;
}

const BIG_EDITS: BigEditSpec[] = [
  { vid: 3, frac: 0.33, kind: 'replace', oldLen: 4096, newLen: 4096, tag: 'E3-REPLACE-DEEP' },
  { vid: 4, frac: 0.55, kind: 'insert', oldLen: 0, newLen: 8192, tag: 'E4-INSERT-MID' },
  { vid: 5, frac: 0.70, kind: 'delete', oldLen: 2048, newLen: 0, tag: 'E5-DELETE-DEEP' },
  { vid: 6, frac: 0.85, kind: 'replace', oldLen: 8192, newLen: 12288, tag: 'E6-REPLACE-TAIL' },
  { vid: 7, frac: 0.20, kind: 'insert', oldLen: 0, newLen: 4096, tag: 'E7-INSERT-EARLY' },
  { vid: 8, frac: 0.95, kind: 'replace', oldLen: 1024, newLen: 1024, tag: 'E8-REPLACE-NEAR-TAIL' },
];

function editData(spec: BigEditSpec): Buffer {
  const data = Buffer.alloc(spec.newLen);
  const tag = Buffer.from(`LABARC-INST-BIG v${spec.vid} ${spec.tag} `, 'ascii');
  tag.copy(data, 0);
  if (spec.newLen > tag.length) fillRandom(data.subarray(tag.length), (0xb16000 + spec.vid) >>> 0);
  return data;
}

export function buildBigInstrumentPlan(archiveId: string = BIG_ARCHIVE_ID): InstrumentPlan {
  const label = 'labarc instrument class-2: 1MiB original + single 192MiB insert + 6 edits';
  const chunks: Buffer[] = [archiveHeader(label, 1_700_000_002_000)];
  const expectations: InstrumentExpectation[] = [];
  const oracle = new Map<number, SegmentedContent>();
  const probes = new Map<number, Probe[]>();
  let compressedDeltaBytes = 0;

  const v1 = baseV1Frame();
  chunks.push(...v1.chunks);
  const base = instrumentBase();
  oracle.set(1, SegmentedContent.fromBuffer(base));
  expectations.push({ versionId: 1, parentId: 0, recordType: RECORD_TYPE_FULL, status: 'readable', restoredSize: base.length, contentCrc: v1.contentCrc });
  probes.set(1, standardProbes(base.length));

  const v2 = bigV2Frame();
  chunks.push(...v2.chunks);
  const bigOracle = SegmentedContent.fromBuffer(base).applyOps(v2.ops);
  oracle.set(2, bigOracle);
  compressedDeltaBytes += v2.payload.length;
  expectations.push({
    versionId: 2, parentId: 1, recordType: RECORD_TYPE_DELTA, status: 'readable',
    restoredSize: v2.restoredSize, contentCrc: v2.contentCrc,
  });
  // Head of the 1 MiB original, the base/insert boundary, two deep windows
  // inside the 192 MiB segment, and the very tail.
  const deepA = ORIGINAL_BYTES + 64 * MIB + 1000;
  const deepB = ORIGINAL_BYTES + 128 * MIB;
  probes.set(2, [
    { start: 0, end: 4095, label: 'original-head' },
    clampProbe(ORIGINAL_BYTES - 128, 256, v2.restoredSize, 'base-insert-boundary')!,
    clampProbe(deepA, 65536, v2.restoredSize, 'deep-64MiB-window')!,
    clampProbe(deepB, 65536, v2.restoredSize, 'deep-128MiB-window')!,
    { start: v2.restoredSize - 8192, end: v2.restoredSize - 1, label: 'big-tail-8KiB' },
  ]);

  for (const spec of BIG_EDITS) {
    const parentId = spec.vid - 1;
    const parentOracle = oracle.get(parentId)!;
    const parentSize = parentOracle.size;
    const offset = Math.floor(parentSize * spec.frac);
    let ops: Op[];
    if (spec.kind === 'insert') ops = [insertOp(offset, editData(spec))];
    else if (spec.kind === 'delete') ops = [deleteOp(offset, spec.oldLen)];
    else ops = [replaceOp(offset, spec.oldLen, editData(spec))];
    const built = buildDelta(spec.vid, parentId, ops, parentOracle);
    chunks.push(...built.chunks);
    oracle.set(spec.vid, built.restored);
    compressedDeltaBytes += built.compressedBytes;
    expectations.push({
      versionId: spec.vid, parentId, recordType: RECORD_TYPE_DELTA, status: 'readable',
      restoredSize: built.header.restoredSize, contentCrc: built.contentCrc,
    });
    const focus = focusProbe(ops[0], built.restored.size, `${spec.tag}-site`);
    probes.set(spec.vid, standardProbes(built.restored.size, focus));
  }

  return {
    archiveId, label, chunks, expectations, oracle, probes,
    compressedDeltaBytes, bigVersionId: 2, sideVersionIds: [],
  };
}

// ---------------------------------------------------------------------------
// Off-by-one corruption topology
// ---------------------------------------------------------------------------

/**
 * Build the fault-injection archive:
 *   v1 1 MiB original (good)
 *   v2 192 MiB single insert (good, shared frame)
 *   v3, v4 good edits into the big segment
 *   v5 LAST EDIT — header restoredSize = true+1, all CRCs recomputed (corrupt)
 *   v6 child of v5 — valid frame, parent corrupt -> blocked
 *   v7->v8->v9 intact side branch descending from v4 (readable)
 */
export function buildOffByOnePlan(archiveId: string = BAD_ARCHIVE_ID): InstrumentPlan {
  const label = 'labarc instrument off-by-one: last edit declares size+1; child blocked; side branch alive';
  const chunks: Buffer[] = [archiveHeader(label, 1_700_000_003_000)];
  const expectations: InstrumentExpectation[] = [];
  const oracle = new Map<number, SegmentedContent>();
  const probes = new Map<number, Probe[]>();
  let compressedDeltaBytes = 0;
  const sideVersionIds: number[] = [7, 8, 9];

  const v1 = baseV1Frame();
  chunks.push(...v1.chunks);
  const base = instrumentBase();
  oracle.set(1, SegmentedContent.fromBuffer(base));
  expectations.push({ versionId: 1, parentId: 0, recordType: RECORD_TYPE_FULL, status: 'readable', restoredSize: base.length, contentCrc: v1.contentCrc });
  probes.set(1, standardProbes(base.length));

  const v2 = bigV2Frame();
  chunks.push(...v2.chunks);
  oracle.set(2, SegmentedContent.fromBuffer(base).applyOps(v2.ops));
  compressedDeltaBytes += v2.payload.length;
  expectations.push({ versionId: 2, parentId: 1, recordType: RECORD_TYPE_DELTA, status: 'readable', restoredSize: v2.restoredSize, contentCrc: v2.contentCrc });
  probes.set(2, [
    { start: 0, end: 4095, label: 'original-head' },
    clampProbe(ORIGINAL_BYTES + 96 * MIB + 777, 65536, v2.restoredSize, 'deep-96MiB-window')!,
    { start: v2.restoredSize - 4096, end: v2.restoredSize - 1, label: 'big-tail' },
  ]);

  // v3 and v4: two good edits before the faulty last edit.
  const e3: BigEditSpec = { vid: 3, frac: 0.4, kind: 'replace', oldLen: 2048, newLen: 2048, tag: 'GOOD-v3' };
  const ops3 = [replaceOp(
    Math.floor(oracle.get(2)!.size * e3.frac), e3.oldLen, editData(e3),
  )];
  const built3 = buildDelta(3, 2, ops3, oracle.get(2)!);
  chunks.push(...built3.chunks);
  oracle.set(3, built3.restored);
  compressedDeltaBytes += built3.compressedBytes;
  expectations.push({ versionId: 3, parentId: 2, recordType: RECORD_TYPE_DELTA, status: 'readable', restoredSize: built3.header.restoredSize, contentCrc: built3.contentCrc });
  probes.set(3, standardProbes(built3.restored.size, focusProbe(ops3[0], built3.restored.size, 'v3-site')));

  const e4: BigEditSpec = { vid: 4, frac: 0.6, kind: 'insert', oldLen: 0, newLen: 6144, tag: 'GOOD-v4' };
  const ops4 = [insertOp(Math.floor(oracle.get(3)!.size * e4.frac), editData(e4))];
  const built4 = buildDelta(4, 3, ops4, oracle.get(3)!);
  chunks.push(...built4.chunks);
  oracle.set(4, built4.restored);
  compressedDeltaBytes += built4.compressedBytes;
  expectations.push({ versionId: 4, parentId: 3, recordType: RECORD_TYPE_DELTA, status: 'readable', restoredSize: built4.header.restoredSize, contentCrc: built4.contentCrc });
  probes.set(4, standardProbes(built4.restored.size, focusProbe(ops4[0], built4.restored.size, 'v4-site')));

  // ---- v5: the LAST EDIT with the surgical +1 size declaration -------------
  const badOpData = Buffer.alloc(2048);
  const badTag = Buffer.from('LABARC-INST-BAD v5 LAST-EDIT off-by-one declaration ', 'ascii');
  badTag.copy(badOpData, 0);
  fillRandom(badOpData.subarray(badTag.length), 0x88_05);
  const badOffset = Math.floor(oracle.get(4)!.size * 0.8);
  const badOps = [replaceOp(badOffset, 2048, badOpData)];
  const trueV5 = forkModel(oracle.get(4)!).applyOps(badOps);
  const trueSize = trueV5.size;
  const trueCrc = trueV5.crc32() >>> 0;
  const badOpsBytes = encodeOps(badOps);
  const badPayload = compressPayload(badOpsBytes, CODEC_DEFLATE_RAW, 1);
  compressedDeltaBytes += badPayload.length;
  const correctHeader: RecordHeaderFields = {
    recordType: RECORD_TYPE_DELTA,
    versionId: 5,
    parentId: 4,
    restoredSize: trueSize,
    codec: CODEC_DEFLATE_RAW,
    payloadLength: badPayload.length,
    payloadCrc32: crc32(badPayload) >>> 0,
    contentCrc32: trueCrc,
  };
  const correctFrame = buildRecordFrame(correctHeader, badPayload);
  const declaredSize = trueSize + 1;
  const tamperedFrame = tamperRestoredSize(correctFrame, declaredSize);
  chunks.push(tamperedFrame);
  expectations.push({
    versionId: 5, parentId: 4, recordType: RECORD_TYPE_DELTA, status: 'corrupt',
    reason: REASON_RESTORED_SIZE_MISMATCH,
    restoredSize: declaredSize,
    declaredSize,
    actualSize: trueSize,
    contentCrc: trueCrc,
  });

  // ---- v6: valid child of corrupt v5 -> blocked ---------------------------
  const childData = Buffer.from('LABARC-INST-BAD v6 CHILD-OF-CORRUPT-v5', 'ascii');
  const ops6 = [insertOp(Math.floor(trueV5.size * 0.5), childData)];
  const built6 = buildDelta(6, 5, ops6, trueV5);
  chunks.push(...built6.chunks);
  expectations.push({
    versionId: 6, parentId: 5, recordType: RECORD_TYPE_DELTA, status: 'blocked',
    reason: 'PARENT_UNREADABLE',
    blockedByVersion: 5,
    blockedByReason: REASON_RESTORED_SIZE_MISMATCH,
    restoredSize: built6.header.restoredSize,
  });

  // ---- v7->v8->v9: intact side branch from the last good ancestor v4 -------
  const sideSpecs: Array<{ vid: number; parent: number; frac: number; kind: BigEditSpec['kind']; len: number; tag: string }> = [
    { vid: 7, parent: 4, frac: 0.5, kind: 'replace', len: 512, tag: 'SIDE-v7-FROM-v4' },
    { vid: 8, parent: 7, frac: 0.62, kind: 'insert', len: 2048, tag: 'SIDE-v8' },
    { vid: 9, parent: 8, frac: 0.9, kind: 'replace', len: 1024, tag: 'SIDE-v9-DEEP' },
  ];
  for (const spec of sideSpecs) {
    const parentOracle = oracle.get(spec.parent)!;
    const offset = Math.floor(parentOracle.size * spec.frac);
    let ops: Op[];
    if (spec.kind === 'insert') {
      const data = Buffer.alloc(spec.len);
      Buffer.from(`LABARC-INST ${spec.tag} `, 'ascii').copy(data, 0);
      fillRandom(data.subarray(32), (0x51de + spec.vid) >>> 0);
      ops = [insertOp(offset, data)];
    } else {
      const data = Buffer.alloc(spec.len);
      Buffer.from(`LABARC-INST ${spec.tag} `, 'ascii').copy(data, 0);
      fillRandom(data.subarray(32), (0x51de + spec.vid) >>> 0);
      ops = [replaceOp(offset, Math.min(spec.len, 512), data)];
    }
    const built = buildDelta(spec.vid, spec.parent, ops, parentOracle);
    chunks.push(...built.chunks);
    oracle.set(spec.vid, built.restored);
    compressedDeltaBytes += built.compressedBytes;
    expectations.push({
      versionId: spec.vid, parentId: spec.parent, recordType: RECORD_TYPE_DELTA, status: 'readable',
      restoredSize: built.header.restoredSize, contentCrc: built.contentCrc,
    });
    const deepProbe = clampProbe(ORIGINAL_BYTES + (spec.vid * 17 % 150) * MIB + 1234, 32768, built.restored.size, `side-deep-v${spec.vid}`);
    const list = standardProbes(built.restored.size, focusProbe(ops[0], built.restored.size, `side-site-v${spec.vid}`));
    if (deepProbe) list.push(deepProbe);
    probes.set(spec.vid, list);
  }

  return {
    archiveId, label, chunks, expectations, oracle, probes,
    compressedDeltaBytes, bigVersionId: 2,
    tamper: { versionId: 5, trueSize, declaredSize, trueCrc },
    badVersionId: 5, childVersionId: 6, sideRootVersionId: 7, sideVersionIds,
  };
}

const REASON_RESTORED_SIZE_MISMATCH = 'RESTORED_SIZE_MISMATCH';

/**
 * Flip only the declared restoredSize (header offset 24) to `declaredSize`
 * and recompute the header self-CRC and the frame trailer CRC. The payload and
 * payload/content CRCs stay truthful, so the sole fault is the size declaration.
 */
function tamperRestoredSize(frame: Buffer, declaredSize: number): Buffer {
  const out = Buffer.from(frame);
  // Frame = u32 prefix | RecordHeader(56) | payload | u32 frameCrc.
  const headerAt = 4;
  const restoredSizeOff = headerAt + 24;
  const headerCrcOff = headerAt + 52;
  out.writeBigUInt64LE(BigInt(declaredSize), restoredSizeOff);
  out.writeUInt32LE(crc32(out.subarray(headerAt, headerAt + 52)) >>> 0, headerCrcOff);
  out.writeUInt32LE(crc32(out.subarray(headerAt, out.length - 4)) >>> 0, out.length - 4);
  return out;
}

export function buildAllInstrumentPlans(): {
  small: InstrumentPlan;
  big: InstrumentPlan;
  bad: InstrumentPlan;
} {
  return {
    small: buildSmallInstrumentPlan(),
    big: buildBigInstrumentPlan(),
    bad: buildOffByOnePlan(),
  };
}
