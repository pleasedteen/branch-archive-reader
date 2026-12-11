/**
 * Reference archive builders for the replay command and the CLI.
 *
 *  - buildGoodArchive(): the storage-limit profile: one 256 MiB
 *    near-incompressible FULL version plus 24 DELTA versions whose newly added
 *    plaintext is at most 64 KiB each. Parent selection is a non-linear topology
 *    (several branches descend from much earlier versions).
 *  - buildCorruptArchive(): every required corruption class plus a
 *    parent-blocked delta and good branches that survive the damage.
 *  - buildTruncatedTailArchive(): a complete good first version followed by a
 *    last record whose frame is cut mid-stream.
 *
 * Builders return wire chunks (the 256 MiB base is passed through as a single
 * chunk, never copied into one archive buffer) plus in-process expectations
 * used by the replay assertions.
 */
import { crc32 } from './crc';
import {
  CODEC_DEFLATE_RAW,
  CODEC_RAW,
  RECORD_HEADER_SIZE,
  TRAILER_SIZE,
  compressPayload,
  encodeRecordHeader,
  recordFrameChunks,
  writeArchiveHeader,
  type RecordHeaderFields,
} from './format';
import {
  SegmentedContent,
  encodeOps,
  deleteOp,
  insertOp,
  replaceOp,
  type Op,
} from './delta';

export const GOOD_FULL_BYTES = 256 * 1024 * 1024;
export const GOOD_DERIVED_COUNT = 24;
export const MAX_DELTA_NEW_BYTES = 64 * 1024;
export const STORAGE_LIMIT_BYTES = 384 * 1024 * 1024;

export type ExpectedStatus = 'readable' | 'corrupt' | 'blocked';

export interface VersionExpectation {
  versionId: number;
  parentId: number;
  recordType: number;
  status: ExpectedStatus;
  reason?: string;
  blockedByVersion?: number;
  blockedByReason?: string;
  restoredSize: number;
  contentCrc?: number;
}

export interface BuiltArchive {
  archiveId: string;
  label: string;
  chunks: Buffer[];
  expectations: VersionExpectation[];
  /** Expected restored segments for readable versions (replay-side oracle). */
  contentByVersion: Map<number, SegmentedContent>;
}

/** Deterministic xorshift32 PRNG. */
export function makeRng(seed: number): () => number {
  let x = (seed >>> 0) || 0x9e3779b9;
  return () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x;
  };
}

/** Fill a buffer with deterministic high-entropy bytes (near-incompressible). */
export function fillRandom(buf: Buffer, seed: number): void {
  const rng = makeRng(seed);
  const wordCount = Math.floor(buf.length / 4);
  if ((buf.byteOffset & 3) === 0) {
    const words = new Uint32Array(buf.buffer, buf.byteOffset, wordCount);
    for (let i = 0; i < wordCount; i += 1) words[i] = rng();
  } else {
    // Misaligned view (e.g. a subarray of a pooled buffer): use writeUInt32LE.
    for (let i = 0; i < wordCount; i += 1) buf.writeUInt32LE(rng(), i * 4);
  }
  for (let i = wordCount * 4; i < buf.length; i += 1) buf[i] = rng() & 0xff;
}

export function randomBuffer(length: number, seed: number): Buffer {
  const buf = Buffer.alloc(length);
  fillRandom(buf, seed);
  return buf;
}

function forkSegments(parent: SegmentedContent): SegmentedContent {
  const child = new SegmentedContent();
  child.segments = parent.segments.slice();
  child.size = parent.size;
  return child;
}

/** Public alias used by the re-upload replay to branch from verified content. */
export function cloneSegments(parent: SegmentedContent): SegmentedContent {
  return forkSegments(parent);
}

interface RawRecord {
  header: RecordHeaderFields;
  payload: Buffer;
}

/** Build standard frame chunks for a record and flatten them. */
function standardRecordChunks(rec: RawRecord): Buffer[] {
  const parts = recordFrameChunks(rec.header, rec.payload);
  return [parts.prefix, parts.header, parts.payload, parts.trailer];
}

function deltaPayload(ops: Op[]): { payload: Buffer; opsBytes: Buffer } {
  const opsBytes = encodeOps(ops);
  return { opsBytes, payload: compressPayload(opsBytes, CODEC_DEFLATE_RAW, 6) };
}

/**
 * Non-linear parent topology for the 24 derived versions (ids 2..25).
 * Every parent id is strictly earlier.
 */
export function goodParentFor(versionId: number): number {
  switch (versionId) {
    case 12: return 3;
    case 18: return 1;
    case 19: return 7;
    case 23: return 12;
    case 24: return 2;
    case 25: return 22;
    default: return versionId - 1; // ids 2..11, 13..17, 20..22
  }
}

export function buildGoodArchive(archiveId = 'replay-good'): BuiltArchive {
  const label = 'labarc replay: 256MiB near-incompressible full + 24 derived';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000000000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();
  const rand = makeRng(0x51a7c0de);

  // ---- v1: 256 MiB near-incompressible FULL, stored uncompressed ----
  const base = Buffer.alloc(GOOD_FULL_BYTES);
  fillRandom(base, 0x9e3779b9);
  const rootContent = SegmentedContent.fromBuffer(base);
  contentByVersion.set(1, rootContent);
  const baseCrc = crc32(base) >>> 0;
  const v1Header: RecordHeaderFields = {
    recordType: 1,
    versionId: 1,
    parentId: 0,
    restoredSize: base.length,
    codec: CODEC_RAW,
    payloadLength: base.length,
    payloadCrc32: baseCrc,
    contentCrc32: baseCrc,
  };
  chunks.push(...standardRecordChunks({ header: v1Header, payload: base }));
  expectations.push({
    versionId: 1, parentId: 0, recordType: 1, status: 'readable',
    restoredSize: base.length, contentCrc: baseCrc,
  });

  // ---- v2..v25: one small op each (insert/delete/replace cycle) ----
  for (let vid = 2; vid <= 1 + GOOD_DERIVED_COUNT; vid += 1) {
    const parentId = goodParentFor(vid);
    const parentContent = contentByVersion.get(parentId)!;
    const parentSize = parentContent.size;
    const cycle = (vid - 2) % 3; // 0 insert, 1 delete, 2 replace
    const tag = Buffer.from(`LABARC-GOOD v${vid} op${cycle} `, 'ascii');

    let ops: Op[];
    let restored: SegmentedContent;
    if (cycle === 0) {
      // INSERT: 1 KiB .. 64 KiB of new plaintext.
      const dataLen = Math.min(MAX_DELTA_NEW_BYTES, 1024 + Math.floor(rand() % (MAX_DELTA_NEW_BYTES - 1024)));
      const data = Buffer.alloc(dataLen);
      tag.copy(data, 0);
      fillRandom(data.subarray(tag.length), (0x1000 + vid) >>> 0);
      const offset = Math.floor(rand() % parentSize);
      ops = [insertOp(offset, data)];
      restored = forkSegments(parentContent).applyOps(ops);
    } else if (cycle === 1) {
      // DELETE: up to 8 KiB.
      const len = 1 + Math.floor(rand() % 8192);
      const offset = Math.floor(rand() % (parentSize - len));
      ops = [deleteOp(offset, len)];
      restored = forkSegments(parentContent).applyOps(ops);
    } else {
      // REPLACE: remove <= 4 KiB, add 1 KiB .. 64 KiB new bytes.
      const oldLen = 1 + Math.floor(rand() % 4096);
      const newLen = Math.min(MAX_DELTA_NEW_BYTES, 1024 + Math.floor(rand() % (MAX_DELTA_NEW_BYTES - 1024)));
      const data = Buffer.alloc(newLen);
      tag.copy(data, 0);
      fillRandom(data.subarray(tag.length), (0x2000 + vid) >>> 0);
      const offset = Math.floor(rand() % (parentSize - oldLen));
      ops = [replaceOp(offset, oldLen, data)];
      restored = forkSegments(parentContent).applyOps(ops);
    }

    const { payload } = deltaPayload(ops);
    const contentCrc = restored.crc32() >>> 0;
    contentByVersion.set(vid, restored);
    const header: RecordHeaderFields = {
      recordType: 2,
      versionId: vid,
      parentId,
      restoredSize: restored.size,
      codec: CODEC_DEFLATE_RAW,
      payloadLength: payload.length,
      payloadCrc32: crc32(payload) >>> 0,
      contentCrc32: contentCrc,
    };
    chunks.push(...standardRecordChunks({ header, payload }));
    expectations.push({
      versionId: vid, parentId, recordType: 2, status: 'readable',
      restoredSize: restored.size, contentCrc,
    });
  }

  return { archiveId, label, chunks, expectations, contentByVersion };
}

export function buildCorruptArchive(archiveId = 'replay-corrupt'): BuiltArchive {
  const label = 'labarc replay: corruption isolation matrix';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000001000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();

  // ---- v1: good 8 MiB DEFLATE FULL (ancestor A) ----
  const c1 = randomBuffer(8 * 1024 * 1024, 11);
  const p1 = compressPayload(c1, CODEC_DEFLATE_RAW, 1);
  const c1Crc = crc32(c1) >>> 0;
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: c1.length,
    codec: CODEC_DEFLATE_RAW, payloadLength: p1.length, payloadCrc32: crc32(p1) >>> 0, contentCrc32: c1Crc,
  };
  chunks.push(...standardRecordChunks({ header: h1, payload: p1 }));
  contentByVersion.set(1, SegmentedContent.fromBuffer(c1));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: c1.length, contentCrc: c1Crc });

  // ---- v2: good delta parent 1 (ancestor B) ----
  const d2Data = Buffer.from('LABARC-CORRUPT v2 good branch marker '.repeat(64), 'ascii').subarray(0, 2048);
  const ops2 = [insertOp(512, d2Data)];
  const dp2 = deltaPayload(ops2);
  const seg2 = forkSegments(contentByVersion.get(1)!).applyOps(ops2);
  contentByVersion.set(2, seg2);
  const h2: RecordHeaderFields = {
    recordType: 2, versionId: 2, parentId: 1, restoredSize: seg2.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp2.payload.length, payloadCrc32: crc32(dp2.payload) >>> 0,
    contentCrc32: seg2.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h2, payload: dp2.payload }));
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg2.size, contentCrc: h2.contentCrc32 });

  // ---- v3: FULL whose DEFLATE payload is truncated (outer frame complete) ----
  const c3 = randomBuffer(2 * 1024 * 1024, 23);
  const goodP3 = compressPayload(c3, CODEC_DEFLATE_RAW, 6);
  const truncatedP3 = goodP3.subarray(0, goodP3.length - 64);
  const h3: RecordHeaderFields = {
    recordType: 1, versionId: 3, parentId: 0, restoredSize: c3.length,
    codec: CODEC_DEFLATE_RAW, payloadLength: truncatedP3.length,
    payloadCrc32: crc32(truncatedP3) >>> 0, contentCrc32: crc32(c3) >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h3, payload: Buffer.from(truncatedP3) }));
  expectations.push({ versionId: 3, parentId: 0, recordType: 1, status: 'corrupt', reason: 'COMPRESSED_DATA_TRUNCATED', restoredSize: c3.length });

  // ---- v4: valid delta whose parent v3 is corrupt -> blocked ----
  const ops4 = [insertOp(16, Buffer.from('blocked-by-v3', 'ascii'))];
  const dp4 = deltaPayload(ops4);
  const h4: RecordHeaderFields = {
    recordType: 2, versionId: 4, parentId: 3, restoredSize: c3.length + 13,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp4.payload.length, payloadCrc32: crc32(dp4.payload) >>> 0,
    contentCrc32: 0,
  };
  chunks.push(...standardRecordChunks({ header: h4, payload: dp4.payload }));
  expectations.push({
    versionId: 4, parentId: 3, recordType: 2, status: 'blocked',
    reason: 'PARENT_UNREADABLE', blockedByVersion: 3, blockedByReason: 'COMPRESSED_DATA_TRUNCATED',
    restoredSize: h4.restoredSize,
  });

  // ---- v5: GOOD branch directly from ancestor v1, after the corruption ----
  const replace5 = Buffer.alloc(512);
  replace5.write('LABARC-CORRUPT v5 replace region ', 0, 'ascii');
  fillRandom(replace5.subarray(34), 505);
  const insert5 = Buffer.from('LABARC-CORRUPT v5 inserted tail bytes', 'ascii');
  const ops5 = [replaceOp(1000, 256, replace5), insertOp(4096, insert5)];
  const seg5 = forkSegments(contentByVersion.get(1)!).applyOps(ops5);
  contentByVersion.set(5, seg5);
  const dp5 = deltaPayload(ops5);
  const h5: RecordHeaderFields = {
    recordType: 2, versionId: 5, parentId: 1, restoredSize: seg5.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp5.payload.length, payloadCrc32: crc32(dp5.payload) >>> 0,
    contentCrc32: seg5.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h5, payload: dp5.payload }));
  expectations.push({ versionId: 5, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg5.size, contentCrc: h5.contentCrc32 });

  // ---- v6: complete frame but trailing checksum zeroed ----
  const c6 = randomBuffer(1024 * 1024, 31);
  const p6 = compressPayload(c6, CODEC_DEFLATE_RAW, 1);
  const h6: RecordHeaderFields = {
    recordType: 1, versionId: 6, parentId: 0, restoredSize: c6.length,
    codec: CODEC_DEFLATE_RAW, payloadLength: p6.length, payloadCrc32: crc32(p6) >>> 0, contentCrc32: crc32(c6) >>> 0,
  };
  const parts6 = recordFrameChunks(h6, p6);
  chunks.push(parts6.prefix, parts6.header, parts6.payload, Buffer.alloc(4)); // bad trailer
  expectations.push({ versionId: 6, parentId: 0, recordType: 1, status: 'corrupt', reason: 'TRAILER_CRC_MISMATCH', restoredSize: c6.length });

  // ---- v7: trailing checksum entirely omitted (frame shorter than header claims) ----
  const c7 = randomBuffer(256 * 1024, 37);
  const h7: RecordHeaderFields = {
    recordType: 1, versionId: 7, parentId: 0, restoredSize: c7.length,
    codec: CODEC_RAW, payloadLength: c7.length, payloadCrc32: crc32(c7) >>> 0, contentCrc32: crc32(c7) >>> 0,
  };
  const header7 = encodeRecordHeader(h7);
  const prefix7 = Buffer.alloc(4);
  prefix7.writeUInt32LE(RECORD_HEADER_SIZE + c7.length, 0); // no +4 trailer
  chunks.push(prefix7, header7, c7);
  expectations.push({ versionId: 7, parentId: 0, recordType: 1, status: 'corrupt', reason: 'MISSING_TRAILER_CHECKSUM', restoredSize: c7.length });

  // ---- v8: valid compressed data but declared restored size wrong ----
  const c8 = randomBuffer(1024 * 1024, 41);
  const p8 = compressPayload(c8, CODEC_DEFLATE_RAW, 1);
  const h8: RecordHeaderFields = {
    recordType: 1, versionId: 8, parentId: 0, restoredSize: c8.length + 1000,
    codec: CODEC_DEFLATE_RAW, payloadLength: p8.length, payloadCrc32: crc32(p8) >>> 0, contentCrc32: crc32(c8) >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h8, payload: p8 }));
  expectations.push({ versionId: 8, parentId: 0, recordType: 1, status: 'corrupt', reason: 'RESTORED_SIZE_MISMATCH', restoredSize: h8.restoredSize });

  // ---- v9: good delta descending from the good branch v5 ----
  const ops9 = [insertOp(0, Buffer.from('LABARC-CORRUPT v9 head insertion!!', 'ascii'))];
  const seg9 = forkSegments(contentByVersion.get(5)!).applyOps(ops9);
  contentByVersion.set(9, seg9);
  const dp9 = deltaPayload(ops9);
  const h9: RecordHeaderFields = {
    recordType: 2, versionId: 9, parentId: 5, restoredSize: seg9.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp9.payload.length, payloadCrc32: crc32(dp9.payload) >>> 0,
    contentCrc32: seg9.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h9, payload: dp9.payload }));
  expectations.push({ versionId: 9, parentId: 5, recordType: 2, status: 'readable', restoredSize: seg9.size, contentCrc: h9.contentCrc32 });

  // ---- v10: payload byte flipped after its CRC was declared ----
  const c10 = randomBuffer(512 * 1024, 53);
  const p10 = Buffer.from(c10); // RAW
  p10[1000] ^= 0xff;
  const h10: RecordHeaderFields = {
    recordType: 1, versionId: 10, parentId: 0, restoredSize: c10.length,
    codec: CODEC_RAW, payloadLength: p10.length, payloadCrc32: crc32(c10) >>> 0, contentCrc32: crc32(c10) >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h10, payload: p10 }));
  expectations.push({ versionId: 10, parentId: 0, recordType: 1, status: 'corrupt', reason: 'PAYLOAD_CRC_MISMATCH', restoredSize: c10.length });

  // ---- v11: another good branch from v9 after all the damage ----
  const ops11 = [deleteOp(2000, 128)];
  const seg11 = forkSegments(contentByVersion.get(9)!).applyOps(ops11);
  contentByVersion.set(11, seg11);
  const dp11 = deltaPayload(ops11);
  const h11: RecordHeaderFields = {
    recordType: 2, versionId: 11, parentId: 9, restoredSize: seg11.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp11.payload.length, payloadCrc32: crc32(dp11.payload) >>> 0,
    contentCrc32: seg11.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h11, payload: dp11.payload }));
  expectations.push({ versionId: 11, parentId: 9, recordType: 2, status: 'readable', restoredSize: seg11.size, contentCrc: h11.contentCrc32 });

  return { archiveId, label, chunks, expectations, contentByVersion };
}

export interface TruncatedTailArchive extends BuiltArchive {
  goodVersionId: number;
  partialVersionId: number;
}

/** Tiny valid two-version archive used by the upload-pause concurrency test. */
export function buildPauseArchive(archiveId = 'replay-pause'): BuiltArchive {
  const label = 'labarc replay: pause while streaming';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000003000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();

  const c1 = randomBuffer(64 * 1024, 88);
  const c1Crc = crc32(c1) >>> 0;
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: c1.length,
    codec: CODEC_RAW, payloadLength: c1.length, payloadCrc32: c1Crc, contentCrc32: c1Crc,
  };
  chunks.push(...standardRecordChunks({ header: h1, payload: c1 }));
  contentByVersion.set(1, SegmentedContent.fromBuffer(c1));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: c1.length, contentCrc: c1Crc });

  const ops2 = [insertOp(1234, Buffer.from('PAUSE-RESUME-DELTA-MARKER', 'ascii'))];
  const seg2 = forkSegments(contentByVersion.get(1)!).applyOps(ops2);
  contentByVersion.set(2, seg2);
  const dp2 = deltaPayload(ops2);
  const h2: RecordHeaderFields = {
    recordType: 2, versionId: 2, parentId: 1, restoredSize: seg2.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp2.payload.length, payloadCrc32: crc32(dp2.payload) >>> 0,
    contentCrc32: seg2.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h2, payload: dp2.payload }));
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg2.size, contentCrc: h2.contentCrc32 });

  return { archiveId, label, chunks, expectations, contentByVersion };
}

/** Complete v1 plus a v2 frame whose body is cut after the header + 128 bytes. */
export function buildTruncatedTailArchive(archiveId = 'replay-trunc'): TruncatedTailArchive {
  const label = 'labarc replay: disconnect mid last record';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000002000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();

  const c1 = randomBuffer(256 * 1024, 7);
  const c1Crc = crc32(c1) >>> 0;
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: c1.length,
    codec: CODEC_RAW, payloadLength: c1.length, payloadCrc32: c1Crc, contentCrc32: c1Crc,
  };
  chunks.push(...standardRecordChunks({ header: h1, payload: c1 }));
  contentByVersion.set(1, SegmentedContent.fromBuffer(c1));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: c1.length, contentCrc: c1Crc });

  // Partial v2: valid header announcing 4096 payload bytes + trailer, but the
  // byte stream ends after 128 payload bytes.
  const h2: RecordHeaderFields = {
    recordType: 2, versionId: 2, parentId: 1, restoredSize: c1.length + 512,
    codec: CODEC_RAW, payloadLength: 4096, payloadCrc32: 0, contentCrc32: 0,
  };
  const header2 = encodeRecordHeader(h2);
  const frameLength = RECORD_HEADER_SIZE + 4096 + TRAILER_SIZE;
  const prefix2 = Buffer.alloc(4);
  prefix2.writeUInt32LE(frameLength, 0);
  const partialPayload = randomBuffer(128, 99);
  chunks.push(prefix2, header2, partialPayload);
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'corrupt', reason: 'RECORD_TRUNCATED', restoredSize: h2.restoredSize });

  return { archiveId, label, chunks, expectations, contentByVersion, goodVersionId: 1, partialVersionId: 2 };
}

// ---------------------------------------------------------------------------
// Re-upload scenario: one 64 MiB near-incompressible FULL root plus 12 derived
// versions, each an equal-length (<= 4 KiB) replacement of a span in its
// parent. A single derived id (RE_UPLOAD_ID) is then re-uploaded twice:
//
//   pass A   the archive as built (all 13 versions readable, the oracle)
//   pass B   same ids; RE_UPLOAD_ID carries fresh replacement bytes
//   pass C   same ids; RE_UPLOAD_ID's frame has a corrupted trailing checksum
//
// Pass A's RE_UPLOAD_ID instance and every branch that descended from it must
// keep serving exactly the bytes and ETag they were verified under, no matter
// how the id is re-uploaded later. Pass C's failed frame must be reported as
// the reason of *that* upload (TRAILER_CRC_MISMATCH) while leaving pass A/B
// readable bytes untouched. Storage must stay bounded across all uploads.
// ---------------------------------------------------------------------------

export const RE_UPLOAD_FULL_BYTES = 64 * 1024 * 1024;
export const RE_UPLOAD_DERIVED_COUNT = 12;
/** Primary derived version id that is re-uploaded (parent of the branch). */
export const RE_UPLOAD_PRIMARY_ID = 13;
/** Grandchild of the primary derived version, descended from pass A. */
export const RE_UPLOAD_DESCENDANT_ID = 14;

/** Parent of a derived version id; always strictly earlier in the archive. */
export function reUploadParentFor(versionId: number): number {
  if (versionId === 7) return 3; // one non-linear branch
  return versionId - 1;
}

interface ReuploadBase {
  base: Buffer;
  rootContent: SegmentedContent;
  archiveHeader: Buffer;
  fullHeader: RecordHeaderFields;
  /** Replacement coordinate + original bytes for each derived version. */
  spans: Map<number, { offset: number; oldLen: number; oldData: Buffer }>;
}

function buildReuploadBase(): ReuploadBase {
  const base = Buffer.alloc(RE_UPLOAD_FULL_BYTES);
  fillRandom(base, 0x6c9e21b7);
  const baseCrc = crc32(base) >>> 0;
  const rootContent = SegmentedContent.fromBuffer(base);
  const archiveHeader = writeArchiveHeader('labarc replay: re-upload instance pinning', 1700000004000);
  const fullHeader: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: base.length,
    codec: CODEC_RAW, payloadLength: base.length, payloadCrc32: baseCrc, contentCrc32: baseCrc,
  };
  const spans = new Map<number, { offset: number; oldLen: number; oldData: Buffer }>();
  const rand = makeRng(0x0ddba11);
  let cursor = rootContent;
  for (let vid = 2; vid <= 1 + RE_UPLOAD_DERIVED_COUNT; vid += 1) {
    const oldLen = 1 + Math.floor(rand() % 4096); // 1..4096 bytes, equal length
    const offset = Math.floor(rand() % (cursor.size - oldLen));
    const oldData = cursor.slice(offset, offset + oldLen);
    spans.set(vid, { offset, oldLen, oldData });
    // Replace the span with equal-length fresh bytes, so each of the 12 derived
    // versions is a genuine equal-length replacement of its parent.
    const newData = Buffer.alloc(oldLen);
    fillRandom(newData, (0x5000 + vid) >>> 0);
    const ops = [replaceOp(offset, oldLen, newData)];
    cursor = forkSegments(cursor).applyOps(ops);
  }
  return { base, rootContent, archiveHeader, fullHeader, spans };
}

/**
 * Build one pass over v1..v13. `replacementFor(vid)` supplies the replacement
 * bytes for that version's span; `corruptTrailerFor` lists version ids whose
 * frame trailer should be zeroed (still self-consistent elsewhere). Returns
 * the wire chunks and appends readable expectations for the versions that
 * verify in this pass.
 */
function reuploadChunks(
  b: ReuploadBase,
  opts: {
    replacementFor: (vid: number) => Buffer;
    corruptTrailerFor?: Set<number>;
    blockedParentFor?: number;
    appendDescendants?: number;
  },
  contentByVersion: Map<number, SegmentedContent>,
  expectations: VersionExpectation[],
): Buffer[] {
  const chunks: Buffer[] = [b.archiveHeader];
  chunks.push(...standardRecordChunks({ header: b.fullHeader, payload: b.base }));
  contentByVersion.set(1, b.rootContent);
  expectations.push({
    versionId: 1, parentId: 0, recordType: 1, status: 'readable',
    restoredSize: b.base.length, contentCrc: b.fullHeader.contentCrc32,
  });
  for (let vid = 2; vid <= 1 + RE_UPLOAD_DERIVED_COUNT; vid += 1) {
    const parentId = reUploadParentFor(vid);
    const parentContent = contentByVersion.get(parentId)!;
    const span = b.spans.get(vid)!;
    const ops = [replaceOp(span.offset, span.oldLen, opts.replacementFor(vid))];
    const dp = deltaPayload(ops);
    const restored = forkSegments(parentContent).applyOps(ops);
    const header: RecordHeaderFields = {
      recordType: 2, versionId: vid, parentId, restoredSize: restored.size,
      codec: CODEC_DEFLATE_RAW, payloadLength: dp.payload.length,
      payloadCrc32: crc32(dp.payload) >>> 0, contentCrc32: restored.crc32() >>> 0,
    };
    const parts = recordFrameChunks(header, dp.payload);
    if (opts.blockedParentFor === vid) {
      // Structurally valid delta whose parent instance is unreadable: the
      // service records this branch as blocked (never readable) and pins the
      // parent's damaged instance.
      chunks.push(parts.prefix, parts.header, parts.payload, parts.trailer);
      expectations.push({
        versionId: vid, parentId, recordType: 2, status: 'blocked',
        reason: 'PARENT_UNREADABLE', restoredSize: restored.size,
      });
      continue;
    }
    if (opts.corruptTrailerFor?.has(vid)) {
      chunks.push(parts.prefix, parts.header, parts.payload, Buffer.alloc(4));
      expectations.push({
        versionId: vid, parentId, recordType: 2, status: 'corrupt',
        reason: 'TRAILER_CRC_MISMATCH', restoredSize: restored.size,
      });
      continue; // a corrupt parent cannot seed readable descendants
    }
    chunks.push(parts.prefix, parts.header, parts.payload, parts.trailer);
    contentByVersion.set(vid, restored);
    expectations.push({
      versionId: vid, parentId, recordType: 2, status: 'readable',
      restoredSize: restored.size, contentCrc: header.contentCrc32,
    });
  }
  return chunks;
}

/** Append `count` fresh readable descendants starting at `startId`. */
function appendReuploadDescendants(
  contentByVersion: Map<number, SegmentedContent>,
  expectations: VersionExpectation[],
  startId: number,
  count: number,
): Buffer[] {
  const chunks: Buffer[] = [];
  const rand = makeRng(0xabcdef01 + startId);
  for (let i = 0; i < count; i += 1) {
    const vid = startId + i;
    const parentId = vid - 1;
    // The parent may be unreadable (e.g. a pass whose v13 frame was damaged).
    // A structurally valid delta against an unreadable parent is still
    // buildable: the service classifies it as blocked, so pick an arbitrary
    // valid span over the known root size.
    const parentContent = contentByVersion.get(parentId);
    const parentSize = parentContent?.size ?? 0;
    const oldLen = 1 + Math.floor(rand() % 4096);
    const offset = parentSize > oldLen ? Math.floor(rand() % (parentSize - oldLen)) : 0;
    const data = Buffer.alloc(oldLen);
    fillRandom(data, (0x9000 + vid) >>> 0);
    const ops = [replaceOp(offset, oldLen, data)];
    const dp = deltaPayload(ops);
    const header: RecordHeaderFields = {
      recordType: 2, versionId: vid, parentId, restoredSize: parentSize,
      codec: CODEC_DEFLATE_RAW, payloadLength: dp.payload.length,
      payloadCrc32: crc32(dp.payload) >>> 0, contentCrc32: 0,
    };
    if (!parentContent) {
      // Parent is unreadable in this pass: emit no content CRC oracle and let
      // the service mark this record blocked.
      chunks.push(...standardRecordChunks({ header, payload: dp.payload }));
      expectations.push({
        versionId: vid, parentId, recordType: 2, status: 'blocked',
        reason: 'PARENT_UNREADABLE', restoredSize: parentSize,
      });
      continue;
    }
    const restored = forkSegments(parentContent).applyOps(ops);
    contentByVersion.set(vid, restored);
    header.restoredSize = restored.size;
    header.contentCrc32 = restored.crc32() >>> 0;
    const parts = recordFrameChunks(header, dp.payload);
    chunks.push(parts.prefix, parts.header, parts.payload, parts.trailer);
    expectations.push({
      versionId: vid, parentId, recordType: 2, status: 'readable',
      restoredSize: restored.size, contentCrc: header.contentCrc32,
    });
  }
  return chunks;
}

export interface ReuploadScenario {
  archiveId: string;
  /** Pass A (initial): v1..v15 (v13 primary + v14/v15 descendants), readable. */
  base: BuiltArchive;
  /** Re-upload 1: same ids, v13 rewritten with fresh same-length bytes. */
  rewritten: BuiltArchive;
  /** Re-upload 2: v13 trailer zeroed; v14 re-sent as a valid child -> blocked. */
  corruptTrailer: BuiltArchive;
  /** Fresh replacement bytes used for v13 by re-upload 1. */
  rewrittenV13: { offset: number; oldLen: number; data: Buffer };
}

export function buildReuploadScenario(archiveId = 'replay-reupload'): ReuploadScenario {
  const b = buildReuploadBase();
  const unchanged = (vid: number): Buffer => b.spans.get(vid)!.oldData;

  // Pass A: byte-identical replacements -> every version readable, plus two
  // appended descendants so a whole branch exists under the v13 instance.
  const baseContent = new Map<number, SegmentedContent>();
  const baseExpect: VersionExpectation[] = [];
  const baseChunks = reuploadChunks(b, { replacementFor: unchanged }, baseContent, baseExpect);
  baseChunks.push(...appendReuploadDescendants(baseContent, baseExpect, RE_UPLOAD_DESCENDANT_ID, 2));

  // Re-upload 1: v13 gets brand-new equal-length bytes; descendants are NOT
  // re-sent, so they must remain pinned to pass A's v13 instance.
  const span13 = b.spans.get(RE_UPLOAD_PRIMARY_ID)!;
  const newV13 = Buffer.alloc(span13.oldLen);
  fillRandom(newV13, 0xfeedface);
  const rewrite = (vid: number): Buffer => (vid === RE_UPLOAD_PRIMARY_ID ? newV13 : unchanged(vid));
  const rewrittenContent = new Map<number, SegmentedContent>();
  const rewrittenExpect: VersionExpectation[] = [];
  const rewrittenChunks = reuploadChunks(b, { replacementFor: rewrite }, rewrittenContent, rewrittenExpect);

  // Re-upload 2: v13's frame trailer is zeroed (the upload reports those key
  // results); v14 is re-sent as a structurally valid child, so it becomes
  // blocked and pins the *corrupt* v13 instance and reason for good.
  const corruptContent = new Map<number, SegmentedContent>();
  const corruptExpect: VersionExpectation[] = [];
  const corruptChunks = reuploadChunks(
    b,
    { replacementFor: rewrite, corruptTrailerFor: new Set([RE_UPLOAD_PRIMARY_ID]) },
    corruptContent,
    corruptExpect,
  );
  corruptChunks.push(...appendReuploadDescendants(corruptContent, corruptExpect, RE_UPLOAD_DESCENDANT_ID, 1));

  return {
    archiveId,
    base: { archiveId, label: 'reupload base', chunks: baseChunks, expectations: baseExpect, contentByVersion: baseContent },
    rewritten: { archiveId, label: 'reupload rewritten', chunks: rewrittenChunks, expectations: rewrittenExpect, contentByVersion: rewrittenContent },
    corruptTrailer: { archiveId, label: 'reupload corrupt-trailer', chunks: corruptChunks, expectations: corruptExpect, contentByVersion: corruptContent },
    rewrittenV13: { offset: span13.offset, oldLen: span13.oldLen, data: newV13 },
  };
}
