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
import { crc32, Crc32Hasher } from './crc';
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
import { PassThrough } from 'node:stream';
import zlib from 'node:zlib';

export const GOOD_FULL_BYTES = 256 * 1024 * 1024;
export const GOOD_DERIVED_COUNT = 24;
export const MAX_DELTA_NEW_BYTES = 64 * 1024;
export const STORAGE_LIMIT_BYTES = 384 * 1024 * 1024;

// ---- Calibration profile constants ---------------------------------------
export const CALIB_ROOT_BYTES = 8 * 1024;
export const CALIB_SCAN_BYTES = 192 * 1024 * 1024;
export const CALIB_MAX_PAYLOAD_BYTES = 2 * 1024 * 1024;
export const CALIB_REVIEW_WINDOW = 8 * 1024;
export const CALIB_SCAN_LINE = 1024;
export const CALIB_SCAN_INSERT_OFFSET = 4096;

/** Deterministic scan-line pattern backing the 192 MiB calibration insert. */
export interface ScanPattern {
  /** Repeating line length. */
  lineLength: number;
  /** Byte at logical scan offset `i`. */
  byteAt(i: number): number;
}

export function makeScanPattern(lineLength = CALIB_SCAN_LINE, tag = 'LABARC-SCAN'): ScanPattern {
  const tagBytes = Buffer.from(tag, 'ascii');
  return {
    lineLength,
    byteAt(i: number): number {
      const line = Math.floor(i / lineLength);
      const col = i % lineLength;
      if (col < tagBytes.length) return tagBytes[col];
      // Deterministic, low-entropy line content: highly compressible.
      return (line * 31 + col * 7) & 0xff;
    },
  };
}

function fillScan(buf: Buffer, pattern: ScanPattern, scanOffset = 0): void {
  for (let i = 0; i < buf.length; i += 1) buf[i] = pattern.byteAt(scanOffset + i);
}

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
  /** Byte oracle for versions too large to materialize (calibration scan). */
  oracle?: ArchiveOracle;
}

/** Per-version byte oracle used when the restored content is intentionally not materialized. */
export interface VersionOracle {
  versionId: number;
  restoredSize: number;
  contentCrc: number;
  byteAt(i: number): number;
  slice(start: number, endExclusive: number): Buffer;
}

export interface ArchiveOracle {
  versions: Map<number, VersionOracle>;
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
// Calibration profile: 8 KiB root + one delta inserting 192 MiB of scan data
// whose whole compressed payload stays under 2 MiB, plus two small branches.
// Everything is built with streaming compression; the 192 MiB plaintext is
// never held in memory (the replay process must also honor the RSS cap).
// ---------------------------------------------------------------------------

/** Assemble the delta op-stream bytes for the calibration scan insert. */
function calibrationOpsBytes(insertOffset: number, scanLength: number): Buffer {
  const head = Buffer.alloc(8);
  head.writeUInt32LE(1, 0); // opsVersion
  head.writeUInt32LE(1, 4); // opCount
  const opHead = Buffer.alloc(21);
  opHead.writeUInt8(1, 0); // INSERT
  opHead.writeBigUInt64LE(BigInt(insertOffset), 1);
  opHead.writeUInt32LE(scanLength, 9);
  opHead.writeBigUInt64LE(0n, 13);
  return Buffer.concat([head, opHead]);
}

export interface CalibrationArchive extends BuiltArchive {
  scan: ScanPattern;
  insertOffset: number;
  scanLength: number;
  deltaPayloadLength: number;
}

export async function buildCalibrationArchive(archiveId = 'replay-calib'): Promise<CalibrationArchive> {
  const label = 'labarc replay: 8KiB root + 192MiB scan calibration delta + two branches';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000004000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();
  const oracleVersions = new Map<number, VersionOracle>();
  const pattern = makeScanPattern();
  const insertOffset = CALIB_SCAN_INSERT_OFFSET;
  const scanLength = CALIB_SCAN_BYTES;

  // ---- v1: 8 KiB deterministic RAW root --------------------------------
  const root = randomBuffer(CALIB_ROOT_BYTES, 0xcafe);
  const rootCrc = crc32(root) >>> 0;
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: root.length,
    codec: CODEC_RAW, payloadLength: root.length, payloadCrc32: rootCrc, contentCrc32: rootCrc,
  };
  chunks.push(...standardRecordChunks({ header: h1, payload: root }));
  contentByVersion.set(1, SegmentedContent.fromBuffer(root));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: root.length, contentCrc: rootCrc });

  // ---- v2: one INSERT of 192 MiB scan data; compressed payload < 2 MiB --
  const v2Size = root.length + scanLength;
  const opsBytes = calibrationOpsBytes(insertOffset, scanLength);
  // The service streams deflate; the builder stream-compresses the same op
  // stream plus the synthetic scan body without materializing the 192 MiB
  // plaintext.
  const calibPayload = await compressCalibrationOpsStream(opsBytes, scanLength, pattern);
  if (calibPayload.length >= CALIB_MAX_PAYLOAD_BYTES) {
    throw new Error(`calibration payload ${calibPayload.length} exceeds ${CALIB_MAX_PAYLOAD_BYTES} byte budget`);
  }
  const deltaCrc = crc32(calibPayload) >>> 0;

  // Content CRC of root with the scan inserted at insertOffset.
  const contentCrcV2 = await calibrationContentCrc(root, insertOffset, pattern, scanLength);
  const h2: RecordHeaderFields = {
    recordType: 2, versionId: 2, parentId: 1, restoredSize: v2Size,
    codec: CODEC_DEFLATE_RAW, payloadLength: calibPayload.length,
    payloadCrc32: deltaCrc, contentCrc32: contentCrcV2,
  };
  chunks.push(...standardRecordChunks({ header: h2, payload: calibPayload }));
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'readable', restoredSize: v2Size, contentCrc: contentCrcV2 });

  const v2ByteAt = (i: number): number => {
    if (i < insertOffset) return root[i];
    if (i < insertOffset + scanLength) return pattern.byteAt(i - insertOffset);
    return root[i - scanLength];
  };
  const v2Slice = (start: number, endExclusive: number): Buffer => {
    const out = Buffer.allocUnsafe(endExclusive - start);
    for (let i = start; i < endExclusive; i += 1) out[i - start] = v2ByteAt(i);
    return out;
  };
  oracleVersions.set(2, {
    versionId: 2, restoredSize: v2Size, contentCrc: contentCrcV2, byteAt: v2ByteAt, slice: v2Slice,
  });

  // ---- v3: small branch directly off the 8 KiB root ---------------------
  const branch3Data = Buffer.from('CALIB-BRANCH-A head marker 0123456789', 'ascii');
  const ops3 = [insertOp(0, branch3Data)];
  const dp3 = deltaPayload(ops3);
  const seg3 = SegmentedContent.fromBuffer(root).applyOps(ops3);
  contentByVersion.set(3, seg3);
  const h3: RecordHeaderFields = {
    recordType: 2, versionId: 3, parentId: 1, restoredSize: seg3.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp3.payload.length, payloadCrc32: crc32(dp3.payload) >>> 0,
    contentCrc32: seg3.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h3, payload: dp3.payload }));
  expectations.push({ versionId: 3, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg3.size, contentCrc: h3.contentCrc32 });

  // ---- v4: second small branch, a replace on the root -------------------
  const branch4Data = Buffer.from('CALIB-BRANCH-B replaced region!!', 'ascii');
  const ops4 = [replaceOp(2048, 32, branch4Data)];
  const dp4 = deltaPayload(ops4);
  const seg4 = SegmentedContent.fromBuffer(root).applyOps(ops4);
  contentByVersion.set(4, seg4);
  const h4: RecordHeaderFields = {
    recordType: 2, versionId: 4, parentId: 1, restoredSize: seg4.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp4.payload.length, payloadCrc32: crc32(dp4.payload) >>> 0,
    contentCrc32: seg4.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h4, payload: dp4.payload }));
  expectations.push({ versionId: 4, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg4.size, contentCrc: h4.contentCrc32 });

  return {
    archiveId, label, chunks, expectations, contentByVersion,
    oracle: { versions: oracleVersions },
    scan: pattern, insertOffset, scanLength, deltaPayloadLength: calibPayload.length,
  };
}

/**
 * Deflate the calibration op stream: the fixed 29-byte op header prefix
 * followed by the 192 MiB synthetic scan body, produced block by block so the
 * plaintext never exists as one heap allocation.
 */
async function compressCalibrationOpsStream(prefix: Buffer, scanLength: number, pattern: ScanPattern): Promise<Buffer> {
  const deflater = zlib.createDeflateRaw({ level: 6 });
  const sink = new PassThrough();
  deflater.pipe(sink);
  const compressed: Buffer[] = [];
  const done = new Promise<void>((resolve, reject) => {
    sink.on('data', (c: Buffer) => compressed.push(c));
    sink.on('error', reject);
    sink.on('end', resolve);
  });
  if (!deflater.write(prefix)) {
    await new Promise<void>((resolve) => deflater.once('drain', resolve));
  }
  const blockSize = 512 * 1024;
  let produced = 0;
  while (produced < scanLength) {
    const take = Math.min(blockSize, scanLength - produced);
    const block = Buffer.allocUnsafe(take);
    fillScan(block, pattern, produced);
    if (!deflater.write(block)) {
      await new Promise<void>((resolve) => deflater.once('drain', resolve));
    }
    produced += take;
  }
  await new Promise<void>((resolve) => deflater.end(resolve));
  await done;
  return Buffer.concat(compressed);
}

/** Streaming CRC-32 of [root prefix][scan][root suffix]. */
async function calibrationContentCrc(
  root: Buffer,
  insertOffset: number,
  pattern: ScanPattern,
  scanLength: number,
): Promise<number> {
  const hasher = new Crc32Hasher();
  hasher.update(root.subarray(0, insertOffset));
  const blockSize = 512 * 1024;
  let produced = 0;
  while (produced < scanLength) {
    const take = Math.min(blockSize, scanLength - produced);
    const block = Buffer.allocUnsafe(take);
    fillScan(block, pattern, produced);
    hasher.update(block);
    produced += take;
  }
  hasher.update(root.subarray(insertOffset));
  return hasher.digest() >>> 0;
}

/**
 * Trailing-byte corruption profile: one good 8 KiB root, one calibration-style
 * delta whose deflate stream is valid but is followed by exactly one extra
 * complete byte (all frame/payload checksums are recomputed and valid), plus a
 * blocked child and a good side branch from the same root.
 */
export async function buildTrailingByteArchive(archiveId = 'replay-trail'): Promise<BuiltArchive> {
  const label = 'labarc replay: one extra byte after the compressed stream';
  const chunks: Buffer[] = [writeArchiveHeader(label, 1700000005000)];
  const expectations: VersionExpectation[] = [];
  const contentByVersion = new Map<number, SegmentedContent>();

  // v1: 8 KiB RAW root.
  const root = randomBuffer(CALIB_ROOT_BYTES, 0xb0b0);
  const rootCrc = crc32(root) >>> 0;
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: root.length,
    codec: CODEC_RAW, payloadLength: root.length, payloadCrc32: rootCrc, contentCrc32: rootCrc,
  };
  chunks.push(...standardRecordChunks({ header: h1, payload: root }));
  contentByVersion.set(1, SegmentedContent.fromBuffer(root));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: root.length, contentCrc: rootCrc });

  // v2: a small valid deflate delta, then one extra complete byte appended to
  // the payload. Header/payload/frame CRCs are all recomputed over the actual
  // (trailing-byte-bearing) bytes, so only strict stream-end detection fails.
  const ops2 = [insertOp(128, Buffer.from('TRAILING-BYTE-CORRUPTION-MARKER', 'ascii'))];
  const goodCompressed = compressPayload(encodeOps(ops2), CODEC_DEFLATE_RAW, 6);
  const poisoned = Buffer.concat([goodCompressed, Buffer.from([0x5a])]);
  const h2: RecordHeaderFields = {
    recordType: 2, versionId: 2, parentId: 1, restoredSize: root.length + 33,
    codec: CODEC_DEFLATE_RAW, payloadLength: poisoned.length,
    payloadCrc32: crc32(poisoned) >>> 0, contentCrc32: 0,
  };
  chunks.push(...standardRecordChunks({ header: h2, payload: poisoned }));
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'corrupt', reason: 'COMPRESSED_TRAILING_BYTES', restoredSize: h2.restoredSize });

  // v3: valid delta whose parent is the corrupt v2 -> blocked.
  const ops3 = [insertOp(0, Buffer.from('child of a trailing-byte corrupt v2', 'ascii'))];
  const dp3 = deltaPayload(ops3);
  const h3: RecordHeaderFields = {
    recordType: 2, versionId: 3, parentId: 2, restoredSize: h2.restoredSize + 36,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp3.payload.length, payloadCrc32: crc32(dp3.payload) >>> 0,
    contentCrc32: 0,
  };
  chunks.push(...standardRecordChunks({ header: h3, payload: dp3.payload }));
  expectations.push({
    versionId: 3, parentId: 2, recordType: 2, status: 'blocked',
    reason: 'PARENT_UNREADABLE', blockedByVersion: 2, blockedByReason: 'COMPRESSED_TRAILING_BYTES',
    restoredSize: h3.restoredSize,
  });

  // v4: good side branch straight from the intact root — must stay readable.
  const ops4 = [replaceOp(1024, 16, Buffer.from('SIDE-BRANCH-STILL-READABLE', 'ascii'))];
  const dp4 = deltaPayload(ops4);
  const seg4 = SegmentedContent.fromBuffer(root).applyOps(ops4);
  contentByVersion.set(4, seg4);
  const h4: RecordHeaderFields = {
    recordType: 2, versionId: 4, parentId: 1, restoredSize: seg4.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp4.payload.length, payloadCrc32: crc32(dp4.payload) >>> 0,
    contentCrc32: seg4.crc32() >>> 0,
  };
  chunks.push(...standardRecordChunks({ header: h4, payload: dp4.payload }));
  expectations.push({ versionId: 4, parentId: 1, recordType: 2, status: 'readable', restoredSize: seg4.size, contentCrc: h4.contentCrc32 });

  return { archiveId, label, chunks, expectations, contentByVersion };
}
