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
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { crc32, Crc32Hasher } from './crc';
import {
  CODEC_DEFLATE_RAW,
  CODEC_RAW,
  FRAME_PREFIX_SIZE,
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
  return parent.fork();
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
// 192 MiB replacement-delta streaming profile
//
// The heavy profile is generated from an *offset-addressable* byte function:
// the word at absolute position (4 * i) is a pure function of (domain, i). Any
// span — v1's prefix/suffix, v2's replacement middle, a sibling with a deleted
// range — can therefore be regenerated exactly and CRC'd without ever
// materialising 256 MiB. This is what lets the replay validate ranges and full
// restores of a 256 MiB root + 192 MiB delta while both processes stay under
// the 192 MiB peak-RSS ceiling.
// ---------------------------------------------------------------------------

export const HEAVY_FULL_BYTES = 256 * 1024 * 1024;
export const HEAVY_REPLACE_BYTES = 192 * 1024 * 1024;
/**
 * Retained-logical-byte budget for the FULL + 192 MiB compressed-delta archive:
 * the root (256 MiB) + the compressed, near-incompressible replacement
 * (~192 MiB) + metadata. Kept under 512 MiB.
 */
export const HEAVY_ARCHIVE_BUDGET_BYTES = 512 * 1024 * 1024;

export const HEAVY_REPLACE_START = (HEAVY_FULL_BYTES - HEAVY_REPLACE_BYTES) / 2;
export const HEAVY_SUFFIX_LEN = HEAVY_FULL_BYTES - HEAVY_REPLACE_START - HEAVY_REPLACE_BYTES;

export const DOMAIN_V1 = 0x1001;
export const DOMAIN_V2_NEW = 0x2002;
/** Deleted range used by the sibling branch. */
export const HEAVY_SIBLING_DELETE_START = 3000;
export const HEAVY_SIBLING_DELETE_LEN = 256;

/** 32-bit word at word-index `i` for `domain` (a strong integer mix). */
function heavyWord(domain: number, i: number): number {
  let x = (Math.imul(i >>> 0, 0x9e3779b1) ^ Math.imul(domain, 0x85ebca6b)) >>> 0;
  x ^= x >>> 16;
  x = Math.imul(x, 0x7feb352d) >>> 0;
  x ^= x >>> 15;
  x = Math.imul(x, 0x846ca68b) >>> 0;
  x ^= x >>> 16;
  return x >>> 0;
}

/**
 * Emit bytes [start, start+length) of `domain`'s byte stream in bounded
 * chunks. Byte at absolute offset `o` is byte `o & 3` of heavyWord(domain,
 * o >> 2), so it is fully position-addressable.
 */
export function heavySpan(
  domain: number,
  start: number,
  length: number,
  chunkBytes: number,
  onChunk: (c: Buffer) => void,
): void {
  let produced = 0;
  while (produced < length) {
    const take = Math.min(chunkBytes, length - produced);
    const chunk = Buffer.allocUnsafe(take);
    let i = 0;
    while (i < take) {
      const abs = start + produced + i;
      const w = heavyWord(domain, Math.floor(abs / 4));
      const lane = abs & 3;
      const avail = Math.min(4 - lane, take - i);
      for (let k = 0; k < avail; k += 1) chunk[i + k] = (w >>> (8 * (lane + k))) & 0xff;
      i += avail;
    }
    onChunk(chunk);
    produced += take;
  }
}

/** CRC-32 over [start, start+length) of a domain's byte stream. */
function heavySpanCrc(domain: number, start: number, length: number, chunkBytes = 8 * 1024 * 1024): number {
  let crc = 0;
  heavySpan(domain, start, length, chunkBytes, (c) => { crc = crc32(c, crc); });
  return crc >>> 0;
}

/** CRC of v1's content = DOMAIN_V1 over the whole 256 MiB. */
export function heavyV1ContentCrc(): number {
  return heavySpanCrc(DOMAIN_V1, 0, HEAVY_FULL_BYTES);
}

/**
 * CRC of v2's content: unchanged v1 prefix, replacement middle (DOMAIN_V2_NEW),
 * unchanged v1 suffix.
 */
export function heavyV2ContentCrc(): number {
  let crc = heavySpanCrc(DOMAIN_V1, 0, HEAVY_REPLACE_START);
  crc = heavySpanCrcContinuation(crc, DOMAIN_V2_NEW, HEAVY_REPLACE_START, HEAVY_REPLACE_BYTES);
  return heavySpanCrcContinuation(crc, DOMAIN_V1, HEAVY_REPLACE_START + HEAVY_REPLACE_BYTES, HEAVY_SUFFIX_LEN);
}

/** CRC of the v1-derived sibling content (v1 minus [3000, 3256)). */
export function heavySiblingContentCrc(): number {
  let crc = heavySpanCrc(DOMAIN_V1, 0, HEAVY_SIBLING_DELETE_START);
  return heavySpanCrcContinuation(
    crc, DOMAIN_V1, HEAVY_SIBLING_DELETE_START + HEAVY_SIBLING_DELETE_LEN,
    HEAVY_FULL_BYTES - HEAVY_SIBLING_DELETE_START - HEAVY_SIBLING_DELETE_LEN,
  );
}

function heavySpanCrcContinuation(crc: number, domain: number, start: number, length: number, chunkBytes = 8 * 1024 * 1024): number {
  let acc = crc;
  heavySpan(domain, start, length, chunkBytes, (c) => { acc = crc32(c, acc); });
  return acc >>> 0;
}

export interface LazyArchive {
  archiveId: string;
  label: string;
  expectations: VersionExpectation[];
  /** Exact total wire length (compressed lengths are pre-computed). */
  totalBytes(): Promise<number>;
  /** Produce archive bytes sequentially; `writer` applies backpressure. */
  push(writer: (chunk: Buffer) => Promise<void> | void): Promise<void>;
}

function frameScaffold(header: RecordHeaderFields, frameCrc: number): { prefix: Buffer; header: Buffer; trailer: Buffer } {
  const headerBytes = encodeRecordHeader(header);
  const prefix = Buffer.alloc(FRAME_PREFIX_SIZE);
  prefix.writeUInt32LE(RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE, 0);
  const trailer = Buffer.alloc(TRAILER_SIZE);
  trailer.writeUInt32LE(frameCrc >>> 0, 0);
  return { prefix, header: headerBytes, trailer };
}

/** Reason code the over-declared last edit is classified with. */
export const HEAVY_OVER_DECLARED_REASON = 'DELTA_OPS_MALFORMED';

/**
 * Streaming deflate of a one-op REPLACE delta into `tmpPath`:
 *   opsVersion=1, opCount=1, REPLACE(offset, dataLength=192 MiB + bias,
 *   length=192 MiB + bias), then exactly 192 MiB of DOMAIN_V2_NEW data.
 * With bias = +1 the op claims one more data byte than it delivers. The
 * compressed payload on the wire is exactly `payloadLength` bytes, so frame
 * CRC / payload CRC / length / decompression all pass; only the ops decoder
 * sees the short data.
 */
async function compressHeavyOps(
  tmpPath: string,
  dataLengthBias: number,
): Promise<{ compressedLength: number; payloadCrc: number }> {
  const opsHeader = Buffer.alloc(8 + 21);
  opsHeader.writeUInt32LE(1, 0);
  opsHeader.writeUInt32LE(1, 4);
  const op = 8;
  opsHeader.writeUInt8(3, op);
  opsHeader.writeBigUInt64LE(BigInt(HEAVY_REPLACE_START), op + 1);
  opsHeader.writeUInt32LE(HEAVY_REPLACE_BYTES + dataLengthBias, op + 9);
  opsHeader.writeBigUInt64LE(BigInt(HEAVY_REPLACE_BYTES + dataLengthBias), op + 13);

  const zlib = require('node:zlib');
  const deflate = zlib.createDeflateRaw({ level: 1 });
  const outFd = await fs.promises.open(tmpPath, 'w');
  let compressedLength = 0;
  const payloadHasher = new Crc32Hasher();
  const writeChain: Promise<void>[] = [];
  deflate.on('data', (chunk: Buffer) => {
    const at = compressedLength;
    compressedLength += chunk.length;
    payloadHasher.update(chunk);
    writeChain.push(outFd.write(chunk, 0, chunk.length, at).then(() => undefined));
  });

  const writePaced = (chunk: Buffer): Promise<void> => new Promise((resolve, reject) => {
    const onErr = (e: Error): void => { deflate.off('drain', onDrain); reject(e); };
    const onDrain = (): void => { deflate.off('error', onErr); resolve(); };
    deflate.once('error', onErr);
    if (!deflate.write(chunk)) deflate.once('drain', onDrain);
    else { deflate.off('error', onErr); resolve(); }
  });

  try {
    await writePaced(opsHeader);
    let produced = 0;
    while (produced < HEAVY_REPLACE_BYTES) {
      const take = Math.min(8 * 1024 * 1024, HEAVY_REPLACE_BYTES - produced);
      const chunk = Buffer.allocUnsafe(take);
      heavySpan(DOMAIN_V2_NEW, HEAVY_REPLACE_START + produced, take, take, (c) => { chunk.set(c, 0); });
      await writePaced(chunk);
      produced += take;
    }
    await new Promise<void>((resolve, reject) => {
      deflate.once('end', () => resolve());
      deflate.once('error', reject);
      deflate.end();
    });
    await Promise.all(writeChain);
    // Flush any writes queued by the final 'data' events.
    await new Promise<void>((resolve) => setImmediate(resolve));
    await Promise.all(writeChain);
  } finally {
    await outFd.close();
  }
  return { compressedLength, payloadCrc: payloadHasher.digest() };
}

/** A prepared compressed delta: temp file + pre-computed CRCs/header. */
interface PreparedDelta {
  tmpPath: string;
  compressedLength: number;
  payloadCrc: number;
  header: RecordHeaderFields;
}

async function prepareHeavyDelta(
  prefix: string,
  dataLengthBias: number,
  headerFields: Omit<RecordHeaderFields, 'payloadLength' | 'payloadCrc32'>,
): Promise<PreparedDelta> {
  const tmpPath = path.join(os.tmpdir(), `labarc-${prefix}-${process.pid}-${Date.now()}.deflate`);
  const { compressedLength, payloadCrc } = await compressHeavyOps(tmpPath, dataLengthBias);
  const header: RecordHeaderFields = { ...headerFields, payloadLength: compressedLength, payloadCrc32: payloadCrc };
  const stat = await fs.promises.stat(tmpPath);
  if (stat.size !== compressedLength) throw new Error(`deflate temp size ${stat.size} != ${compressedLength}`);
  // The frame CRC (over header || payload) is computed in the single push-time
  // pass below, avoiding a redundant 192 MiB re-read here.
  return { tmpPath, compressedLength, payloadCrc, header };
}

/** Write v1 (256 MiB RAW FULL) to `writer`, CRCs pre-computed. */
async function writeV1(writer: (c: Buffer) => Promise<void> | void): Promise<void> {
  const payloadCrc = heavyV1ContentCrc();
  const h1: RecordHeaderFields = {
    recordType: 1, versionId: 1, parentId: 0, restoredSize: HEAVY_FULL_BYTES,
    codec: CODEC_RAW, payloadLength: HEAVY_FULL_BYTES, payloadCrc32: payloadCrc, contentCrc32: payloadCrc,
  };
  const headerBytes = encodeRecordHeader(h1);
  const frameHasher = new Crc32Hasher();
  frameHasher.update(headerBytes);
  heavySpan(DOMAIN_V1, 0, HEAVY_FULL_BYTES, 8 * 1024 * 1024, (c) => frameHasher.update(c));
  const scaffold = frameScaffold(h1, frameHasher.digest());
  await writer(scaffold.prefix);
  await writer(scaffold.header);
  await streamDomain(DOMAIN_V1, 0, HEAVY_FULL_BYTES, 8 * 1024 * 1024, writer);
  await writer(scaffold.trailer);
}

/** Stream a domain span to `writer`, awaiting each chunk (backpressure-safe). */
async function streamDomain(
  domain: number,
  start: number,
  length: number,
  chunkBytes: number,
  writer: (c: Buffer) => Promise<void> | void,
): Promise<void> {
  let produced = 0;
  while (produced < length) {
    const take = Math.min(chunkBytes, length - produced);
    const chunk = Buffer.allocUnsafe(take);
    heavySpan(domain, start + produced, take, take, (c) => chunk.set(c, 0));
    await writer(chunk);
    produced += take;
  }
}

/** Stream a prepared compressed delta frame from its temp file. */
async function writePreparedDelta(p: PreparedDelta, writer: (c: Buffer) => Promise<void> | void): Promise<void> {
  const headerBytes = encodeRecordHeader(p.header);
  const frameHasher = new Crc32Hasher();
  frameHasher.update(headerBytes);
  const prefix = Buffer.alloc(FRAME_PREFIX_SIZE);
  prefix.writeUInt32LE(RECORD_HEADER_SIZE + p.compressedLength + TRAILER_SIZE, 0);
  await writer(prefix);
  await writer(headerBytes);
  const fh = await fs.promises.open(p.tmpPath, 'r');
  try {
    let off = 0;
    while (off < p.compressedLength) {
      const take = Math.min(8 * 1024 * 1024, p.compressedLength - off);
      const buf = Buffer.allocUnsafe(take);
      const { bytesRead } = await fh.read(buf, 0, take, off);
      if (bytesRead !== take) throw new Error('temp deflate short read');
      frameHasher.update(buf);
      await writer(buf);
      off += take;
    }
  } finally {
    await fh.close();
  }
  const trailer = Buffer.alloc(TRAILER_SIZE);
  trailer.writeUInt32LE(frameHasher.digest() >>> 0, 0);
  await writer(trailer);
}

/** Wire bytes of a small standard record frame (header+payload+trailer). */
function smallFrame(header: RecordHeaderFields, payload: Buffer): { chunks: Buffer[]; bytes: number } {
  const chunks = standardRecordChunks({ header, payload });
  return { chunks, bytes: chunks.reduce((a, c) => a + c.length, 0) };
}

/**
 * Two-version archive: 256 MiB RAW root + 192 MiB compressed replacement
 * delta. Nothing is buffered whole in either process.
 */
export function buildHeavyDeltaArchive(archiveId = 'replay-heavy'): LazyArchive {
  const label = 'labarc replay: 256 MiB root + 192 MiB compressed replacement delta';
  const v2Crc = heavyV2ContentCrc();
  const expectations: VersionExpectation[] = [
    { versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: HEAVY_FULL_BYTES, contentCrc: heavyV1ContentCrc() },
    { versionId: 2, parentId: 1, recordType: 2, status: 'readable', restoredSize: HEAVY_FULL_BYTES, contentCrc: v2Crc },
  ];
  const headerLen = 32 + Buffer.byteLength(label);
  let prepared: PreparedDelta | null = null;
  const prepare = async (): Promise<PreparedDelta> => {
    prepared ??= await prepareHeavyDelta('heavy', 0, {
      recordType: 2, versionId: 2, parentId: 1, restoredSize: HEAVY_FULL_BYTES,
      codec: CODEC_DEFLATE_RAW, contentCrc32: v2Crc,
    });
    return prepared;
  };
  return {
    archiveId,
    label,
    expectations,
    async totalBytes() {
      const p = await prepare();
      return headerLen + (4 + 56 + HEAVY_FULL_BYTES + 4) + (4 + 56 + p.compressedLength + 4);
    },
    async push(writer) {
      const p = await prepare();
      await writer(writeArchiveHeader(label, 1700000004000));
      await writeV1(writer);
      await writePreparedDelta(p, writer);
      await fs.promises.rm(p.tmpPath, { force: true });
      prepared = null;
    },
  };
}

/**
 * Heavy archive whose LAST edit declares one byte more data than it delivers,
 * plus a blocked descendant and a readable sibling from the root:
 *   v1 FULL root (readable)
 *   v2 DELTA parent 1, REPLACE dataLength = 192 MiB + 1 but 192 MiB delivered
 *      -> own corruption (DELTA_OPS_MALFORMED), all outer checks pass
 *   v3 DELTA parent 2 (valid ops) -> blocked, rootCause = v2
 *   v4 DELTA parent 1 (valid ops) -> readable sibling
 */
export function buildHeavyOverDeclaredArchive(archiveId = 'replay-heavy-over'): LazyArchive {
  const label = 'labarc replay: 256 MiB root + over-declared 192 MiB edit';
  const v2Crc = heavyV2ContentCrc();
  const opsV3 = [insertOp(0, Buffer.from('DESCENDANT-OF-OVER-DECLARED-HEAVY', 'ascii'))];
  const dpV3 = deltaPayload(opsV3);
  const opsV4 = [deleteOp(HEAVY_SIBLING_DELETE_START, HEAVY_SIBLING_DELETE_LEN)];
  const dpV4 = deltaPayload(opsV4);
  const v4Crc = heavySiblingContentCrc();

  const expectations: VersionExpectation[] = [
    { versionId: 1, parentId: 0, recordType: 1, status: 'readable', restoredSize: HEAVY_FULL_BYTES, contentCrc: heavyV1ContentCrc() },
    { versionId: 2, parentId: 1, recordType: 2, status: 'corrupt', reason: HEAVY_OVER_DECLARED_REASON, restoredSize: HEAVY_FULL_BYTES + 1 },
    {
      versionId: 3, parentId: 2, recordType: 2, status: 'blocked', reason: 'PARENT_UNREADABLE',
      blockedByVersion: 2, blockedByReason: HEAVY_OVER_DECLARED_REASON, restoredSize: HEAVY_FULL_BYTES + 1,
    },
    { versionId: 4, parentId: 1, recordType: 2, status: 'readable', restoredSize: HEAVY_FULL_BYTES - HEAVY_SIBLING_DELETE_LEN, contentCrc: v4Crc },
  ];
  const headerLen = 32 + Buffer.byteLength(label);
  let prepared: PreparedDelta | null = null;
  let v3: ReturnType<typeof smallFrame> | null = null;
  let v4: ReturnType<typeof smallFrame> | null = null;
  const prepare = async (): Promise<PreparedDelta> => {
    if (!prepared) {
      prepared = await prepareHeavyDelta('heavy-over', 1, {
        recordType: 2, versionId: 2, parentId: 1,
        restoredSize: HEAVY_FULL_BYTES + 1, codec: CODEC_DEFLATE_RAW, contentCrc32: v2Crc,
      });
      v3 = smallFrame({
        recordType: 2, versionId: 3, parentId: 2,
        restoredSize: HEAVY_FULL_BYTES + 1 + opsV3[0].data.length,
        codec: CODEC_DEFLATE_RAW, payloadLength: dpV3.payload.length,
        payloadCrc32: crc32(dpV3.payload) >>> 0, contentCrc32: 0,
      }, dpV3.payload);
      v4 = smallFrame({
        recordType: 2, versionId: 4, parentId: 1,
        restoredSize: HEAVY_FULL_BYTES - HEAVY_SIBLING_DELETE_LEN,
        codec: CODEC_DEFLATE_RAW, payloadLength: dpV4.payload.length,
        payloadCrc32: crc32(dpV4.payload) >>> 0, contentCrc32: v4Crc,
      }, dpV4.payload);
    }
    return prepared;
  };
  return {
    archiveId,
    label,
    expectations,
    async totalBytes() {
      await prepare();
      return headerLen + (4 + 56 + HEAVY_FULL_BYTES + 4)
        + (4 + 56 + prepared!.compressedLength + 4)
        + v3!.bytes + v4!.bytes;
    },
    async push(writer) {
      const p = await prepare();
      await writer(writeArchiveHeader(label, 1700000004000));
      await writeV1(writer);
      await writePreparedDelta(p, writer);
      await fs.promises.rm(p.tmpPath, { force: true });
      prepared = null;
      for (const c of v3!.chunks) await writer(c);
      for (const c of v4!.chunks) await writer(c);
    },
  };
}
