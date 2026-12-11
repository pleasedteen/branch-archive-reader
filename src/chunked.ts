/**
 * LABARC/2 public chunked compression container ("LCK1").
 *
 * A FULL record with codec = CODEC_CHUNKED_DEFLATE (2) carries one LCK1
 * container as its record payload. The restored plaintext is split into
 * fixed-size (nominally 1 MiB) chunks; every chunk is compressed
 * independently with a raw DEFLATE stream (RFC 1951), so a truncated or
 * damaged chunk does not destroy the ability to locate every other chunk:
 * the directory at the front gives each chunk's absolute offset, lengths and
 * dual CRC-32s (compressed bytes and plaintext bytes).
 *
 * Container layout (all integers little-endian):
 *
 *   FixedHeader (24 bytes):
 *     char[4]  magic             = 'L','C','K','1' (0x4C 0x43 0x4B 0x31)
 *     u16      version           = 1
 *     u16      flags             = 0 (reserved)
 *     u32      chunkPlainSize    nominal plaintext chunk size (e.g. 1<<20)
 *     u32      chunkCount        number of directory entries / chunks
 *     u32      tableBytes        chunkCount * CHUNK_ENTRY_SIZE (32)
 *     u32      tableCrc32        CRC-32 of the directory bytes that follow
 *   ChunkEntry[chunkCount] (32 bytes each):
 *     u32      index             chunk ordinal, 0..chunkCount-1
 *     u32      plainLength       exact plaintext bytes in this chunk (<= chunkPlainSize)
 *     u32      compressedLength  bytes of the raw-deflate chunk in the data region
 *     u32      compressedCrc32   CRC-32 of the compressed chunk bytes
 *     u32      plainCrc32       CRC-32 of the inflated plaintext chunk
 *     u64      dataOffset        absolute offset of this chunk in the container
 *     u32      flags             reserved, must be 0
 *   bytes    data region        concatenated independent raw-deflate chunks
 *
 * Repair model: the maintenance side queries the diagnosis endpoint, learns
 * the first bad index and the immutable plaintext checksums, and uploads the
 * one replacement compressed chunk for that index. The service validates the
 * candidate against plainLength/plainCrc32 (and the reassembled whole-content
 * CRC declared by the record header) before atomically rewriting the
 * container; a wrong piece is rejected and the stored blob is untouched.
 */
import zlib from 'node:zlib';
import { crc32, Crc32Hasher } from './crc';
import { FormatError, REASON } from './format';

export const CHUNK_CONTAINER_MAGIC = Buffer.from([0x4c, 0x43, 0x4b, 0x31]); // "LCK1"
export const CHUNK_CONTAINER_VERSION = 1;
export const CHUNK_CONTAINER_FIXED_SIZE = 24;
export const CHUNK_ENTRY_SIZE = 32;
export const CHUNK_ENTRY_OFFSET_DATA_OFFSET = 20;
export const DEFAULT_CHUNK_PLAIN_SIZE = 1024 * 1024; // 1 MiB
/** Safety bound for the declared nominal chunk size (format field is u32). */
export const MAX_CHUNK_PLAIN_SIZE = 256 * 1024 * 1024;
export const MAX_CHUNK_COUNT = 100_000;

export type ChunkState =
  | 'ok'
  | 'truncated'
  | 'compressed-crc-mismatch'
  | 'deflate-truncated'
  | 'deflate-error'
  | 'plain-length-mismatch'
  | 'plain-crc-mismatch';

export interface ChunkEntry {
  index: number;
  plainLength: number;
  compressedLength: number;
  compressedCrc32: number;
  plainCrc32: number;
  dataOffset: number;
  flags: number;
}

export interface ChunkedContainerInfo {
  version: number;
  flags: number;
  chunkPlainSize: number;
  chunkCount: number;
  tableBytes: number;
  tableCrc32: number;
  dataStart: number;
  entries: ChunkEntry[];
}

export interface ChunkDiagnosisEntry {
  index: number;
  state: ChunkState;
  /** Machine-readable reason code from REASON. */
  reason: string;
  detail?: string;
  compressedLength: number;
  plainLength: number;
  compressedCrc32: number;
  plainCrc32: number;
  /** Bytes actually available at the declared dataOffset (bounds damage). */
  availableBytes: number;
  /** Inflated length when the deflate stream could be decoded. */
  inflatedLength?: number;
}

export interface ChunkDiagnosis {
  format: 'LABARC/2-CHUNKED';
  containerValid: boolean;
  containerError?: { code: string; message: string };
  ok: boolean;
  chunkPlainSize: number;
  chunkCount: number;
  /** Sum of declared plainLength across the directory. */
  restoredSize: number;
  /** CRC-32 accumulated over successfully inflated chunk plaintexts in order. */
  contentCrc32: number;
  chunks: ChunkDiagnosisEntry[];
  badIndexes: number[];
  firstBadIndex: number | null;
}

/** Thrown when an uploaded repair piece fails the chunk identity gates. */
export class ChunkRepairRejected extends Error {
  constructor(
    public readonly code: string,
    message: string,
    public readonly details: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = 'ChunkRepairRejected';
  }
}

function inflateRawChunk(chunk: Buffer, maxOutput: number): Buffer {
  try {
    return zlib.inflateRawSync(chunk, { maxOutputLength: maxOutput });
  } catch (err) {
    const e = err as NodeJS.ErrnoException;
    if (e.code === 'Z_BUF_ERROR' || /unexpected end of file|buffer error/i.test(e.message)) {
      throw new FormatError(REASON.CHUNK_DEFLATE_TRUNCATED, `chunk deflate stream truncated: ${e.message}`);
    }
    throw new FormatError(REASON.CHUNK_DEFLATE_FAILED, `chunk deflate decompression failed: ${e.message}`);
  }
}

/** Strictly parse the LCK1 fixed header + directory (chunk data is not read). */
export function parseChunkedContainer(buf: Buffer): ChunkedContainerInfo {
  if (buf.length < CHUNK_CONTAINER_FIXED_SIZE) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID,
      `chunked container too short: ${buf.length} < ${CHUNK_CONTAINER_FIXED_SIZE}`);
  }
  if (!buf.subarray(0, 4).equals(CHUNK_CONTAINER_MAGIC)) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, 'missing LCK1 chunk container magic');
  }
  const version = buf.readUInt16LE(4);
  if (version !== CHUNK_CONTAINER_VERSION) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `unsupported chunk container version ${version}`);
  }
  const flags = buf.readUInt16LE(6);
  if (flags !== 0) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `unsupported chunk container flags 0x${flags.toString(16)}`);
  }
  const chunkPlainSize = buf.readUInt32LE(8);
  const chunkCount = buf.readUInt32LE(12);
  const tableBytes = buf.readUInt32LE(16);
  const tableCrc32 = buf.readUInt32LE(20) >>> 0;
  if (chunkPlainSize === 0 || chunkPlainSize > MAX_CHUNK_PLAIN_SIZE) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunkPlainSize ${chunkPlainSize} out of range`);
  }
  if (chunkCount === 0 || chunkCount > MAX_CHUNK_COUNT) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunkCount ${chunkCount} out of range`);
  }
  if (tableBytes !== chunkCount * CHUNK_ENTRY_SIZE) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID,
      `tableBytes ${tableBytes} != chunkCount*${CHUNK_ENTRY_SIZE}=${chunkCount * CHUNK_ENTRY_SIZE}`);
  }
  const tableStart = CHUNK_CONTAINER_FIXED_SIZE;
  const tableEnd = tableStart + tableBytes;
  if (tableEnd > buf.length) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, 'chunk directory truncated before its end');
  }
  const actualTableCrc = crc32(buf.subarray(tableStart, tableEnd)) >>> 0;
  if (actualTableCrc !== tableCrc32) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID,
      `chunk directory CRC 0x${tableCrc32.toString(16)} != computed 0x${actualTableCrc.toString(16)}`);
  }

  const dataStart = tableEnd;
  const entries: ChunkEntry[] = [];
  for (let i = 0; i < chunkCount; i += 1) {
    const p = tableStart + i * CHUNK_ENTRY_SIZE;
    const index = buf.readUInt32LE(p + 0);
    const plainLength = buf.readUInt32LE(p + 4);
    const compressedLength = buf.readUInt32LE(p + 8);
    const compressedCrc32 = buf.readUInt32LE(p + 12) >>> 0;
    const plainCrc32 = buf.readUInt32LE(p + 16) >>> 0;
    const dataOffset = Number(buf.readBigUInt64LE(p + CHUNK_ENTRY_OFFSET_DATA_OFFSET));
    const entryFlags = buf.readUInt32LE(p + 28);
    if (index !== i) {
      throw new FormatError(REASON.CHUNK_TABLE_INVALID, `entry at slot ${i} declares index ${index}`);
    }
    if (plainLength > chunkPlainSize) {
      throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunk ${i} plainLength ${plainLength} > chunkPlainSize ${chunkPlainSize}`);
    }
    if (entryFlags !== 0) {
      throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunk ${i} flags 0x${entryFlags.toString(16)} unsupported`);
    }
    if (!Number.isSafeInteger(dataOffset) || dataOffset < dataStart) {
      throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunk ${i} dataOffset ${dataOffset} invalid`);
    }
    entries.push({
      index, plainLength, compressedLength, compressedCrc32, plainCrc32, dataOffset, flags: entryFlags,
    });
  }
  return { version, flags, chunkPlainSize, chunkCount, tableBytes, tableCrc32, dataStart, entries };
}

/**
 * Verify every chunk independently and return a full diagnosis. Chunk-level
 * failures never throw: the returned `badIndexes` tells the maintenance side
 * exactly which chunk to replace, while healthy chunks remain locatable via
 * the directory offsets.
 */
export function diagnoseChunkedContainer(buf: Buffer): ChunkDiagnosis {
  const base: ChunkDiagnosis = {
    format: 'LABARC/2-CHUNKED',
    containerValid: false,
    ok: false,
    chunkPlainSize: 0,
    chunkCount: 0,
    restoredSize: 0,
    contentCrc32: 0,
    chunks: [],
    badIndexes: [],
    firstBadIndex: null,
  };
  let info: ChunkedContainerInfo;
  try {
    info = parseChunkedContainer(buf);
  } catch (err) {
    const fe = err as FormatError;
    return {
      ...base,
      containerError: { code: fe.code || REASON.CHUNK_TABLE_INVALID, message: fe.message },
    };
  }

  const chunks: ChunkDiagnosisEntry[] = [];
  const hasher = new Crc32Hasher();
  let restoredSize = 0;
  for (const e of info.entries) {
    restoredSize += e.plainLength;
    const entry: ChunkDiagnosisEntry = {
      index: e.index,
      state: 'ok',
      reason: '',
      compressedLength: e.compressedLength,
      plainLength: e.plainLength,
      compressedCrc32: e.compressedCrc32,
      plainCrc32: e.plainCrc32,
      availableBytes: Math.max(0, buf.length - e.dataOffset),
    };
    const end = e.dataOffset + e.compressedLength;
    if (e.dataOffset > buf.length || end > buf.length) {
      entry.state = 'truncated';
      entry.reason = REASON.CHUNK_DATA_TRUNCATED;
      entry.detail = `declared range [${e.dataOffset}, ${end}) beyond container length ${buf.length}`;
      chunks.push(entry);
      continue;
    }
    const chunkBytes = buf.subarray(e.dataOffset, end);
    const compressedCrc = crc32(chunkBytes) >>> 0;
    if (compressedCrc !== e.compressedCrc32) {
      entry.state = 'compressed-crc-mismatch';
      entry.reason = REASON.CHUNK_COMPRESSED_CRC_MISMATCH;
      entry.detail = `compressed CRC 0x${e.compressedCrc32.toString(16)} != computed 0x${compressedCrc.toString(16)}`;
      chunks.push(entry);
      continue;
    }
    let plain: Buffer;
    try {
      plain = inflateRawChunk(chunkBytes, info.chunkPlainSize + 1024);
    } catch (err) {
      const fe = err as FormatError;
      entry.state = fe.code === REASON.CHUNK_DEFLATE_TRUNCATED ? 'deflate-truncated' : 'deflate-error';
      entry.reason = fe.code || REASON.CHUNK_DEFLATE_FAILED;
      entry.detail = fe.message;
      chunks.push(entry);
      continue;
    }
    entry.inflatedLength = plain.length;
    if (plain.length !== e.plainLength) {
      entry.state = 'plain-length-mismatch';
      entry.reason = REASON.CHUNK_PLAIN_LENGTH_MISMATCH;
      entry.detail = `inflated ${plain.length} bytes != directory plainLength ${e.plainLength}`;
      chunks.push(entry);
      continue;
    }
    const plainCrc = crc32(plain) >>> 0;
    if (plainCrc !== e.plainCrc32) {
      entry.state = 'plain-crc-mismatch';
      entry.reason = REASON.CHUNK_PLAIN_CRC_MISMATCH;
      entry.detail = `plain CRC 0x${e.plainCrc32.toString(16)} != computed 0x${plainCrc.toString(16)}`;
      chunks.push(entry);
      continue;
    }
    hasher.update(plain);
    chunks.push(entry);
  }

  const badIndexes = chunks.filter((c) => c.state !== 'ok').map((c) => c.index).sort((a, b) => a - b);
  return {
    ...base,
    containerValid: true,
    ok: badIndexes.length === 0,
    chunkPlainSize: info.chunkPlainSize,
    chunkCount: info.chunkCount,
    restoredSize,
    contentCrc32: hasher.digest() >>> 0,
    chunks,
    badIndexes,
    firstBadIndex: badIndexes.length > 0 ? badIndexes[0] : null,
  };
}

export interface AssembleContainerInput {
  chunkPlainSize: number;
  plainLengths: number[];
  plainCrc32s: number[];
  /** One raw-deflate byte string per chunk, in index order. */
  compressedChunks: Buffer[];
}

/**
 * Assemble a canonical LCK1 container from chunk byte strings and the
 * plaintext directory anchors. Offsets, compressed CRCs and the table CRC are
 * all recomputed deterministically.
 */
export function assembleChunkedContainer(input: AssembleContainerInput): Buffer {
  const count = input.compressedChunks.length;
  if (count === 0 || count > MAX_CHUNK_COUNT) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `invalid chunk count ${count}`);
  }
  if (input.plainLengths.length !== count || input.plainCrc32s.length !== count) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, 'directory anchor arrays must match chunk count');
  }
  const tableBytes = count * CHUNK_ENTRY_SIZE;
  const dataStart = CHUNK_CONTAINER_FIXED_SIZE + tableBytes;
  let dataBytes = 0;
  const offsets: number[] = [];
  for (const c of input.compressedChunks) {
    offsets.push(dataStart + dataBytes);
    dataBytes += c.length;
  }
  const out = Buffer.alloc(dataStart + dataBytes);

  // Fixed header (tableCrc filled after the table is built).
  CHUNK_CONTAINER_MAGIC.copy(out, 0);
  out.writeUInt16LE(CHUNK_CONTAINER_VERSION, 4);
  out.writeUInt16LE(0, 6);
  out.writeUInt32LE(input.chunkPlainSize, 8);
  out.writeUInt32LE(count, 12);
  out.writeUInt32LE(tableBytes, 16);
  out.writeUInt32LE(0, 20); // tableCrc32 placeholder

  const table = Buffer.alloc(tableBytes);
  for (let i = 0; i < count; i += 1) {
    const c = input.compressedChunks[i];
    const p = i * CHUNK_ENTRY_SIZE;
    table.writeUInt32LE(i, p + 0);
    table.writeUInt32LE(input.plainLengths[i], p + 4);
    table.writeUInt32LE(c.length, p + 8);
    table.writeUInt32LE(crc32(c) >>> 0, p + 12);
    table.writeUInt32LE(input.plainCrc32s[i] >>> 0, p + 16);
    table.writeBigUInt64LE(BigInt(offsets[i]), p + CHUNK_ENTRY_OFFSET_DATA_OFFSET);
    table.writeUInt32LE(0, p + 28);
  }
  table.copy(out, CHUNK_CONTAINER_FIXED_SIZE);
  out.writeUInt32LE(crc32(table) >>> 0, 20);

  let writePos = dataStart;
  for (const c of input.compressedChunks) {
    c.copy(out, writePos);
    writePos += c.length;
  }
  return out;
}

export interface EncodedChunked {
  container: Buffer;
  compressedChunks: Buffer[];
  plainChunks: Buffer[];
  chunkPlainSize: number;
  chunkCount: number;
  contentCrc32: number;
}

/** Split plaintext into 1 MiB-class chunks and encode an LCK1 container. */
export function encodeChunkedContainer(
  plain: Buffer,
  chunkPlainSize: number = DEFAULT_CHUNK_PLAIN_SIZE,
  level: number = 1,
): EncodedChunked {
  if (chunkPlainSize <= 0 || chunkPlainSize > MAX_CHUNK_PLAIN_SIZE) {
    throw new FormatError(REASON.CHUNK_TABLE_INVALID, `chunkPlainSize ${chunkPlainSize} invalid`);
  }
  const plainChunks: Buffer[] = [];
  const compressedChunks: Buffer[] = [];
  const plainLengths: number[] = [];
  const plainCrc32s: number[] = [];
  const hasher = new Crc32Hasher();
  for (let off = 0; off < plain.length; off += chunkPlainSize) {
    const piece = plain.subarray(off, Math.min(plain.length, off + chunkPlainSize));
    plainChunks.push(piece);
    plainLengths.push(piece.length);
    plainCrc32s.push(crc32(piece) >>> 0);
    hasher.update(piece);
    compressedChunks.push(zlib.deflateRawSync(piece, { level }));
  }
  if (plain.length === 0) {
    // A zero-length FULL content still needs one empty chunk? The format
    // requires chunkCount > 0; represent empty content as one empty chunk.
    const empty = Buffer.alloc(0);
    plainChunks.push(empty);
    plainLengths.push(0);
    plainCrc32s.push(crc32(empty) >>> 0);
    compressedChunks.push(zlib.deflateRawSync(empty, { level }));
  }
  const container = assembleChunkedContainer({
    chunkPlainSize, plainLengths, plainCrc32s, compressedChunks,
  });
  return {
    container,
    compressedChunks,
    plainChunks,
    chunkPlainSize,
    chunkCount: compressedChunks.length,
    contentCrc32: hasher.digest() >>> 0,
  };
}

/**
 * Validate a repair candidate for one directory entry. The immutable
 * plaintext anchors (plainLength + plainCrc32) are the identity gate: a chunk
 * belonging to another index or arbitrary bytes cannot pass.
 */
export function validateReplacementChunk(
  info: ChunkedContainerInfo,
  index: number,
  candidate: Buffer,
): { ok: true; plain: Buffer } | { ok: false; code: string; message: string; details: Record<string, unknown> } {
  const entry = info.entries[index];
  if (!entry) {
    return {
      ok: false,
      code: REASON.CHUNK_INDEX_OUT_OF_RANGE,
      message: `chunk index ${index} out of range (count=${info.chunkCount})`,
      details: { index, chunkCount: info.chunkCount },
    };
  }
  if (!Buffer.isBuffer(candidate) || candidate.length === 0) {
    return {
      ok: false,
      code: REASON.CHUNK_REPAIR_VERIFY_FAILED,
      message: 'repair body is empty',
      details: { index },
    };
  }
  let plain: Buffer;
  try {
    plain = inflateRawChunk(candidate, info.chunkPlainSize + 1024);
  } catch (err) {
    const fe = err as FormatError;
    return {
      ok: false,
      code: REASON.CHUNK_REPAIR_VERIFY_FAILED,
      message: `replacement chunk ${index} is not a valid raw-deflate stream: ${fe.message}`,
      details: { index, candidateLength: candidate.length, detailCode: fe.code },
    };
  }
  if (plain.length !== entry.plainLength) {
    return {
      ok: false,
      code: REASON.CHUNK_REPAIR_VERIFY_FAILED,
      message: `replacement chunk ${index} restores ${plain.length} plain bytes but directory expects ${entry.plainLength}`,
      details: { index, actualPlainLength: plain.length, expectedPlainLength: entry.plainLength,
        detailCode: REASON.CHUNK_PLAIN_LENGTH_MISMATCH },
    };
  }
  const plainCrc = crc32(plain) >>> 0;
  if (plainCrc !== entry.plainCrc32) {
    return {
      ok: false,
      code: REASON.CHUNK_REPAIR_VERIFY_FAILED,
      message: `replacement chunk ${index} plaintext CRC 0x${plainCrc.toString(16)} does not match directory 0x${entry.plainCrc32.toString(16)} — wrong chunk`,
      details: { index, actualPlainCrc32: plainCrc, expectedPlainCrc32: entry.plainCrc32,
        detailCode: REASON.CHUNK_PLAIN_CRC_MISMATCH },
    };
  }
  return { ok: true, plain };
}

/**
 * Rebuild a canonical container replacing exactly one chunk. All other
 * chunk bytes are copied from the current container at their directory
 * offsets. The candidate must pass the plaintext identity gate and the
 * reassembled container must diagnose cleanly.
 */
export function rebuildContainerWithReplacement(
  current: Buffer,
  index: number,
  candidate: Buffer,
): { container: Buffer; diagnosis: ChunkDiagnosis } {
  const info = parseChunkedContainer(current);
  if (!Number.isInteger(index) || index < 0 || index >= info.chunkCount) {
    throw new ChunkRepairRejected(REASON.CHUNK_INDEX_OUT_OF_RANGE,
      `chunk index ${index} out of range (count=${info.chunkCount})`,
      { index, chunkCount: info.chunkCount });
  }
  const check = validateReplacementChunk(info, index, candidate);
  if (!check.ok) {
    throw new ChunkRepairRejected(check.code, check.message, check.details);
  }
  const compressedChunks: Buffer[] = info.entries.map((e) =>
    Buffer.from(current.subarray(e.dataOffset, e.dataOffset + e.compressedLength)));
  compressedChunks[index] = Buffer.from(candidate);
  const rebuilt = assembleChunkedContainer({
    chunkPlainSize: info.chunkPlainSize,
    plainLengths: info.entries.map((e) => e.plainLength),
    plainCrc32s: info.entries.map((e) => e.plainCrc32),
    compressedChunks,
  });
  const diagnosis = diagnoseChunkedContainer(rebuilt);
  if (!diagnosis.ok) {
    throw new ChunkRepairRejected(REASON.CHUNK_REPAIR_VERIFY_FAILED,
      `rebuilt container still has bad chunks: ${diagnosis.badIndexes.join(',')}`,
      { badIndexes: diagnosis.badIndexes });
  }
  return { container: rebuilt, diagnosis };
}

/** Inflate every chunk of a verified container into plaintext Buffers. */
export function inflateChunkedPlainChunks(container: Buffer): Buffer[] {
  const info = parseChunkedContainer(container);
  const plains: Buffer[] = [];
  for (const e of info.entries) {
    const chunk = container.subarray(e.dataOffset, e.dataOffset + e.compressedLength);
    const plain = inflateRawChunk(chunk, info.chunkPlainSize + 1024);
    if (plain.length !== e.plainLength || (crc32(plain) >>> 0) !== e.plainCrc32) {
      throw new FormatError(REASON.CHUNK_PLAIN_CRC_MISMATCH, `chunk ${e.index} failed plaintext verification`);
    }
    plains.push(plain);
  }
  return plains;
}

export interface TruncatedChunkDamage {
  damaged: Buffer;
  originalChunk: Buffer;
  truncatedChunk: Buffer;
  removedTailBytes: number;
  index: number;
}

/**
 * Test/chaos helper: produce a container in which chunk `index` is a prefix of
 * its original raw-deflate stream (tail removed) while the directory is rebuilt
 * consistently for the truncated bytes and every other chunk stays byte-for-byte
 * present and locatable at the new offsets. This models a single truncated
 * compressed chunk with the rest of the container intact.
 */
export function damageChunkTruncated(container: Buffer, index: number, removeTailBytes = 96): TruncatedChunkDamage {
  const info = parseChunkedContainer(container);
  if (index < 0 || index >= info.chunkCount) {
    throw new FormatError(REASON.CHUNK_INDEX_OUT_OF_RANGE, `chunk index ${index} out of range`);
  }
  const parts: Buffer[] = info.entries.map((e) =>
    Buffer.from(container.subarray(e.dataOffset, e.dataOffset + e.compressedLength)));
  const originalChunk = parts[index];
  const cutLen = Math.max(1, originalChunk.length - removeTailBytes);
  const truncatedChunk = Buffer.from(originalChunk.subarray(0, cutLen));
  parts[index] = truncatedChunk;
  const damaged = assembleChunkedContainer({
    chunkPlainSize: info.chunkPlainSize,
    plainLengths: info.entries.map((e) => e.plainLength),
    plainCrc32s: info.entries.map((e) => e.plainCrc32),
    compressedChunks: parts,
  });
  return {
    damaged,
    originalChunk,
    truncatedChunk,
    removedTailBytes: originalChunk.length - truncatedChunk.length,
    index,
  };
}
