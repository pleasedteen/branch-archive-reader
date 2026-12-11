/**
 * LABARC/1 — public binary archive format used by the lab archive service.
 *
 * LABARC/2 (see docs/FORMAT2.md) keeps the exact same ArchiveHeader +
 * RecordFrame framing and adds:
 *   - magic "LABARC2\0" with formatMajor = 2 (LABARC/1 archives stay readable);
 *   - codec = 2 (CHUNKED_DEFLATE) for FULL records: the payload is the public
 *     LCK1 chunked-compression container (1 MiB-class independent raw-deflate
 *     chunks with a per-chunk directory), enabling chunk-level diagnosis and
 *     single-chunk repair without re-uploading the whole version.
 *
 * Stream layout (all integers little-endian):
 *
 *   ArchiveHeader
 *   RecordFrame*
 *
 * ArchiveHeader (fixed 32 bytes + label):
 *   char[8]  magic            LABARC/1: 4C 41 42 41 52 43 31 00 ("LABARC1\0")
 *                            LABARC/2: 4C 41 42 41 52 43 32 00 ("LABARC2\0")
 *   u16      formatMajor      1 or 2 (must match the magic family)
 *   u16      formatMinor      0
 *   u32      fixedHeaderSize  = 32
 *   u64      createdAtUnixMs
 *   u32      labelLength      (<= 256)
 *   u32      headerCrc32      CRC-32 of bytes [0, 28)
 *   bytes    label            UTF-8, labelLength bytes
 *
 * RecordFrame:
 *   u32      frameLength      byte count of the RecordBody that follows
 *   RecordBody:
 *     RecordHeader (fixed 56 bytes):
 *       u32 headerSize          = 56
 *       u32 recordType          1 = FULL snapshot, 2 = DELTA
 *       u64 versionId           unique positive id inside the archive
 *       u64 parentId            FULL: 0 ; DELTA: id of an earlier version
 *       u64 restoredSize        length in bytes of the restored version
 *       u32 codec               0 = RAW, 1 = raw DEFLATE (RFC 1951),
 *                               2 = CHUNKED_DEFLATE (LCK1 container, FULL only)
 *       u32 payloadLength       bytes of payload
 *       u32 payloadCrc32        CRC-32 of the payload bytes
 *       u32 contentCrc32        CRC-32 of the fully restored content
 *       u32 flags               reserved, must be 0
 *       u32 headerCrc32         CRC-32 of header bytes [0, 52)
 *     bytes payload[payloadLength]
 *       FULL  -> codec-compressed restored content (codec 2: LCK1 container)
 *       DELTA -> codec-compressed encoded operation stream (see delta.ts)
 *     u32 frameCrc32            CRC-32 of RecordHeader + payload
 *
 * A frame is self-delimiting via frameLength. Every record is verified
 * independently; a damaged record never invalidates earlier committed
 * versions or branches that descend from a good ancestor.
 */
import { crc32, Crc32Hasher } from './crc';

export const MAGIC_V1: Buffer = Buffer.from([0x4c, 0x41, 0x42, 0x41, 0x52, 0x43, 0x31, 0x00]);
export const MAGIC_V2: Buffer = Buffer.from([0x4c, 0x41, 0x42, 0x41, 0x52, 0x43, 0x32, 0x00]);
/** Default/current magic is LABARC/1; use MAGIC_V2 for chunked archives. */
export const MAGIC: Buffer = MAGIC_V1;
export const FORMAT_MAJOR_V1 = 1;
export const FORMAT_MAJOR_V2 = 2;
export const FORMAT_MAJOR = FORMAT_MAJOR_V1;
export const FORMAT_MINOR = 0;

export const ARCHIVE_HEADER_FIXED_SIZE = 32;
export const MAX_LABEL_LENGTH = 256;

export const RECORD_HEADER_SIZE = 56;
export const RECORD_HEADER_CRC_OFFSET = 52;
export const TRAILER_SIZE = 4;
export const FRAME_PREFIX_SIZE = 4;

export const RECORD_TYPE_FULL = 1;
export const RECORD_TYPE_DELTA = 2;

export const CODEC_RAW = 0;
export const CODEC_DEFLATE_RAW = 1;
/**
 * Chunked raw-DEFLATE container (LCK1) for FULL versions — see chunked.ts and
 * docs/FORMAT2.md. Each 1 MiB-class plaintext chunk is an independent deflate
 * stream with its own directory entry (offset/length/dual CRC), so a single
 * truncated chunk can be located, diagnosed and replaced by index while all
 * other chunks stay addressable.
 */
export const CODEC_CHUNKED_DEFLATE = 2;

/** Upper bound for a single frame body; generous (2 GiB - 1) for the 256 MiB profile. */
export const MAX_FRAME_LENGTH = 0x7fffffff;

export type RecordStatus = 'readable' | 'corrupt' | 'blocked';

/** Machine-readable failure reasons exposed by the HTTP API. */
export const REASON = {
  BAD_ARCHIVE_HEADER: 'BAD_ARCHIVE_HEADER',
  FRAME_PREFIX_TRUNCATED: 'FRAME_PREFIX_TRUNCATED',
  RECORD_TRUNCATED: 'RECORD_TRUNCATED',
  BAD_RECORD_HEADER: 'BAD_RECORD_HEADER',
  FRAME_LENGTH_MISMATCH: 'FRAME_LENGTH_MISMATCH',
  MISSING_TRAILER_CHECKSUM: 'MISSING_TRAILER_CHECKSUM',
  TRAILER_CRC_MISMATCH: 'TRAILER_CRC_MISMATCH',
  PAYLOAD_CRC_MISMATCH: 'PAYLOAD_CRC_MISMATCH',
  CODEC_UNSUPPORTED: 'CODEC_UNSUPPORTED',
  COMPRESSED_DATA_TRUNCATED: 'COMPRESSED_DATA_TRUNCATED',
  COMPRESSION_FAILED: 'COMPRESSION_FAILED',
  RESTORED_SIZE_MISMATCH: 'RESTORED_SIZE_MISMATCH',
  CONTENT_CRC_MISMATCH: 'CONTENT_CRC_MISMATCH',
  DELTA_OPS_MALFORMED: 'DELTA_OPS_MALFORMED',
  PARENT_NOT_FOUND: 'PARENT_NOT_FOUND',
  PARENT_UNREADABLE: 'PARENT_UNREADABLE',
  DELTA_APPLY_FAILED: 'DELTA_APPLY_FAILED',
  // ---- LABARC/2 chunked compression + chunk-level repair ----
  CHUNK_TABLE_INVALID: 'CHUNK_TABLE_INVALID',
  CHUNK_INDEX_OUT_OF_RANGE: 'CHUNK_INDEX_OUT_OF_RANGE',
  CHUNK_DATA_TRUNCATED: 'CHUNK_DATA_TRUNCATED',
  CHUNK_COMPRESSED_CRC_MISMATCH: 'CHUNK_COMPRESSED_CRC_MISMATCH',
  CHUNK_DEFLATE_TRUNCATED: 'CHUNK_DEFLATE_TRUNCATED',
  CHUNK_DEFLATE_FAILED: 'CHUNK_DEFLATE_FAILED',
  CHUNK_PLAIN_LENGTH_MISMATCH: 'CHUNK_PLAIN_LENGTH_MISMATCH',
  CHUNK_PLAIN_CRC_MISMATCH: 'CHUNK_PLAIN_CRC_MISMATCH',
  CHUNK_REPAIR_VERIFY_FAILED: 'CHUNK_REPAIR_VERIFY_FAILED',
  CHUNK_NOT_DAMAGED: 'CHUNK_NOT_DAMAGED',
  CHUNK_REPAIR_NOT_SUPPORTED: 'CHUNK_REPAIR_NOT_SUPPORTED',
  REPAIR_BODY_TOO_LARGE: 'REPAIR_BODY_TOO_LARGE',
  BLOB_MISSING: 'BLOB_MISSING',
} as const;

export type ReasonCode = (typeof REASON)[keyof typeof REASON];

export interface ArchiveHeaderFields {
  createdAtMs: number;
  label: string;
  /** Format major family (1 = LABARC/1, 2 = LABARC/2 chunked). */
  formatMajor: number;
}

export interface RecordHeaderFields {
  recordType: number;
  versionId: number;
  parentId: number;
  restoredSize: number;
  codec: number;
  payloadLength: number;
  payloadCrc32: number;
  contentCrc32: number;
  flags?: number;
}

export class FormatError extends Error {
  constructor(
    public readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = 'FormatError';
  }
}

export function isValidArchiveId(id: string): boolean {
  return /^[A-Za-z0-9._-]{1,128}$/.test(id);
}

export function writeArchiveHeader(
  label: string,
  createdAtMs: number = Date.now(),
  formatMajor: number = FORMAT_MAJOR_V1,
): Buffer {
  const labelBytes = Buffer.from(label, 'utf8');
  if (labelBytes.length > MAX_LABEL_LENGTH) {
    throw new FormatError('LABEL_TOO_LONG', `label is ${labelBytes.length} bytes, max ${MAX_LABEL_LENGTH}`);
  }
  if (formatMajor !== FORMAT_MAJOR_V1 && formatMajor !== FORMAT_MAJOR_V2) {
    throw new FormatError('BAD_FORMAT_MAJOR', `unsupported archive format major ${formatMajor}`);
  }
  const magic = formatMajor === FORMAT_MAJOR_V2 ? MAGIC_V2 : MAGIC_V1;
  const fixed = Buffer.alloc(ARCHIVE_HEADER_FIXED_SIZE);
  magic.copy(fixed, 0);
  fixed.writeUInt16LE(formatMajor, 8);
  fixed.writeUInt16LE(FORMAT_MINOR, 10);
  fixed.writeUInt32LE(ARCHIVE_HEADER_FIXED_SIZE, 12);
  fixed.writeBigUInt64LE(BigInt(createdAtMs), 16);
  fixed.writeUInt32LE(labelBytes.length, 24);
  fixed.writeUInt32LE(crc32(fixed.subarray(0, 28)), 28);
  return Buffer.concat([fixed, labelBytes]);
}

export interface ParsedArchiveHeader {
  createdAtMs: number;
  label: string;
  labelLength: number;
  totalLength: number;
  formatMajor: number;
}

export function parseArchiveHeaderFixed(fixed: Buffer): ParsedArchiveHeader {
  if (fixed.length < ARCHIVE_HEADER_FIXED_SIZE) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER, 'archive header shorter than 32 bytes');
  }
  const isV1 = fixed.subarray(0, 8).equals(MAGIC_V1);
  const isV2 = fixed.subarray(0, 8).equals(MAGIC_V2);
  if (!isV1 && !isV2) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER, 'missing LABARC/1 or LABARC/2 magic');
  }
  const major = fixed.readUInt16LE(8);
  const expectedMajor = isV2 ? FORMAT_MAJOR_V2 : FORMAT_MAJOR_V1;
  if (major !== expectedMajor) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER,
      `magic family ${expectedMajor} but formatMajor field is ${major}`);
  }
  // minor version is read for diagnostics/future negotiation; readers accept
  // any minor within a known major family.
  const formatMinor = fixed.readUInt16LE(10);
  void formatMinor;
  const fixedSize = fixed.readUInt32LE(12);
  if (fixedSize !== ARCHIVE_HEADER_FIXED_SIZE) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER, `unexpected fixed header size ${fixedSize}`);
  }
  const storedCrc = fixed.readUInt32LE(28);
  const actualCrc = crc32(fixed.subarray(0, 28));
  if (storedCrc !== actualCrc) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER, 'archive header CRC mismatch');
  }
  const labelLength = fixed.readUInt32LE(24);
  if (labelLength > MAX_LABEL_LENGTH) {
    throw new FormatError(REASON.BAD_ARCHIVE_HEADER, `label length ${labelLength} out of range`);
  }
  return {
    createdAtMs: Number(fixed.readBigUInt64LE(16)),
    label: '',
    labelLength,
    totalLength: ARCHIVE_HEADER_FIXED_SIZE + labelLength,
    formatMajor: major,
  };
}

export function parseArchiveLabel(labelBytes: Buffer): string {
  return labelBytes.toString('utf8');
}

/** Serialize the 56-byte record header, including its self-CRC. */
export function encodeRecordHeader(h: RecordHeaderFields): Buffer {
  const header = Buffer.alloc(RECORD_HEADER_SIZE);
  header.writeUInt32LE(RECORD_HEADER_SIZE, 0);
  header.writeUInt32LE(h.recordType, 4);
  header.writeBigUInt64LE(BigInt(h.versionId), 8);
  header.writeBigUInt64LE(BigInt(h.parentId), 16);
  header.writeBigUInt64LE(BigInt(h.restoredSize), 24);
  header.writeUInt32LE(h.codec, 32);
  header.writeUInt32LE(h.payloadLength, 36);
  header.writeUInt32LE(h.payloadCrc32 >>> 0, 40);
  header.writeUInt32LE(h.contentCrc32 >>> 0, 44);
  header.writeUInt32LE(h.flags ?? 0, 48);
  header.writeUInt32LE(crc32(header.subarray(0, RECORD_HEADER_CRC_OFFSET)) >>> 0, RECORD_HEADER_CRC_OFFSET);
  return header;
}

export function parseRecordHeader(buf: Buffer): RecordHeaderFields & { headerCrcValid: boolean } {
  if (buf.length < RECORD_HEADER_SIZE) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, `record header too short: ${buf.length}`);
  }
  const headerSize = buf.readUInt32LE(0);
  if (headerSize !== RECORD_HEADER_SIZE) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, `unexpected record header size ${headerSize}`);
  }
  const storedCrc = buf.readUInt32LE(RECORD_HEADER_CRC_OFFSET);
  const actualCrc = crc32(buf.subarray(0, RECORD_HEADER_CRC_OFFSET));
  const fields: RecordHeaderFields = {
    recordType: buf.readUInt32LE(4),
    versionId: Number(buf.readBigUInt64LE(8)),
    parentId: Number(buf.readBigUInt64LE(16)),
    restoredSize: Number(buf.readBigUInt64LE(24)),
    codec: buf.readUInt32LE(32),
    payloadLength: buf.readUInt32LE(36),
    payloadCrc32: buf.readUInt32LE(40),
    contentCrc32: buf.readUInt32LE(44),
    flags: buf.readUInt32LE(48),
  };
  if (!Number.isSafeInteger(fields.versionId) || fields.versionId <= 0) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, `invalid versionId ${fields.versionId}`);
  }
  if (fields.recordType !== RECORD_TYPE_FULL && fields.recordType !== RECORD_TYPE_DELTA) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, `unknown record type ${fields.recordType}`);
  }
  if (fields.codec !== CODEC_RAW && fields.codec !== CODEC_DEFLATE_RAW && fields.codec !== CODEC_CHUNKED_DEFLATE) {
    throw new FormatError(REASON.CODEC_UNSUPPORTED, `unsupported codec ${fields.codec}`);
  }
  if (fields.codec === CODEC_CHUNKED_DEFLATE && fields.recordType !== RECORD_TYPE_FULL) {
    throw new FormatError(REASON.CODEC_UNSUPPORTED, 'CHUNKED_DEFLATE codec is only valid for FULL records');
  }
  if (!Number.isSafeInteger(fields.restoredSize) || fields.restoredSize < 0) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, 'invalid restoredSize');
  }
  if (fields.payloadLength > MAX_FRAME_LENGTH) {
    throw new FormatError(REASON.BAD_RECORD_HEADER, 'payloadLength exceeds limit');
  }
  return { ...fields, headerCrcValid: storedCrc === actualCrc };
}

/**
 * Build the wire chunks for one complete record frame. Returned as separate
 * buffers so a 256 MiB payload is never copied into one giant frame buffer.
 */
export function recordFrameChunks(
  h: RecordHeaderFields,
  payload: Buffer,
): { prefix: Buffer; header: Buffer; payload: Buffer; trailer: Buffer } {
  if (payload.length !== h.payloadLength) {
    throw new FormatError('PAYLOAD_LENGTH_MISMATCH', `payload ${payload.length} != header ${h.payloadLength}`);
  }
  const header = encodeRecordHeader(h);
  const frameLength = RECORD_HEADER_SIZE + payload.length + TRAILER_SIZE;
  const prefix = Buffer.alloc(FRAME_PREFIX_SIZE);
  prefix.writeUInt32LE(frameLength, 0);
  // Incremental CRC so a 256 MiB payload is never copied into a concat buffer.
  const frameHasher = new Crc32Hasher();
  frameHasher.update(header);
  frameHasher.update(payload);
  const frameCrc = frameHasher.digest();
  const trailer = Buffer.alloc(TRAILER_SIZE);
  trailer.writeUInt32LE(frameCrc >>> 0, 0);
  return { prefix, header, payload, trailer };
}

/** Convenience for small records / CLI file output. */
export function buildRecordFrame(h: RecordHeaderFields, payload: Buffer): Buffer {
  const parts = recordFrameChunks(h, payload);
  return Buffer.concat([parts.prefix, parts.header, parts.payload, parts.trailer]);
}

export function decompressPayload(payload: Buffer, codec: number): Buffer {
  if (codec === CODEC_RAW) return payload;
  if (codec === CODEC_DEFLATE_RAW) {
    // One-shot inflate; truncated streams throw Z_BUF_ERROR / Z_DATA_ERROR,
    // which the ingest layer maps to COMPRESSED_DATA_TRUNCATED.
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    const zlib = require('node:zlib') as typeof import('node:zlib');
    try {
      return zlib.inflateRawSync(payload, { maxOutputLength: 512 * 1024 * 1024 });
    } catch (err) {
      const e = err as NodeJS.ErrnoException;
      if (e.code === 'Z_BUF_ERROR' || /unexpected end of file|buffer error/i.test(e.message)) {
        throw new FormatError(REASON.COMPRESSED_DATA_TRUNCATED, `deflate stream truncated: ${e.message}`);
      }
      throw new FormatError(REASON.COMPRESSION_FAILED, `deflate decompression failed: ${e.message}`);
    }
  }
  throw new FormatError(REASON.CODEC_UNSUPPORTED, `unsupported codec ${codec}`);
}

export function compressPayload(payload: Buffer, codec: number, level = 1): Buffer {
  if (codec === CODEC_RAW) return payload;
  const zlib = require('node:zlib') as typeof import('node:zlib');
  return zlib.deflateRawSync(payload, { level });
}
