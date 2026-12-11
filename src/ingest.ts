/**
 * Streaming archive ingestion.
 *
 * The request byte stream is parsed frame by frame and written straight to
 * disk. Neither the whole archive nor a whole 256 MiB payload is ever held in
 * memory:
 *
 *   prefix(4) -> header(56) -> payload(payloadLength) -> trailer(4)
 *
 * The payload is pulled in bounded pieces; while it streams, the frame CRC and
 * payload CRC are accumulated over the wire bytes and the decoded bytes are
 * written to one tmp file:
 *
 *   FULL  -> tmp file is the verified payload blob (RAW copy / DEFLATE inflate)
 *   DELTA -> tmp file is the inflated ops stream; ops data is carved out of it
 *            into the final ops blob, and descriptors are persisted
 *
 * The version is published (blob rename + metadata JSON) only after frame
 * CRC, payload CRC, decompression, restored size, content CRC and the delta
 * parent chain all pass. A pre-existing readable version for the same id is
 * left untouched when the new record is rejected.
 */
import type { Readable } from 'node:stream';
import fs from 'node:fs/promises';
import { Crc32Hasher, crc32 } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_SIZE,
  RECORD_TYPE_FULL,
  REASON,
  TRAILER_SIZE,
  FormatError,
  parseArchiveHeaderFixed,
  parseRecordHeader,
  type RecordHeaderFields,
} from './format';
import { ContentLayout, decodeOpsStream } from './layout';
import { crcLayout } from './content';
import { ByteReader } from './bytes';
import { makePieceSource } from './inflate';
import type { Store, VersionMeta, IngestSummary } from './store';
import type { OpDescriptor } from './layout';

export interface RecordSummary {
  versionId: number;
  recordType: number;
  parentId: number;
  status: VersionMeta['status'];
  reason?: string;
  blockedBy?: VersionMeta['blockedBy'];
  restoredSize: number;
  verifyMs?: number;
}

export interface MalformedRecord {
  sequence: number;
  code: string;
  message: string;
  bytes?: number;
  versionId?: number;
}

export interface IngestReport {
  archiveId: string;
  ok: boolean;
  fatal?: { code: string; message: string };
  receivedBytes: number;
  records: RecordSummary[];
  malformed: MalformedRecord[];
  summary: IngestSummary;
}


function peekVersionId(buf: Buffer): number | undefined {
  if (buf.length < 16) return undefined;
  const id = Number(buf.readBigUInt64LE(8));
  return Number.isSafeInteger(id) && id > 0 ? id : undefined;
}

function tryHeader(buf: Buffer): RecordHeaderFields | null {
  try { return parseRecordHeader(buf.subarray(0, RECORD_HEADER_SIZE)); } catch { return null; }
}

interface ProcessContext {
  archiveId: string;
  store: Store;
  committed: Map<number, VersionMeta>;
}

async function publishMeta(meta: VersionMeta, store: Store): Promise<VersionMeta> {
  meta.createdAt = meta.createdAt ?? Date.now();
  await store.putVersionMeta(meta);
  return meta;
}

async function markCorrupt(
  ctx: ProcessContext,
  h: RecordHeaderFields | null,
  reason: string,
  message: string,
  extra?: Partial<VersionMeta>,
): Promise<VersionMeta> {
  const now = Date.now();
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: h?.versionId ?? extra?.versionId ?? 0,
    recordType: h?.recordType ?? extra?.recordType ?? 0,
    parentId: h?.parentId ?? extra?.parentId ?? 0,
    restoredSize: h?.restoredSize ?? extra?.restoredSize ?? 0,
    codec: h?.codec ?? extra?.codec ?? 0,
    payloadLength: h?.payloadLength ?? extra?.payloadLength ?? 0,
    payloadCrc32: h?.payloadCrc32 ?? extra?.payloadCrc32 ?? 0,
    contentCrc32: h?.contentCrc32 ?? extra?.contentCrc32 ?? 0,
    status: 'corrupt',
    reason,
    message,
    createdAt: now,
    ...extra,
  };
  const saved = await publishMeta(meta, ctx.store);
  if (saved.versionId > 0) ctx.committed.set(saved.versionId, saved);
  return saved;
}

async function decideFull(
  ctx: ProcessContext,
  header: RecordHeaderFields & { headerCrcValid: boolean },
  tmpPath: string,
  verifiedPayloadCrc: number,
  started: number,
): Promise<VersionMeta> {
  const fh = await fs.open(tmpPath, 'r');
  const size = (await fh.stat()).size;
  let contentCrc = 0;
  try {
    for await (const chunk of fh.createReadStream({ start: 0, end: Math.max(0, size - 1) })) {
      contentCrc = crc32(chunk as Buffer, contentCrc);
    }
  } finally {
    await fh.close();
  }
  contentCrc >>>= 0;

  if (size !== header.restoredSize) {
    return markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
      `declared restoredSize ${header.restoredSize} but decoded ${size}`, { verifyMs: Date.now() - started });
  }
  if (contentCrc !== (header.contentCrc32 >>> 0)) {
    return markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
      `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
      { verifyMs: Date.now() - started });
  }
  const blob = await ctx.store.commitBlob(ctx.archiveId, header.versionId, tmpPath);
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: 0,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: verifiedPayloadCrc,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    blob,
    createdAt: Date.now(),
    verifyMs: Date.now() - started,
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  return meta;
}

async function decideDelta(
  ctx: ProcessContext,
  header: RecordHeaderFields & { headerCrcValid: boolean },
  opsStreamPath: string,
  ops: OpDescriptor[],
  verifiedPayloadCrc: number,
  started: number,
): Promise<VersionMeta> {
  const parent = ctx.committed.get(header.parentId) ?? (await ctx.store.getVersionMeta(ctx.archiveId, header.parentId));
  if (!parent) {
    return markCorrupt(ctx, header, REASON.PARENT_NOT_FOUND,
      `delta references parent version ${header.parentId} which is absent from the archive`,
      { verifyMs: Date.now() - started });
  }
  if (parent.status !== 'readable') {
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: header.parentId,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: verifiedPayloadCrc,
      contentCrc32: header.contentCrc32,
      status: 'blocked',
      reason: REASON.PARENT_UNREADABLE,
      message: `cannot restore delta because parent version ${parent.versionId} is ${parent.status}${parent.reason ? ` (${parent.reason})` : ''}`,
      blockedBy: { versionId: parent.versionId, reason: parent.reason ?? parent.status },
      opsCount: ops.length,
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return meta;
  }

  // The tmp file produced while streaming the ops stream already contains
  // exactly the concatenated op data (decodeOpsStream writes data spans
  // back-to-back), so it *is* the ops blob; no second copy is made.
  const opsTmp = opsStreamPath;

  const draft: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: header.parentId,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: verifiedPayloadCrc,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    ops,
    createdAt: Date.now(),
  };

  let layout;
  try {
    layout = await restoreLayoutWithOverride(ctx, draft);
    if (layout.size !== header.restoredSize) {
      await ctx.store.removeTmp(opsTmp);
      return markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${layout.size} bytes but header declares ${header.restoredSize}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
    }
    const contentCrc = await crcLayout(ctx.store, ctx.archiveId, layout, 4 * 1024 * 1024,
      (source) => (source === `ops:${header.versionId}` ? opsTmp : ctx.store.blobPath(ctx.archiveId, Number(source.split(':')[1]))));
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      await ctx.store.removeTmp(opsTmp);
      return markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${header.contentCrc32.toString(16)}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
    }
  } catch (err) {
    await ctx.store.removeTmp(opsTmp);
    if (err instanceof FormatError) {
      return markCorrupt(ctx, header, err.code, err.message,
        { opsCount: ops.length, verifyMs: Date.now() - started });
    }
    return markCorrupt(ctx, header, REASON.DELTA_APPLY_FAILED,
      `delta application failed: ${(err as Error).message}`,
      { opsCount: ops.length, verifyMs: Date.now() - started });
  }

  // Validation passed: promote the ops blob and publish metadata.
  const blob = await ctx.store.commitBlob(ctx.archiveId, header.versionId, opsTmp);
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: header.parentId,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: verifiedPayloadCrc,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    blob,
    ops: ops.map((o) => ({ kind: o.kind, offset: o.offset, length: o.length, dataOffset: o.dataOffset, dataLength: o.dataLength })),
    opsCount: ops.length,
    createdAt: Date.now(),
    verifyMs: Date.now() - started,
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  return meta;
}

/** Build the layout where the target's ops come from an uncommitted tmp file. */
async function restoreLayoutWithOverride(ctx: ProcessContext, draft: VersionMeta): Promise<ContentLayout> {
  const chain: VersionMeta[] = [draft];
  let current = draft;
  const guard = new Set<number>([draft.versionId]);
  while (current.recordType !== RECORD_TYPE_FULL && current.parentId !== 0) {
    const parent = ctx.committed.get(current.parentId) ?? (await ctx.store.getVersionMeta(ctx.archiveId, current.parentId));
    if (!parent || parent.status !== 'readable') {
      throw new FormatError(REASON.PARENT_UNREADABLE, `parent ${current.parentId} of ${current.versionId} is unreadable`);
    }
    if (guard.has(parent.versionId)) throw new FormatError(REASON.DELTA_APPLY_FAILED, `parent cycle at ${parent.versionId}`);
    guard.add(parent.versionId);
    chain.push(parent);
    current = parent;
  }
  const root = chain[chain.length - 1];
  const layout = ContentLayout.fromRoot(root.versionId, root.restoredSize);
  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    const ops = delta.versionId === draft.versionId ? draft.ops! : delta.ops;
    if (!ops) throw new FormatError(REASON.PARENT_UNREADABLE, `missing ops for readable delta ${delta.versionId}`);
    layout.applyOps(ops, delta.versionId);
  }
  return layout;
}

export async function ingestArchive(input: {
  archiveId: string;
  stream: Readable;
  store: Store;
  label?: string;
}): Promise<IngestReport> {
  const { archiveId, stream, store } = input;
  await store.ensureLayout(archiveId);
  await store.cleanTmp(archiveId);

  const report: IngestReport = {
    archiveId,
    ok: false,
    receivedBytes: 0,
    records: [],
    malformed: [],
    summary: { receivedBytes: 0, recordCount: 0, readable: 0, corrupt: 0, blocked: 0, malformed: 0, finishedAt: 0 },
  };

  const commitCounts = (): IngestSummary => ({
    receivedBytes: report.receivedBytes,
    recordCount: report.records.length,
    readable: report.records.filter((r) => r.status === 'readable').length,
    corrupt: report.records.filter((r) => r.status === 'corrupt').length,
    blocked: report.records.filter((r) => r.status === 'blocked').length,
    malformed: report.malformed.length,
    finishedAt: Date.now(),
  });

  const reader = new ByteReader(stream);

  // ---- Archive header ------------------------------------------------
  const fixed = await reader.readExact(ARCHIVE_HEADER_FIXED_SIZE);
  report.receivedBytes += fixed.length;
  if (fixed.length < ARCHIVE_HEADER_FIXED_SIZE) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive stream ended before fixed header' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  let parsedHeader;
  try {
    parsedHeader = parseArchiveHeaderFixed(fixed.subarray(0, ARCHIVE_HEADER_FIXED_SIZE));
  } catch (err) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: (err as Error).message };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const labelBytes = await reader.readExact(parsedHeader.labelLength);
  report.receivedBytes += labelBytes.length;
  if (labelBytes.length < parsedHeader.labelLength) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive label truncated' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const label = labelBytes.toString('utf8');
  await store.upsertArchiveMeta(archiveId, { label: input.label ?? label });

  // Seed the session view with versions already on disk (e.g. re-upload).
  const committed = new Map<number, VersionMeta>();
  for (const m of await store.listVersionMetas(archiveId)) committed.set(m.versionId, m);
  const ctx: ProcessContext = { archiveId, store, committed };

  // ---- Records --------------------------------------------------------
  let sequence = 0;
  for (;;) {
    const prefix = await reader.readExact(FRAME_PREFIX_SIZE);
    report.receivedBytes += prefix.length;
    if (prefix.length === 0) break; // clean end of archive
    if (prefix.length < FRAME_PREFIX_SIZE) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_PREFIX_TRUNCATED,
        message: 'frame length prefix truncated by end of stream',
        bytes: prefix.length,
      });
      break;
    }
    const frameLength = prefix.readUInt32LE(0);
    if (frameLength < RECORD_HEADER_SIZE + TRAILER_SIZE || frameLength > MAX_FRAME_LENGTH) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_LENGTH_MISMATCH,
        message: `implausible frameLength ${frameLength}`,
      });
      break; // cannot resynchronize a length-framed stream
    }

    const headerBytes = await reader.readExact(RECORD_HEADER_SIZE);
    report.receivedBytes += headerBytes.length;
    sequence += 1;

    // Distinguish "stream ended inside the header" from a parse failure.
    if (headerBytes.length < RECORD_HEADER_SIZE) {
      const vid = headerBytes.length >= 16 ? Number(headerBytes.readBigUInt64LE(8)) : undefined;
      if (vid !== undefined && Number.isSafeInteger(vid) && vid > 0 && !committed.has(vid)) {
        const meta = await markCorrupt(ctx, headerBytes.length >= 20
          ? tryHeader(headerBytes) : null, REASON.RECORD_TRUNCATED,
          `record frame ended mid-header (${headerBytes.length}/${RECORD_HEADER_SIZE} bytes)`, { versionId: vid, verifyMs: 0 });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({
          sequence, code: REASON.RECORD_TRUNCATED,
          message: 'record frame truncated inside its header',
          bytes: headerBytes.length, versionId: vid,
        });
      }
      break;
    }

    let header: RecordHeaderFields & { headerCrcValid: boolean };
    try {
      header = parseRecordHeader(headerBytes);
    } catch (err) {
      const fe = err as FormatError;
      const vid = peekVersionId(headerBytes);
      if (vid !== undefined) {
        const meta = await markCorrupt(ctx, null, fe.code || REASON.BAD_RECORD_HEADER, fe.message, {
          versionId: vid,
          recordType: headerBytes.readUInt32LE(4),
          parentId: Number(headerBytes.readBigUInt64LE(16)),
          restoredSize: Number(headerBytes.readBigUInt64LE(24)),
          codec: headerBytes.readUInt32LE(32),
          payloadLength: headerBytes.readUInt32LE(36),
          verifyMs: 0,
        });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({ sequence, code: fe.code || REASON.BAD_RECORD_HEADER, message: fe.message, bytes: headerBytes.length });
      }
      break;
    }

    const isFull = header.recordType === RECORD_TYPE_FULL;
    const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
    const existing = committed.get(header.versionId);
    const duplicateOfReadable = existing?.status === 'readable';
    const frameHasher = new Crc32Hasher();
    frameHasher.update(headerBytes);
    const payloadHasher = new Crc32Hasher();
    const tmpPath = store.tmpPath(archiveId, header.versionId, isFull ? 'blob' : 'opsstream');
    const started = Date.now();

    // Structural checks that do not require reading the payload.
    if (frameLength !== expectedLength) {
      if (duplicateOfReadable) {
        report.malformed.push({ sequence, code: REASON.FRAME_LENGTH_MISMATCH, message: `frame length ${frameLength} != expected ${expectedLength}`, versionId: header.versionId });
      } else {
        const missingTrailer = frameLength === RECORD_HEADER_SIZE + header.payloadLength;
        const meta = await markCorrupt(ctx, header, missingTrailer ? REASON.MISSING_TRAILER_CHECKSUM : REASON.FRAME_LENGTH_MISMATCH,
          `frame length ${frameLength} does not match header expectation ${expectedLength}`, { verifyMs: 0 });
        report.records.push(toSummary(meta));
      }
      // The frame is self-delimiting by `frameLength`; skip its remaining body
      // (payload, possibly short of the declared trailer) and keep framing.
      const bodyRemaining = frameLength - RECORD_HEADER_SIZE;
      const skipped = await reader.skip(bodyRemaining);
      report.receivedBytes += skipped;
      if (skipped < bodyRemaining) break;
      continue;
    }
    if (!header.headerCrcValid) {
      if (duplicateOfReadable) {
        report.malformed.push({ sequence, code: REASON.BAD_RECORD_HEADER, message: 'record header CRC mismatch', versionId: header.versionId });
      } else {
        const meta = await markCorrupt(ctx, header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', { verifyMs: 0 });
        report.records.push(toSummary(meta));
      }
      await reader.skip(header.payloadLength + TRAILER_SIZE);
      continue;
    }

    // Stream the payload to tmp while accumulating CRCs and decoding.
    let ops: OpDescriptor[] | null = null;
    let payloadFailure: FormatError | null = null;
    const source = makePieceSource(header.codec, header.payloadLength, reader, (chunk) => {
      frameHasher.update(chunk);
      payloadHasher.update(chunk);
    });
    try {
      if (isFull) {
        const fh = await fs.open(tmpPath, 'w');
        try {
          let offset = 0;
          for (;;) {
            const piece = await source.nextPiece(4 * 1024 * 1024);
            if (piece === null) break;
            await fh.write(piece, 0, piece.length, offset);
            offset += piece.length;
          }
        } finally {
          await fh.close();
        }
      } else {
        const fh = await fs.open(tmpPath, 'w');
        try {
          ops = await decodeOpsStream(source, fh);
        } finally {
          await fh.close();
        }
        // The decoder must stop exactly at the payload boundary.
      }
    } catch (err) {
      payloadFailure = err instanceof FormatError ? err : new FormatError(REASON.COMPRESSION_FAILED, (err as Error).message);
    } finally {
      await source.settle();
    }
    if (!payloadFailure && !isFull && ops && source.encodedConsumed !== header.payloadLength) {
      // The ops stream ended without error but before the declared payload
      // length: the frame body was cut short even though the stream ended
      // cleanly (e.g. a decoder that tolerates a short tail).
      payloadFailure = new FormatError(
        REASON.RECORD_TRUNCATED,
        `ops stream ended after ${source.encodedConsumed}/${header.payloadLength} payload bytes`,
      );
    }
    if (!payloadFailure && source.encodedConsumed < header.payloadLength) {
      payloadFailure = new FormatError(
        REASON.RECORD_TRUNCATED,
        `payload ended ${header.payloadLength - source.encodedConsumed} bytes early`,
      );
    }

    // Trailer.
    const trailer = await reader.readExact(TRAILER_SIZE);
    report.receivedBytes += trailer.length;
    if (trailer.length < TRAILER_SIZE) {
      await store.removeTmp(tmpPath);
      if (!duplicateOfReadable) {
        const meta = await markCorrupt(ctx, header, REASON.RECORD_TRUNCATED,
          `record frame ended before trailer (${trailer.length}/${TRAILER_SIZE} bytes)`, { verifyMs: Date.now() - started });
        report.records.push(toSummary(meta));
      }
      break;
    }
    const storedFrameCrc = trailer.readUInt32LE(0);
    if (payloadFailure) {
      // The frame's trailer cannot be validated against a complete payload;
      // the payload itself is corrupt. Attribute to the codec/ops failure.
      await store.removeTmp(tmpPath);
      const shortPayload = source.encodedConsumed < header.payloadLength;
      const effective = payloadFailure.code === REASON.RECORD_TRUNCATED || shortPayload
        ? REASON.RECORD_TRUNCATED
        : payloadFailure.code;
      if (duplicateOfReadable) {
        report.malformed.push({ sequence, code: effective, message: payloadFailure.message, versionId: header.versionId });
      } else {
        const meta = await markCorrupt(ctx, header, effective, payloadFailure.message, { verifyMs: Date.now() - started });
        report.records.push(toSummary(meta));
      }
      // frameLength is authoritative for resynchronization; the trailer was
      // already consumed above, so only the undecoded payload remains.
      const unreadPayload = Math.min(header.payloadLength - source.encodedConsumed, frameLength - RECORD_HEADER_SIZE - TRAILER_SIZE);
      const skipped = await reader.skip(unreadPayload);
      report.receivedBytes += skipped;
      if (skipped < unreadPayload) break;
      continue;
    }
    if (storedFrameCrc !== frameHasher.digest()) {
      await store.removeTmp(tmpPath);
      if (!duplicateOfReadable) {
        const meta = await markCorrupt(ctx, header, REASON.TRAILER_CRC_MISMATCH,
          `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${frameHasher.digest().toString(16)}`,
          { verifyMs: Date.now() - started });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({ sequence, code: REASON.TRAILER_CRC_MISMATCH, message: 'trailer CRC mismatch on duplicate', versionId: header.versionId });
      }
      continue;
    }
    const verifiedPayloadCrc = payloadHasher.digest();
    if (verifiedPayloadCrc !== (header.payloadCrc32 >>> 0)) {
      await store.removeTmp(tmpPath);
      if (!duplicateOfReadable) {
        const meta = await markCorrupt(ctx, header, REASON.PAYLOAD_CRC_MISMATCH,
          `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${verifiedPayloadCrc.toString(16)}`,
          { verifyMs: Date.now() - started });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({ sequence, code: REASON.PAYLOAD_CRC_MISMATCH, message: 'payload CRC mismatch on duplicate', versionId: header.versionId });
      }
      continue;
    }

    if (isFull) {
      const meta = await decideFull(ctx, header, tmpPath, verifiedPayloadCrc, started);
      report.records.push(toSummary(meta));
      continue;
    }
    if (!ops) {
      // decodeOpsStream returned no descriptors only when the ops stream was
      // empty, which decodeOpsStream already rejects. Guard anyway.
      await store.removeTmp(tmpPath);
      const meta = await markCorrupt(ctx, header, REASON.DELTA_OPS_MALFORMED, 'ops stream empty', { verifyMs: Date.now() - started });
      report.records.push(toSummary(meta));
      continue;
    }
    const meta = await decideDelta(ctx, header, tmpPath, ops, verifiedPayloadCrc, started);
    report.records.push(toSummary(meta));
  }

  report.ok = !report.fatal;
  report.summary = commitCounts();
  const archiveMeta = await store.readArchiveMeta(archiveId);
  await store.upsertArchiveMeta(archiveId, {
    label: input.label ?? archiveMeta?.label,
    uploads: (archiveMeta?.uploads ?? 0) + 1,
    lastUploadAt: Date.now(),
    lastReport: report.summary,
  });
  await store.cleanTmp(archiveId);
  return report;
}

function toSummary(meta: VersionMeta): RecordSummary {
  return {
    versionId: meta.versionId,
    recordType: meta.recordType,
    parentId: meta.parentId,
    status: meta.status,
    reason: meta.reason,
    blockedBy: meta.blockedBy,
    restoredSize: meta.restoredSize,
    verifyMs: meta.verifyMs,
  };
}

