/**
 * Streaming archive ingestion.
 *
 * The request byte stream is parsed frame by frame without buffering the whole
 * archive. Each record is fully verified (frame CRC -> payload CRC ->
 * decompression -> restored size -> content CRC -> delta parent chain) before
 * its version metadata is published. Already committed versions stay visible
 * while later records are still streaming or fail.
 */
import type { Readable } from 'node:stream';
import { crc32 } from './crc';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_SIZE,
  REASON,
  TRAILER_SIZE,
  CODEC_CHUNKED_DEFLATE,
  decompressPayload,
  parseArchiveHeaderFixed,
  parseRecordHeader,
  FormatError,
  type RecordHeaderFields,
} from './format';
import { decodeOps } from './delta';
import { diagnoseChunkedContainer } from './chunked';
import { restoreChain } from './content';
import type { Store, VersionMeta, IngestSummary } from './store';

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

interface ReadResult {
  buf: Buffer;
  /** true when the stream ended before n bytes were available. */
  eof: boolean;
}

/** Read exactly n bytes from a paused-mode Readable, or the short tail at EOF. */
export function readExact(stream: Readable, n: number): Promise<ReadResult> {
  return new Promise((resolve, reject) => {
    if (n <= 0) {
      resolve({ buf: Buffer.alloc(0), eof: false });
      return;
    }
    const parts: Buffer[] = [];
    let got = 0;
    let settled = false;

    const cleanup = (): void => {
      stream.off('readable', onReadable);
      stream.off('end', onEnd);
      stream.off('error', onError);
      stream.off('close', onClose);
    };
    const finish = (eof: boolean): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({ buf: Buffer.concat(parts, got), eof });
    };
    const onError = (err: unknown): void => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };
    const onClose = (): void => {
      // Some streams close without a final 'end' after an abort; resolve with
      // whatever was accumulated so the caller can classify a partial frame.
      if (!settled && got < n) finish(true);
    };
    const drain = (): void => {
      while (got < n) {
        let chunk: Buffer | null;
        try {
          chunk = stream.read(n - got) as Buffer | null;
        } catch (err) {
          onError(err);
          return;
        }
        if (chunk === null) break;
        parts.push(chunk);
        got += chunk.length;
        if (got >= n) {
          finish(false);
          return;
        }
      }
    };
    const onReadable = (): void => drain();
    const onEnd = (): void => {
      drain();
      if (!settled) finish(got < n);
    };

    stream.on('readable', onReadable);
    stream.on('end', onEnd);
    stream.on('error', onError);
    stream.on('close', onClose);
    drain();
  });
}

function peekVersionId(body: Buffer): number | undefined {
  if (body.length < RECORD_HEADER_SIZE) return undefined;
  try {
    const id = Number(body.readBigUInt64LE(8));
    return Number.isSafeInteger(id) && id > 0 ? id : undefined;
  } catch {
    return undefined;
  }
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

async function processRecord(
  ctx: ProcessContext,
  body: Buffer,
  frameLength: number,
): Promise<{ meta: VersionMeta } | { malformed: MalformedRecord }> {
  const started = Date.now();
  let header: RecordHeaderFields & { headerCrcValid: boolean };
  try {
    header = parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
  } catch (err) {
    const fe = err as FormatError;
    const versionId = peekVersionId(body);
    if (versionId !== undefined) {
      const meta = await markCorrupt(ctx, null, fe.code || REASON.BAD_RECORD_HEADER, fe.message, {
        versionId,
        recordType: body.length > 4 ? body.readUInt32LE(4) : 0,
        parentId: body.length >= 24 ? Number(body.readBigUInt64LE(16)) : 0,
        restoredSize: body.length >= 32 ? Number(body.readBigUInt64LE(24)) : 0,
        verifyMs: Date.now() - started,
      });
      return { meta };
    }
    return {
      malformed: {
        sequence: 0,
        code: fe.code || REASON.BAD_RECORD_HEADER,
        message: fe.message,
        bytes: body.length,
      },
    };
  }

  const expectedLength = RECORD_HEADER_SIZE + header.payloadLength + TRAILER_SIZE;
  if (frameLength !== expectedLength || body.length !== frameLength) {
    const missingTrailer = body.length >= RECORD_HEADER_SIZE + header.payloadLength &&
      body.length < expectedLength;
    const reason = missingTrailer ? REASON.MISSING_TRAILER_CHECKSUM : REASON.FRAME_LENGTH_MISMATCH;
    const meta = await markCorrupt(ctx, header, reason,
      `frame length ${frameLength} / body ${body.length} does not match header expectation ${expectedLength}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  const payload = body.subarray(RECORD_HEADER_SIZE, RECORD_HEADER_SIZE + header.payloadLength);
  const trailer = body.subarray(RECORD_HEADER_SIZE + header.payloadLength, expectedLength);

  if (!header.headerCrcValid) {
    const meta = await markCorrupt(ctx, header, REASON.BAD_RECORD_HEADER, 'record header CRC mismatch', {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  // Trailing frame checksum covers header + payload.
  const storedFrameCrc = trailer.readUInt32LE(0);
  const actualFrameCrc = crc32(body.subarray(0, body.length - TRAILER_SIZE)) >>> 0;
  if (storedFrameCrc !== actualFrameCrc) {
    const meta = await markCorrupt(ctx, header, REASON.TRAILER_CRC_MISMATCH,
      `trailing checksum 0x${storedFrameCrc.toString(16)} != computed 0x${(actualFrameCrc >>> 0).toString(16)}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  // Payload checksum.
  const payloadCrc = crc32(payload) >>> 0;
  if (payloadCrc !== (header.payloadCrc32 >>> 0)) {
    const meta = await markCorrupt(ctx, header, REASON.PAYLOAD_CRC_MISMATCH,
      `payload CRC 0x${header.payloadCrc32.toString(16)} != computed 0x${payloadCrc.toString(16)}`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  // ---- LABARC/2 chunked FULL (codec = CHUNKED_DEFLATE) -------------------
  // The payload is an LCK1 container. Every chunk is verified independently so
  // a single truncated chunk is classified with its index while the rest of
  // the directory stays locatable. The container itself (not the expanded
  // plaintext) is retained as the version blob for chunk-level repair.
  if (header.codec === CODEC_CHUNKED_DEFLATE) {
    const chunkedInfo = {
      format: 'LABARC/2-CHUNKED' as const,
      chunkPlainSize: 0,
      chunkCount: 0,
      firstBadIndex: null as number | null,
      badIndexes: [] as number[],
    };
    const diagnosis = diagnoseChunkedContainer(payload);
    if (!diagnosis.containerValid) {
      chunkedInfo.chunkPlainSize = diagnosis.chunkPlainSize;
      chunkedInfo.chunkCount = diagnosis.chunkCount;
      const meta = await markCorrupt(
        ctx, header,
        diagnosis.containerError?.code ?? REASON.CHUNK_TABLE_INVALID,
        diagnosis.containerError?.message ?? 'chunked container invalid',
        { verifyMs: Date.now() - started, chunked: chunkedInfo },
      );
      return { meta };
    }
    chunkedInfo.chunkPlainSize = diagnosis.chunkPlainSize;
    chunkedInfo.chunkCount = diagnosis.chunkCount;
    chunkedInfo.badIndexes = diagnosis.badIndexes;
    chunkedInfo.firstBadIndex = diagnosis.firstBadIndex;

    if (!diagnosis.ok) {
      const first = diagnosis.chunks[diagnosis.firstBadIndex ?? 0];
      const meta = await markCorrupt(
        ctx, header,
        first?.reason ?? REASON.CHUNK_DATA_TRUNCATED,
        `chunk ${first?.index ?? '?'} of ${diagnosis.chunkCount} is ${first?.state ?? 'bad'}` +
          `${first?.detail ? `: ${first.detail}` : ''}; badIndexes=[${diagnosis.badIndexes.join(',')}]`,
        { verifyMs: Date.now() - started, chunked: chunkedInfo },
      );
      return { meta };
    }
    if (diagnosis.restoredSize !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `chunked restored size ${diagnosis.restoredSize} != header restoredSize ${header.restoredSize}`,
        { verifyMs: Date.now() - started, chunked: chunkedInfo });
      return { meta };
    }
    const contentCrc = diagnosis.contentCrc32 >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `chunked content CRC 0x${contentCrc.toString(16)} != declared 0x${(header.contentCrc32 >>> 0).toString(16)}`,
        { verifyMs: Date.now() - started, chunked: chunkedInfo });
      return { meta };
    }
    const blob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: 0,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'readable',
      blob,
      chunked: { ...chunkedInfo, firstBadIndex: null, badIndexes: [] },
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // Decompress (catches truncated compressed streams).
  let decoded: Buffer;
  try {
    decoded = decompressPayload(payload, header.codec);
  } catch (err) {
    const fe = err as FormatError;
    const meta = await markCorrupt(ctx, header, fe.code || REASON.COMPRESSION_FAILED, fe.message, {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  if (header.recordType === 1) {
    // FULL snapshot.
    if (decoded.length !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `declared restoredSize ${header.restoredSize} but decompressed ${decoded.length}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }
    const contentCrc = crc32(decoded) >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `content CRC 0x${header.contentCrc32.toString(16)} != computed 0x${contentCrc.toString(16)}`,
        { verifyMs: Date.now() - started });
      return { meta };
    }
    const blob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: 0,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'readable',
      blob,
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // DELTA record: decode ops first (own structural validity).
  let ops;
  try {
    ops = decodeOps(decoded);
  } catch (err) {
    const fe = err as FormatError;
    const meta = await markCorrupt(ctx, header, fe.code || REASON.DELTA_OPS_MALFORMED, fe.message, {
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  const parent = ctx.committed.get(header.parentId) ?? (await ctx.store.getVersionMeta(ctx.archiveId, header.parentId));
  if (!parent) {
    const meta = await markCorrupt(ctx, header, REASON.PARENT_NOT_FOUND,
      `delta references parent version ${header.parentId} which is absent from the archive`,
      { verifyMs: Date.now() - started });
    return { meta };
  }

  if (parent.status !== 'readable') {
    // The delta record itself already passed frame/payload CRC, decompression
    // and ops decoding; retain its verified payload so that once the ancestor
    // is repaired the blocked descendant can be re-validated from disk (and
    // report its own corruption if its blob was independently damaged).
    const blockedBlob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
    const meta: VersionMeta = {
      archiveId: ctx.archiveId,
      versionId: header.versionId,
      recordType: header.recordType,
      parentId: header.parentId,
      restoredSize: header.restoredSize,
      codec: header.codec,
      payloadLength: header.payloadLength,
      payloadCrc32: header.payloadCrc32,
      contentCrc32: header.contentCrc32,
      status: 'blocked',
      reason: REASON.PARENT_UNREADABLE,
      message: `cannot restore delta because parent version ${parent.versionId} is ${parent.status}${parent.reason ? ` (${parent.reason})` : ''}`,
      blockedBy: { versionId: parent.versionId, reason: parent.reason ?? parent.status },
      opsCount: ops.length,
      blob: blockedBlob,
      createdAt: Date.now(),
      verifyMs: Date.now() - started,
    };
    await publishMeta(meta, ctx.store);
    ctx.committed.set(meta.versionId, meta);
    return { meta };
  }

  // Validate the delta by applying it to the parent's restored segmented
  // content. The returned SegmentedContent is local to this verification and
  // its segment splices never mutate the shared backing buffers.
  try {
    const candidate = await restoreChain(ctx.store, ctx.archiveId, parent);
    candidate.applyOps(ops);
    if (candidate.size !== header.restoredSize) {
      const meta = await markCorrupt(ctx, header, REASON.RESTORED_SIZE_MISMATCH,
        `delta restores to ${candidate.size} bytes but header declares ${header.restoredSize}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
      return { meta };
    }
    const contentCrc = candidate.crc32() >>> 0;
    if (contentCrc !== (header.contentCrc32 >>> 0)) {
      const meta = await markCorrupt(ctx, header, REASON.CONTENT_CRC_MISMATCH,
        `restored content CRC 0x${contentCrc.toString(16)} != declared 0x${header.contentCrc32.toString(16)}`,
        { opsCount: ops.length, verifyMs: Date.now() - started });
      return { meta };
    }
  } catch (err) {
    const fe = err as FormatError;
    const code = fe.code === REASON.DELTA_APPLY_FAILED ? REASON.DELTA_APPLY_FAILED : REASON.DELTA_APPLY_FAILED;
    const meta = await markCorrupt(ctx, header, code, `delta application failed: ${(err as Error).message}`, {
      opsCount: ops.length,
      verifyMs: Date.now() - started,
    });
    return { meta };
  }

  const blob = await ctx.store.writeBlob(ctx.archiveId, header.versionId, payload);
  const meta: VersionMeta = {
    archiveId: ctx.archiveId,
    versionId: header.versionId,
    recordType: header.recordType,
    parentId: header.parentId,
    restoredSize: header.restoredSize,
    codec: header.codec,
    payloadLength: header.payloadLength,
    payloadCrc32: header.payloadCrc32,
    contentCrc32: header.contentCrc32,
    status: 'readable',
    blob,
    opsCount: ops.length,
    createdAt: Date.now(),
    verifyMs: Date.now() - started,
  };
  await publishMeta(meta, ctx.store);
  ctx.committed.set(meta.versionId, meta);
  return { meta };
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

  const commitCounts = (): IngestSummary => {
    const summaries = report.records;
    return {
      receivedBytes: report.receivedBytes,
      recordCount: summaries.length,
      readable: summaries.filter((r) => r.status === 'readable').length,
      corrupt: summaries.filter((r) => r.status === 'corrupt').length,
      blocked: summaries.filter((r) => r.status === 'blocked').length,
      malformed: report.malformed.length,
      finishedAt: Date.now(),
    };
  };

  // ---- Archive header ----
  const fixed = await readExact(stream, ARCHIVE_HEADER_FIXED_SIZE);
  report.receivedBytes += fixed.buf.length;
  if (fixed.eof || fixed.buf.length < ARCHIVE_HEADER_FIXED_SIZE) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive stream ended before fixed header' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  let parsedHeader;
  try {
    parsedHeader = parseArchiveHeaderFixed(fixed.buf);
  } catch (err) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: (err as Error).message };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const labelResult = await readExact(stream, parsedHeader.labelLength);
  report.receivedBytes += labelResult.buf.length;
  if (labelResult.eof || labelResult.buf.length < parsedHeader.labelLength) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive label truncated' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    return report;
  }
  const label = labelResult.buf.toString('utf8');
  await store.upsertArchiveMeta(archiveId, { label: input.label ?? label });

  // Seed the session view with versions already on disk (e.g. re-upload).
  const committed = new Map<number, VersionMeta>();
  for (const m of await store.listVersionMetas(archiveId)) committed.set(m.versionId, m);
  const ctx: ProcessContext = { archiveId, store, committed };

  // ---- Records ----
  let sequence = 0;
  for (;;) {
    const prefix = await readExact(stream, FRAME_PREFIX_SIZE);
    report.receivedBytes += prefix.buf.length;
    if (prefix.eof && prefix.buf.length === 0) break; // clean end of archive
    if (prefix.eof || prefix.buf.length < FRAME_PREFIX_SIZE) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_PREFIX_TRUNCATED,
        message: 'frame length prefix truncated by end of stream',
        bytes: prefix.buf.length,
      });
      break;
    }
    const frameLength = prefix.buf.readUInt32LE(0);
    if (frameLength < RECORD_HEADER_SIZE + TRAILER_SIZE || frameLength > MAX_FRAME_LENGTH) {
      report.malformed.push({
        sequence,
        code: REASON.FRAME_LENGTH_MISMATCH,
        message: `implausible frameLength ${frameLength}`,
      });
      break; // cannot resynchronize a length-framed stream
    }

    const bodyResult = await readExact(stream, frameLength);
    report.receivedBytes += bodyResult.buf.length;
    sequence += 1;

    if (bodyResult.eof || bodyResult.buf.length < frameLength) {
      // Outer frame never completed: if its header is present we can still
      // record the version as corrupt (upload interrupted mid-record).
      const partial = bodyResult.buf;
      const vid = peekVersionId(partial);
      if (vid !== undefined && !committed.has(vid)) {
        const h = partial.length >= RECORD_HEADER_SIZE ? safeHeader(partial) : null;
        const meta = await markCorrupt(ctx, h, REASON.RECORD_TRUNCATED,
          `record frame ended mid-stream (${partial.length}/${frameLength} body bytes received)`,
          { verifyMs: 0 });
        report.records.push(toSummary(meta));
      } else {
        report.malformed.push({
          sequence,
          code: REASON.RECORD_TRUNCATED,
          message: 'record frame truncated by end of stream',
          bytes: partial.length,
          versionId: vid,
        });
      }
      break;
    }

    const outcome = await processRecord(ctx, bodyResult.buf, frameLength);
    if ('malformed' in outcome) {
      report.malformed.push({ ...outcome.malformed, sequence });
    } else {
      report.records.push(toSummary(outcome.meta));
    }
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
  return report;
}

function safeHeader(body: Buffer): RecordHeaderFields | null {
  try {
    return parseRecordHeader(body.subarray(0, RECORD_HEADER_SIZE));
  } catch {
    return null;
  }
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
