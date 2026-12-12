/**
 * Streaming archive ingestion.
 *
 * The HTTP request byte stream is wrapped in a StreamByteSource and parsed by
 * the shared FrameReader, which is the exact same state machine used by the
 * offline `labarc inspect` tool. Verification runs through VerifyingSink:
 * records are fully checked (frame CRC -> payload CRC -> decompression ->
 * restored size -> content CRC -> delta parent chain) before their metadata is
 * atomically published, and damaged frames are classified identically on both
 * sides — including the MISSING_TRAILER_CHECKSUM vs RECORD_TRUNCATED
 * distinction and resynchronization to later, still-locatable records.
 *
 * Already committed versions stay visible while later records are still
 * streaming or fail; large payloads flow to blob files in fixed chunks, so the
 * service process never holds a 256 MiB record in memory.
 */
import type { Readable } from 'node:stream';
import {
  ARCHIVE_HEADER_FIXED_SIZE,
  REASON,
  parseArchiveHeaderFixed,
} from './format';
import { StreamByteSource } from './source';
import { FrameReader } from './scanner';
import { VerifyingSink } from './verify';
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

  // One bounded source owns the whole request stream: the archive header and
  // every frame are read through it, so two listeners never compete for the
  // same chunks (the previous standalone readExact did exactly that).
  const source = new StreamByteSource(stream);

  // ---- Archive header (fixed part + label) ----
  const fixed = await source.readExact(ARCHIVE_HEADER_FIXED_SIZE);
  report.receivedBytes += fixed.buf.length;
  if (fixed.eof || fixed.buf.length < ARCHIVE_HEADER_FIXED_SIZE) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive stream ended before fixed header' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    await source.close();
    return report;
  }
  let parsedHeader;
  try {
    parsedHeader = parseArchiveHeaderFixed(fixed.buf);
  } catch (err) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: (err as Error).message };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    await source.close();
    return report;
  }
  const labelResult = await source.readExact(parsedHeader.labelLength);
  report.receivedBytes += labelResult.buf.length;
  if (labelResult.eof || labelResult.buf.length < parsedHeader.labelLength) {
    report.fatal = { code: REASON.BAD_ARCHIVE_HEADER, message: 'archive label truncated' };
    report.summary = commitCounts();
    await store.upsertArchiveMeta(archiveId, { lastReport: report.summary });
    await source.close();
    return report;
  }
  const label = labelResult.buf.toString('utf8');
  await store.upsertArchiveMeta(archiveId, { label: input.label ?? label });

  // Seed the session view with versions already on disk (e.g. re-upload).
  const committed = new Map<number, VersionMeta>();
  for (const m of await store.listVersionMetas(archiveId)) committed.set(m.versionId, m);

  // ---- Records via the shared streaming scanner ----
  const reader = new FrameReader(source);
  const sink = new VerifyingSink({
    archiveId,
    store,
    committed,
    onOutcome: (meta) => {
      report.records.push(toSummary(meta));
    },
    onMalformed: (m) => {
      report.malformed.push(m);
      reader.stop();
    },
  });

  await reader.run(sink);
  report.receivedBytes += reader.bytesConsumed();
  await source.close();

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
