/**
 * Chunk-level diagnosis and repair orchestration for LABARC/2 chunked FULL
 * versions.
 *
 * Flow:
 *   1. GET .../versions/:vid/chunks reads the retained LCK1 blob from disk and
 *      runs the per-chunk diagnosis. A bad chunk flips the root version to
 *      `corrupt` (with the precise chunk reason/index) and reclassifies every
 *      descendant in the root's subtree as `blocked`; an otherwise-healthy
 *      root whose meta was stale is promoted and its subtree revalidated.
 *   2. PUT .../versions/:vid/chunks/:index uploads one replacement compressed
 *      chunk. The candidate must pass the directory's plaintext identity gates
 *      and the reassembled container must pass the record's restored-size and
 *      whole-content CRC before the blob is atomically replaced. Wrong pieces
 *      and repairs of healthy chunks are rejected without touching the blob.
 *   3. After a successful repair every blocked descendant is re-verified from
 *      its retained delta blob (payload CRC -> codec -> ops -> parent chain ->
 *      size/content CRC): good descendants return to `readable`, a descendant
 *      with its own independent damage is published `corrupt` with its own
 *      reason. Branches rooted at other FULL versions are never touched.
 *
 * All state is plain files; a service restart simply re-reads the published
 * metas and repaired blobs.
 */
import { crc32 } from './crc';
import { decodeOps } from './delta';
import { restoreChain, VersionUnreadableError } from './content';
import {
  CODEC_CHUNKED_DEFLATE,
  RECORD_TYPE_FULL,
  REASON,
  decompressPayload,
  FormatError,
} from './format';
import {
  diagnoseChunkedContainer,
  rebuildContainerWithReplacement,
  ChunkRepairRejected,
  type ChunkDiagnosis,
} from './chunked';
import type { Store, VersionMeta } from './store';

export class RepairHttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly extra: Record<string, unknown> = {},
  ) {
    super(message);
    this.name = 'RepairHttpError';
  }
}

export interface RevalidatedVersion {
  versionId: number;
  status: VersionMeta['status'];
  reason?: string;
}

export interface RepairOutcome {
  meta: VersionMeta;
  diagnosis: ChunkDiagnosis;
  rebuilt: {
    payloadLength: number;
    payloadCrc32: number;
    recordPayloadCrc32: number;
    matchesRecordPayload: boolean;
  };
  revalidated: RevalidatedVersion[];
}

async function requireChunkedRoot(
  store: Store,
  archiveId: string,
  versionId: number,
): Promise<{ meta: VersionMeta; blob: Buffer; diagnosis: ChunkDiagnosis }> {
  const meta = await store.getVersionMeta(archiveId, versionId);
  if (!meta) {
    throw new RepairHttpError(404, 'VERSION_NOT_FOUND',
      `archive ${archiveId} has no version ${versionId}`);
  }
  if (meta.recordType !== RECORD_TYPE_FULL || meta.codec !== CODEC_CHUNKED_DEFLATE) {
    throw new RepairHttpError(400, REASON.CHUNK_REPAIR_NOT_SUPPORTED,
      `version ${versionId} is not a CHUNKED_DEFLATE FULL record ` +
      `(recordType=${meta.recordType}, codec=${meta.codec})`);
  }
  let blob: Buffer;
  try {
    blob = await store.readBlobFromDisk(archiveId, versionId);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new RepairHttpError(409, REASON.BLOB_MISSING,
        `chunked root ${versionId} has no retained blob; chunk repair requires the stored container`,
        { archiveId, versionId });
    }
    throw err;
  }
  return { meta, blob, diagnosis: diagnoseChunkedContainer(blob) };
}

/** Return descendants of rootVersionId in breadth-first (topological) order. */
async function subtreeInOrder(store: Store, archiveId: string, rootVersionId: number): Promise<VersionMeta[]> {
  const metas = await store.listVersionMetas(archiveId);
  const children = new Map<number, VersionMeta[]>();
  for (const m of metas) {
    if (m.recordType === RECORD_TYPE_FULL || m.parentId === 0) continue;
    const arr = children.get(m.parentId) ?? [];
    arr.push(m);
    children.set(m.parentId, arr);
  }
  const ordered: VersionMeta[] = [];
  const queue: number[] = [rootVersionId];
  const seen = new Set<number>([rootVersionId]);
  while (queue.length > 0) {
    const parentId = queue.shift() as number;
    const kids = (children.get(parentId) ?? []).slice().sort((a, b) => a.versionId - b.versionId);
    for (const kid of kids) {
      if (seen.has(kid.versionId)) continue;
      seen.add(kid.versionId);
      ordered.push(kid);
      queue.push(kid.versionId);
    }
  }
  return ordered;
}

/**
 * Mark every currently-readable descendant of a damaged root as blocked.
 * Already-corrupt descendants keep their own classification; blocked ones keep
 * their existing chain links (root-cause resolution walks to the new root).
 * `blockedBy` follows the established convention: it names the direct parent
 * and that parent's persisted reason (the corrupt root's concrete chunk reason
 * for a direct child, PARENT_UNREADABLE for a child of another blocked node).
 */
async function markSubtreeBlocked(
  store: Store,
  archiveId: string,
  rootVersionId: number,
  rootReason: string,
): Promise<void> {
  const descendants = await subtreeInOrder(store, archiveId, rootVersionId);
  for (const meta of descendants) {
    if (meta.status !== 'readable') continue;
    const parent = await store.getVersionMeta(archiveId, meta.parentId);
    const parentReason = parent?.status === 'corrupt'
      ? (parent.reason ?? rootReason)
      : (parent?.reason ?? REASON.PARENT_UNREADABLE);
    const updated: VersionMeta = {
      ...meta,
      status: 'blocked',
      reason: REASON.PARENT_UNREADABLE,
      message: `cannot restore delta because ancestor version ${rootVersionId} is corrupt (${rootReason})`,
      blockedBy: { versionId: meta.parentId, reason: parentReason },
    };
    await store.putVersionMeta(updated);
  }
}

/** Re-verify one delta from its retained blob against the now-restored chain. */
async function revalidateDelta(store: Store, meta: VersionMeta): Promise<RevalidatedVersion> {
  const { archiveId, versionId } = meta;
  // Read from disk on purpose: revalidation is an integrity check and must not
  // be masked by a blob cached before out-of-band storage damage.
  let blob: Buffer;
  try {
    blob = await store.readBlobFromDisk(archiveId, versionId);
  } catch {
    const updated: VersionMeta = {
      ...meta,
      status: 'corrupt',
      reason: REASON.BLOB_MISSING,
      message: 'revalidation: retained delta blob is missing',
      blockedBy: undefined,
      lastRevalidatedAt: Date.now(),
    };
    await store.putVersionMeta(updated);
    return { versionId, status: 'corrupt', reason: REASON.BLOB_MISSING };
  }

  const fail = async (code: string, message: string): Promise<RevalidatedVersion> => {
    const updated: VersionMeta = {
      ...meta,
      status: 'corrupt',
      reason: code,
      message,
      blockedBy: undefined,
      lastRevalidatedAt: Date.now(),
    };
    await store.putVersionMeta(updated);
    return { versionId, status: 'corrupt', reason: code };
  };

  if ((crc32(blob) >>> 0) !== (meta.payloadCrc32 >>> 0)) {
    return fail(REASON.PAYLOAD_CRC_MISMATCH,
      `revalidation: retained delta blob CRC 0x${(crc32(blob) >>> 0).toString(16)} != record 0x${(meta.payloadCrc32 >>> 0).toString(16)} (own damage)`);
  }

  let decoded: Buffer;
  try {
    decoded = decompressPayload(blob, meta.codec);
  } catch (err) {
    const fe = err as FormatError;
    return fail(fe.code || REASON.COMPRESSION_FAILED, `revalidation: ${(err as Error).message}`);
  }

  let ops;
  try {
    ops = decodeOps(decoded);
  } catch (err) {
    const fe = err as FormatError;
    return fail(fe.code || REASON.DELTA_OPS_MALFORMED, `revalidation: ${(err as Error).message}`);
  }

  const parent = await store.getVersionMeta(archiveId, meta.parentId);
  if (!parent) {
    return fail(REASON.PARENT_NOT_FOUND, `revalidation: parent version ${meta.parentId} is absent`);
  }
  if (parent.status !== 'readable') {
    // The ancestor is still unavailable; leave this descendant blocked.
    return { versionId, status: 'blocked', reason: meta.reason ?? REASON.PARENT_UNREADABLE };
  }

  try {
    const candidate = await restoreChain(store, archiveId, parent);
    candidate.applyOps(ops);
    if (candidate.size !== meta.restoredSize) {
      return fail(REASON.RESTORED_SIZE_MISMATCH,
        `revalidation: restored ${candidate.size} bytes != declared ${meta.restoredSize}`);
    }
    const contentCrc = candidate.crc32() >>> 0;
    if (contentCrc !== (meta.contentCrc32 >>> 0)) {
      return fail(REASON.CONTENT_CRC_MISMATCH,
        `revalidation: content CRC 0x${contentCrc.toString(16)} != declared 0x${(meta.contentCrc32 >>> 0).toString(16)}`);
    }
  } catch (err) {
    if (err instanceof VersionUnreadableError) {
      return { versionId, status: 'blocked', reason: REASON.PARENT_UNREADABLE };
    }
    const fe = err as FormatError;
    return fail(fe.code || REASON.DELTA_APPLY_FAILED, `revalidation: ${(err as Error).message}`);
  }

  const updated: VersionMeta = {
    ...meta,
    status: 'readable',
    reason: undefined,
    message: undefined,
    blockedBy: undefined,
    opsCount: ops.length,
    lastRevalidatedAt: Date.now(),
  };
  await store.putVersionMeta(updated);
  return { versionId, status: 'readable' };
}

/** Re-run verification for every non-corrupt descendant of a repaired root. */
export async function revalidateSubtree(
  store: Store,
  archiveId: string,
  rootVersionId: number,
): Promise<RevalidatedVersion[]> {
  const descendants = await subtreeInOrder(store, archiveId, rootVersionId);
  const results: RevalidatedVersion[] = [];
  for (const meta of descendants) {
    if (meta.status === 'corrupt') {
      results.push({ versionId: meta.versionId, status: 'corrupt', reason: meta.reason });
      continue;
    }
    results.push(await revalidateDelta(store, meta));
  }
  return results;
}

/**
 * Diagnose a chunked root and reconcile persisted statuses. Returns the current
 * meta (possibly republished) and the raw diagnosis.
 */
export async function diagnoseVersionChunks(
  store: Store,
  archiveId: string,
  versionId: number,
): Promise<{ meta: VersionMeta; diagnosis: ChunkDiagnosis; revalidated?: RevalidatedVersion[] }> {
  const { meta, diagnosis } = await requireChunkedRoot(store, archiveId, versionId);
  const chunkedSummary = {
    format: 'LABARC/2-CHUNKED' as const,
    chunkPlainSize: diagnosis.chunkPlainSize,
    chunkCount: diagnosis.chunkCount,
  };

  if (!diagnosis.containerValid || !diagnosis.ok) {
    const firstIndex = diagnosis.firstBadIndex;
    const first = firstIndex !== null ? diagnosis.chunks[firstIndex] : undefined;
    const reason = diagnosis.containerError?.code ?? first?.reason ?? REASON.CHUNK_DATA_TRUNCATED;
    const message = !diagnosis.containerValid
      ? `chunk container unreadable: ${diagnosis.containerError?.message ?? 'invalid directory'}`
      : `chunk ${first?.index ?? firstIndex} of ${diagnosis.chunkCount} state=${first?.state} ` +
        `reason=${first?.reason}${first?.detail ? ` (${first.detail})` : ''}; badIndexes=[${diagnosis.badIndexes.join(',')}]`;
    const updated: VersionMeta = {
      ...meta,
      status: 'corrupt',
      reason,
      message,
      chunked: {
        ...chunkedSummary,
        firstBadIndex: firstIndex,
        badIndexes: diagnosis.badIndexes,
      },
    };
    await store.putVersionMeta(updated);
    await markSubtreeBlocked(store, archiveId, versionId, reason);
    return { meta: updated, diagnosis };
  }

  // Container fully healthy. If the published root was not readable (e.g. the
  // blob was repaired out-of-band or a previous repair state is stale), run
  // the record-level gates and promote + revalidate the subtree.
  if (meta.status !== 'readable') {
    if (diagnosis.restoredSize !== meta.restoredSize) {
      throw new RepairHttpError(409, REASON.RESTORED_SIZE_MISMATCH,
        `healthy chunks restore ${diagnosis.restoredSize} bytes but version declares ${meta.restoredSize}`);
    }
    if ((diagnosis.contentCrc32 >>> 0) !== (meta.contentCrc32 >>> 0)) {
      throw new RepairHttpError(409, REASON.CONTENT_CRC_MISMATCH,
        `healthy chunks produce content CRC 0x${(diagnosis.contentCrc32 >>> 0).toString(16)} ` +
        `but record declares 0x${(meta.contentCrc32 >>> 0).toString(16)}`);
    }
    const promoted: VersionMeta = {
      ...meta,
      status: 'readable',
      reason: undefined,
      message: undefined,
      blockedBy: undefined,
      chunked: { ...chunkedSummary, firstBadIndex: null, badIndexes: [] },
    };
    await store.putVersionMeta(promoted);
    const revalidated = await revalidateSubtree(store, archiveId, versionId);
    return { meta: promoted, diagnosis, revalidated };
  }

  if (!meta.chunked) {
    const refreshed: VersionMeta = {
      ...meta,
      chunked: { ...chunkedSummary, firstBadIndex: null, badIndexes: [] },
    };
    await store.putVersionMeta(refreshed);
    return { meta: refreshed, diagnosis };
  }
  return { meta, diagnosis };
}

/** Validate and apply a single-chunk repair, then revalidate the subtree. */
export async function repairChunk(
  store: Store,
  archiveId: string,
  versionId: number,
  index: number,
  candidate: Buffer,
): Promise<RepairOutcome> {
  const { meta, blob, diagnosis } = await requireChunkedRoot(store, archiveId, versionId);
  if (!Number.isSafeInteger(index) || index < 0) {
    throw new RepairHttpError(400, REASON.CHUNK_INDEX_OUT_OF_RANGE, `chunk index must be a non-negative integer`,
      { index });
  }
  if (index >= diagnosis.chunkCount) {
    throw new RepairHttpError(400, REASON.CHUNK_INDEX_OUT_OF_RANGE,
      `chunk index ${index} out of range (chunkCount=${diagnosis.chunkCount})`,
      { index, chunkCount: diagnosis.chunkCount });
  }
  const target = diagnosis.chunks[index];
  if (target && target.state === 'ok') {
    // Refuse to "repair" a chunk that already verifies: a wrong-index piece
    // can never be accepted as a repair of the diagnosed damage.
    throw new RepairHttpError(409, REASON.CHUNK_NOT_DAMAGED,
      `chunk ${index} currently verifies (state=ok); only a diagnosed bad chunk may be repaired`,
      { index, state: target.state, diagnosedBadIndexes: diagnosis.badIndexes });
  }

  let rebuilt: Buffer;
  let after: ChunkDiagnosis;
  try {
    const result = rebuildContainerWithReplacement(blob, index, candidate);
    rebuilt = result.container;
    after = result.diagnosis;
  } catch (err) {
    if (err instanceof ChunkRepairRejected) {
      throw new RepairHttpError(409, err.code, err.message, err.details);
    }
    throw err;
  }

  if (after.restoredSize !== meta.restoredSize) {
    throw new RepairHttpError(409, REASON.RESTORED_SIZE_MISMATCH,
      `repaired container restores ${after.restoredSize} bytes != declared ${meta.restoredSize}`);
  }
  if ((after.contentCrc32 >>> 0) !== (meta.contentCrc32 >>> 0)) {
    throw new RepairHttpError(409, REASON.CONTENT_CRC_MISMATCH,
      `repaired content CRC 0x${(after.contentCrc32 >>> 0).toString(16)} != declared ` +
      `0x${(meta.contentCrc32 >>> 0).toString(16)}; repair rejected, blob unchanged`);
  }

  const rebuiltCrc = crc32(rebuilt) >>> 0;
  const recordPayloadCrc = meta.payloadCrc32 >>> 0;
  const matchesRecordPayload = rebuilt.length === meta.payloadLength && rebuiltCrc === recordPayloadCrc;

  // Atomic tmp+rename publish; writeBlob also refreshes the LRU cache.
  await store.writeBlob(archiveId, versionId, rebuilt);

  const repairedMeta: VersionMeta = {
    ...meta,
    status: 'readable',
    reason: undefined,
    message: undefined,
    blockedBy: undefined,
    chunked: {
      format: 'LABARC/2-CHUNKED',
      chunkPlainSize: after.chunkPlainSize,
      chunkCount: after.chunkCount,
      firstBadIndex: null,
      badIndexes: [],
    },
    chunkRepair: {
      chunkIndex: index,
      repairedAt: Date.now(),
      candidateCompressedLength: candidate.length,
      candidateCompressedCrc32: crc32(candidate) >>> 0,
      rebuiltPayloadCrc32: rebuiltCrc,
      recordPayloadCrc32: recordPayloadCrc,
      matchesRecordPayload,
    },
  };
  await store.putVersionMeta(repairedMeta);

  const revalidated = await revalidateSubtree(store, archiveId, versionId);
  return {
    meta: repairedMeta,
    diagnosis: after,
    rebuilt: {
      payloadLength: rebuilt.length,
      payloadCrc32: rebuiltCrc,
      recordPayloadCrc32: recordPayloadCrc,
      matchesRecordPayload,
    },
    revalidated,
  };
}

/** Parse a chunk index path segment (shared by the HTTP route). */
export function parseChunkIndexSegment(segment: string): number | null {
  if (!/^\d+$/.test(segment)) return null;
  const n = Number(segment);
  return Number.isSafeInteger(n) && n >= 0 ? n : null;
}
