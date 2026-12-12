/**
 * Version restoration: walk the parent chain to the FULL root, decode each
 * delta's operation stream and apply it onto the segmented root content.
 *
 * The same code path is used by ingestion verification and HTTP reads, so a
 * version that passed ingestion is restored identically on later requests and
 * after a restart (everything needed lives in Store files).
 *
 * A RAW FULL root is never decompressed or copied: its single segment points
 * at a byte range of the verified blob file and reads happen on demand through
 * a pooled file handle, keeping a 256 MiB root out of resident memory.
 */
import { SegmentedContent, decodeOps, type FileRangeReader } from './delta';
import { decompressPayload, REASON, RECORD_TYPE_DELTA, RECORD_TYPE_FULL } from './format';
import type { Store, VersionMeta } from './store';
import type { RestoreBackend } from './verify';

export class VersionUnreadableError extends Error {
  constructor(
    public readonly meta: VersionMeta,
    message?: string,
  ) {
    super(message ?? `version ${meta.versionId} is ${meta.status}${meta.reason ? `: ${meta.reason}` : ''}`);
    this.name = 'VersionUnreadableError';
  }
}

export class VersionNotFoundError extends Error {
  constructor(public readonly archiveId: string, public readonly versionId: number) {
    super(`archive ${archiveId} version ${versionId} not found`);
    this.name = 'VersionNotFoundError';
  }
}

/**
 * RestoreBackend over a Store + archive id. File segment ids are absolute blob
 * paths produced by Store.blobFileId; small (cached) blobs and large blobs are
 * both reachable through the store's handle pool.
 */
export class StoreRestoreBackend implements RestoreBackend {
  constructor(
    private readonly store: Store,
    private readonly archiveId: string,
  ) {}

  async getVersion(versionId: number): Promise<VersionMeta | null> {
    return this.store.getVersionMeta(this.archiveId, versionId);
  }

  async openReader(fileId: string): Promise<FileRangeReader> {
    // fileId is an absolute blob path; map back to version id via the store.
    const versionId = Number(fileId.split('/').pop()?.replace(/\.bin$/, ''));
    if (!Number.isSafeInteger(versionId) || versionId <= 0) {
      throw new Error(`cannot resolve blob file id ${fileId}`);
    }
    return this.store.openBlob(this.archiveId, versionId);
  }

  async restore(meta: VersionMeta): Promise<{ content: SegmentedContent; reader: FileRangeReader | null }> {
    return restoreChain(this.store, this.archiveId, meta);
  }
}

/** Load a readable version's fully restored segmented content. */
export async function restoreVersion(
  store: Store,
  archiveId: string,
  versionId: number,
): Promise<{ meta: VersionMeta; content: SegmentedContent; reader: FileRangeReader | null }> {
  const meta = await store.getVersionMeta(archiveId, versionId);
  if (!meta) throw new VersionNotFoundError(archiveId, versionId);
  if (meta.status !== 'readable') throw new VersionUnreadableError(meta);
  const restored = await restoreChain(store, archiveId, meta);
  return { meta, ...restored };
}

/**
 * Restore from an already-loaded target meta. Chain order is
 * [target, parent, ..., fullRoot]; we apply root-most delta first.
 */
export async function restoreChain(
  store: Store,
  archiveId: string,
  target: VersionMeta,
): Promise<{ content: SegmentedContent; reader: FileRangeReader | null }> {
  const chain: VersionMeta[] = [target];
  let current = target;
  const guard = new Set<number>([target.versionId]);
  for (let hops = 0; hops < 100000; hops += 1) {
    if (current.recordType === RECORD_TYPE_FULL || current.parentId === 0) break;
    const parent = await store.getVersionMeta(archiveId, current.parentId);
    if (!parent) {
      throw new VersionUnreadableError(
        { ...current, status: 'corrupt', reason: REASON.PARENT_NOT_FOUND },
        `parent version ${current.parentId} of ${current.versionId} is missing`,
      );
    }
    if (parent.status !== 'readable') {
      throw new VersionUnreadableError(parent);
    }
    if (guard.has(parent.versionId)) {
      throw new VersionUnreadableError(
        { ...current, status: 'corrupt', reason: 'PARENT_CHAIN_CYCLE' },
        `parent chain cycle at version ${parent.versionId}`,
      );
    }
    guard.add(parent.versionId);
    chain.push(parent);
    current = parent;
  }
  if (current.recordType !== RECORD_TYPE_FULL && current.parentId !== 0) {
    throw new VersionUnreadableError(current, 'parent chain too deep');
  }

  const root = chain[chain.length - 1];
  if (!root.blob) throw new Error(`readable root ${root.versionId} has no blob`);
  const rootHandle = await store.openBlob(archiveId, root.versionId);
  const fileId = store.blobFileId(archiveId, root.versionId);
  let content: SegmentedContent;
  let reader: FileRangeReader | null = rootHandle;

  if (root.codec === 0 /* RAW */) {
    // Zero-copy root: a single file-backed segment over the whole blob.
    content = SegmentedContent.fromFileRange(fileId, 0, rootHandle.size);
  } else {
    // Compressed roots are small in every supported profile (large FULLs are
    // stored RAW); inflate once into memory segments.
    const rootPayload = await rootHandle.read(0, rootHandle.size);
    const rootBytes = decompressPayload(rootPayload, root.codec);
    content = SegmentedContent.fromBuffer(rootBytes);
    reader = null;
  }

  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    if (!delta.blob) throw new Error(`readable delta ${delta.versionId} has no blob`);
    const handle = await store.openBlob(archiveId, delta.versionId);
    const payload = await handle.read(0, handle.size);
    const opsBytes = decompressPayload(payload, delta.codec);
    const ops = decodeOps(opsBytes);
    content.applyOps(ops);
  }
  if (content.size !== target.restoredSize) {
    throw new Error(`restored size ${content.size} != declared ${target.restoredSize} for v${target.versionId}`);
  }
  // If the whole chain was memory-resident, no file reader is required.
  if (content.isMemoryResident()) reader = null;
  return { content, reader };
}

/**
 * Resolve the effective unreadable ancestor for a blocked meta, walking
 * blocked links to the root cause (a corrupt record).
 */
export async function resolveBlockedRootCause(
  store: Store,
  archiveId: string,
  meta: VersionMeta,
): Promise<{ versionId: number; reason: string; status: string } | null> {
  if (meta.status === 'corrupt') return { versionId: meta.versionId, reason: meta.reason ?? 'CORRUPT', status: 'corrupt' };
  if (meta.status !== 'blocked') return null;
  let cursor: VersionMeta = meta;
  const seen = new Set<number>();
  for (let i = 0; i < 100000; i += 1) {
    const ref = cursor.blockedBy?.versionId ?? cursor.parentId;
    if (!ref || seen.has(ref)) {
      const b = cursor.blockedBy;
      return b ? { versionId: b.versionId, reason: b.reason, status: 'blocked' } : null;
    }
    seen.add(ref);
    const ancestor = await store.getVersionMeta(archiveId, ref);
    if (!ancestor) return { versionId: ref, reason: REASON.PARENT_NOT_FOUND, status: 'corrupt' };
    if (ancestor.status === 'corrupt') {
      return { versionId: ancestor.versionId, reason: ancestor.reason ?? 'CORRUPT', status: 'corrupt' };
    }
    if (ancestor.status === 'blocked') {
      cursor = ancestor;
      continue;
    }
    return null;
  }
  const ref0 = cursor.blockedBy;
  return ref0 ? { versionId: ref0.versionId, reason: ref0.reason, status: 'blocked' } : null;
}

export { RECORD_TYPE_FULL, RECORD_TYPE_DELTA };
