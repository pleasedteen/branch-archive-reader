/**
 * Version restoration: walk the parent chain to the FULL root, decode each
 * delta's operation stream and apply it onto the segmented root content.
 *
 * Restore is *instance-pinned*: every verified record is an immutable instance
 * and a delta records the exact parent instance it was verified against. A
 * later re-upload of that version id therefore cannot change the bytes an
 * existing branch reads (or the ETag it was served under).
 *
 * The same code path is used by ingestion verification and HTTP reads, so a
 * version that passed ingestion is restored identically on later requests and
 * after a restart (everything needed lives in Store files).
 */
import { SegmentedContent } from './delta';
import { decodeOps } from './delta';
import { decompressPayload, REASON, RECORD_TYPE_DELTA, RECORD_TYPE_FULL } from './format';
import type { Store, VersionMeta } from './store';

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

export async function loadVerifiedPayload(store: Store, archiveId: string, inst: VersionMeta): Promise<Buffer> {
  if (inst.blobId) return store.readBlob(archiveId, inst.blobId);
  if (inst.blob) return store.readLegacyBlob(archiveId, inst.blob);
  throw new Error(`readable version ${inst.versionId} (${inst.instanceId ?? 'legacy'}) has no payload reference`);
}

/** Load a readable version's fully restored segmented content. */
export async function restoreVersion(store: Store, archiveId: string, versionId: number): Promise<{
  meta: VersionMeta;
  content: SegmentedContent;
}> {
  const pointer = await store.getVersionMeta(archiveId, versionId);
  if (!pointer) throw new VersionNotFoundError(archiveId, versionId);
  if (pointer.status !== 'readable') throw new VersionUnreadableError(pointer);
  if (!pointer.instanceId) {
    // Legacy record from before instance pinning.
    const content = await restoreChain(store, archiveId, pointer);
    return { meta: pointer, content };
  }
  const meta = await store.getInstanceMeta(archiveId, pointer.instanceId);
  if (!meta) throw new VersionNotFoundError(archiveId, versionId);
  const content = await restoreChain(store, archiveId, meta);
  return { meta, content };
}

/**
 * Restore from an already-loaded target or parent meta. Chain order is
 * [target, parent, ..., fullRoot]; we apply root-most delta first.
 *
 * The target is first resolved to its immutable instance, then each parent is
 * resolved through the child's pinned `parentInstanceId` (falling back to the
 * version id's current pointer for legacy records written before instances).
 */
export async function restoreChain(store: Store, archiveId: string, target: VersionMeta): Promise<SegmentedContent> {
  let start = target;
  if (target.instanceId) {
    const inst = await store.getInstanceMeta(archiveId, target.instanceId);
    if (inst) start = inst;
  }
  const chain: VersionMeta[] = [start];
  let current = start;
  const guard = new Set<number>([start.versionId]);
  for (let hops = 0; hops < 100000; hops += 1) {
    if (current.recordType === RECORD_TYPE_FULL || current.parentId === 0) break;
    const parent = await resolveParentInstance(store, archiveId, current);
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
  const rootPayload = await loadVerifiedPayload(store, archiveId, root);
  const rootContent = decompressPayload(rootPayload, root.codec);
  const content = SegmentedContent.fromBuffer(rootContent);

  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    const payload = await loadVerifiedPayload(store, archiveId, delta);
    const opsBytes = decompressPayload(payload, delta.codec);
    const ops = decodeOps(opsBytes);
    content.applyOps(ops);
  }
  if (content.size !== target.restoredSize) {
    throw new Error(`restored size ${content.size} != declared ${target.restoredSize} for v${target.versionId}`);
  }
  return content;
}

/**
 * Resolve the parent instance a delta was verified against. Prefers the
 * pinned `parentInstanceId`; falls back to the parent version id's current
 * pointer for legacy records.
 */
export async function resolveParentInstance(
  store: Store,
  archiveId: string,
  child: VersionMeta,
): Promise<VersionMeta | null> {
  if (child.parentInstanceId) {
    const pinned = await store.getInstanceMeta(archiveId, child.parentInstanceId);
    if (pinned) return pinned;
  }
  return store.getVersionMeta(archiveId, child.parentId);
}

/**
 * Resolve the effective unreadable ancestor for a blocked meta, walking
 * pinned blockedBy links to the root cause (a corrupt record instance).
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
    // Follow the pinned instance of the blocked parent when available so a
    // later re-upload of that version id cannot rewrite this branch's history.
    let ancestor: VersionMeta | null = null;
    const pinnedId = cursor.blockedBy?.instanceId;
    if (pinnedId) ancestor = await store.getInstanceMeta(archiveId, pinnedId);
    if (!ancestor) ancestor = await store.getVersionMeta(archiveId, ref);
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
