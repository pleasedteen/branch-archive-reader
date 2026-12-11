/**
 * Version restoration entry point for HTTP reads.
 *
 * The actual chain walk + segmented (buffer- or file-backed) model lives in
 * `segments.ts` so large inserts stream from spool files with bounded RSS.
 * This module keeps the read-version lookup and the blocked-root-cause
 * resolution used by the HTTP API.
 */
import { buildRestoredModel, type SegmentModel } from './segments';
import { VersionUnreadableError, VersionNotFoundError } from './errors';
import type { Store, VersionMeta } from './store';

export { VersionUnreadableError, VersionNotFoundError };

/** Load a readable version's restored segmented content (memory-bounded). */
export async function restoreVersion(store: Store, archiveId: string, versionId: number): Promise<{
  meta: VersionMeta;
  content: SegmentModel;
}> {
  const meta = await store.getVersionMeta(archiveId, versionId);
  if (!meta) throw new VersionNotFoundError(archiveId, versionId);
  if (meta.status !== 'readable') throw new VersionUnreadableError(meta);
  const content = await buildRestoredModel(store, archiveId, meta);
  return { meta, content };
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
    if (!ancestor) return { versionId: ref, reason: 'PARENT_NOT_FOUND', status: 'corrupt' };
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
