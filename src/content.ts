/**
 * Version restoration as a file-backed layout.
 *
 * A readable version is reconstructed by loading its persisted ops descriptors
 * and those of every ancestor, then replaying them onto a root layout that
 * points at the FULL blob. No content bytes are read for this step: the
 * layout is pure segment arithmetic, so the 256 MiB root is never materialised
 * to answer a small range request or to validate a delta.
 *
 * Reads stream the relevant spans straight from disk; verification CRCs the
 * spans in bounded chunks.
 */
import fs from 'node:fs/promises';
import { crc32 } from './crc';
import {
  FormatError,
  REASON,
  RECORD_TYPE_DELTA,
  RECORD_TYPE_FULL,
} from './format';
import { ContentLayout, fullSource, opsSource, type OpDescriptor } from './layout';
import { decodeOpsInMemory } from './delta';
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

export interface RestoredVersion {
  meta: VersionMeta;
  layout: ContentLayout;
}

/** Map a layout source key to its on-disk blob path. */
export function sourcePath(store: Store, archiveId: string, source: string): string {
  const [kind, idText] = source.split(':');
  const versionId = Number(idText);
  if (kind === 'full' || kind === 'ops') return store.blobPath(archiveId, versionId);
  throw new Error(`unknown content source '${source}'`);
}

/** Rebuild the ordered ancestor chain [target, parent, ..., root]. */
async function ancestorChain(store: Store, archiveId: string, target: VersionMeta): Promise<VersionMeta[]> {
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
    if (parent.status !== 'readable') throw new VersionUnreadableError(parent);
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
  return chain;
}

/** Ops descriptors for a readable delta (persisted; falls back to the blob). */
async function loadOps(store: Store, archiveId: string, meta: VersionMeta): Promise<OpDescriptor[]> {
  if (meta.ops) return meta.ops;
  // Older metadata without embedded descriptors: the readable delta blob is
  // stored as its *inflated* ops stream, so it can be decoded directly.
  const raw = await fs.readFile(store.blobPath(archiveId, meta.versionId));
  return decodeOpsInMemory(raw);
}

/** Load a readable version's file-backed layout. */
export async function restoreVersion(store: Store, archiveId: string, versionId: number): Promise<RestoredVersion> {
  const meta = await store.getVersionMeta(archiveId, versionId);
  if (!meta) throw new VersionNotFoundError(archiveId, versionId);
  if (meta.status !== 'readable') throw new VersionUnreadableError(meta);
  return { meta, layout: await restoreLayout(store, archiveId, meta) };
}

/** Build the file-backed layout for an already-loaded readable target. */
export async function restoreLayout(store: Store, archiveId: string, target: VersionMeta): Promise<ContentLayout> {
  const chain = await ancestorChain(store, archiveId, target);
  const root = chain[chain.length - 1];
  if (!root.blob && root.status !== 'readable') throw new Error(`root ${root.versionId} unreadable`);
  const layout = ContentLayout.fromRoot(root.versionId, root.restoredSize);
  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    const ops = await loadOps(store, archiveId, delta);
    layout.applyOps(ops, delta.versionId);
  }
  if (target.recordType !== RECORD_TYPE_DELTA && target.recordType !== RECORD_TYPE_FULL) {
    throw new Error(`version ${target.versionId} has unsupported recordType ${target.recordType}`);
  }
  if (layout.size !== target.restoredSize) {
    throw new Error(`restored size ${layout.size} != declared ${target.restoredSize} for v${target.versionId}`);
  }
  return layout;
}

/**
 * CRC-32 of the whole restored content, reading the layout's spans from disk
 * in bounded chunks. Peak memory is one chunk, independent of content size.
 */
export async function crcLayout(
  store: Store,
  archiveId: string,
  layout: ContentLayout,
  chunkBytes = 4 * 1024 * 1024,
  resolve?: (source: string) => string,
): Promise<number> {
  let crc = 0;
  for (const seg of layout.segs) {
    const file = resolve ? resolve(seg.source) : sourcePath(store, archiveId, seg.source);
    const fh = await fs.open(file, 'r');
    try {
      let pos = seg.offset;
      let remaining = seg.len;
      while (remaining > 0) {
        const take = Math.min(remaining, chunkBytes);
        const { buffer } = await fh.read(Buffer.allocUnsafe(take), 0, take, pos);
        if (buffer.length < take) {
          throw new FormatError(REASON.CONTENT_CRC_MISMATCH, `short read from ${seg.source} (${buffer.length}/${take})`);
        }
        crc = crc32(buffer, crc);
        pos += take;
        remaining -= take;
      }
    } finally {
      await fh.close();
    }
  }
  return crc >>> 0;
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

export { fullSource, opsSource };
