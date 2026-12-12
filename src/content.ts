/**
 * Version restoration: walk the parent chain to the FULL root, decode each
 * delta's operation stream and apply it onto the segmented root content.
 *
 * The same code path is used by ingestion verification and HTTP reads, so a
 * version that passed ingestion is restored identically on later requests and
 * after a restart (everything needed lives in Store files).
 *
 * Memory model: the FULL root is represented by a windowed FileBlobSource (or
 * a small in-memory source), never by a resident full-size buffer — even a
 * 256 MiB RAW root stays on disk and only the requested ranges / CRC windows
 * are read. DELTA payloads are small by construction and are decoded in
 * memory; their splices add only small segments that share the root source.
 */
import { SegmentedContent, BufferSegmentSource, decodeOps } from './delta';
import { decompressPayload, REASON, RECORD_TYPE_DELTA, RECORD_TYPE_FULL, CODEC_RAW } from './format';
import type { Store, VersionMeta } from './store';
import type { SegmentSource } from './delta';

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

/** Load a readable version's fully restored segmented content. */
export async function restoreVersion(store: Store, archiveId: string, versionId: number): Promise<{
  meta: VersionMeta;
  content: SegmentedContent;
}> {
  const meta = await store.getVersionMeta(archiveId, versionId);
  if (!meta) throw new VersionNotFoundError(archiveId, versionId);
  if (meta.status !== 'readable') throw new VersionUnreadableError(meta);
  const content = await restoreChain(store, archiveId, meta);
  return { meta, content };
}

/**
 * Open a readable version's payload as a SegmentSource. Large blobs use the
 * pooled descriptor + windowed reads; small blobs are served from the Store's
 * memory LRU after codec handling.
 */
async function payloadSource(store: Store, archiveId: string, meta: VersionMeta): Promise<SegmentSource> {
  const size = meta.payloadLength;
  if (meta.codec === CODEC_RAW) {
    if (size <= 1 * 1024 * 1024) {
      const buf = await store.readBlob(archiveId, meta.versionId);
      return new BufferSegmentSource(buf);
    }
    const handle = await store.openBlobSource(archiveId, meta.versionId, size);
    // Adapt the windowed handle to the SegmentSource contract.
    return {
      read: (start: number, length: number) => handle.readWindow(start, length),
      crc32: (start: number, length: number) => handle.crcWindow(start, length),
      writeRange: async (writable, start, length) => {
        const windowSize = 256 * 1024;
        let remaining = length;
        let offset = start;
        while (remaining > 0) {
          const n = Math.min(windowSize, remaining);
          const chunk = await handle.readWindow(offset, n);
          if (chunk.length === 0) throw new Error('unexpected EOF in blob range');
          if (!writable.write(chunk)) {
            await new Promise<void>((resolve) => writable.once('drain', () => resolve()));
          }
          offset += chunk.length;
          remaining -= chunk.length;
        }
      },
    };
  }
  // Compressed payloads in this deployment are small (deltas / compact FULLs);
  // inflate them once into a memory source.
  const payload = await store.readBlob(archiveId, meta.versionId);
  const decoded = decompressPayload(payload, meta.codec);
  return new BufferSegmentSource(decoded);
}

/**
 * Restore from an already-loaded target meta. Chain order is
 * [target, parent, ..., fullRoot]; we apply root-most delta first.
 */
export async function restoreChain(store: Store, archiveId: string, target: VersionMeta): Promise<SegmentedContent> {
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
  const rootSrc = await payloadSource(store, archiveId, root);
  const content = SegmentedContent.fromSource(rootSrc, root.restoredSize);

  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    if (!delta.blob) throw new Error(`readable delta ${delta.versionId} has no blob`);
    const payload = await store.readBlob(archiveId, delta.versionId);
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
