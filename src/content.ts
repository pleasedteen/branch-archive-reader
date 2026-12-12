/**
 * Version restoration: walk the parent chain to the FULL root, decode each
 * delta's operation stream and apply it onto the segmented root content.
 *
 * The same code path is used by ingestion verification and HTTP reads, so a
 * version that passed ingestion is restored identically on later requests and
 * after a restart (everything needed lives in Store files).
 */
import { SegmentedContent, StreamByteReader } from './delta';
import { decompressPayload, REASON, RECORD_TYPE_DELTA, RECORD_TYPE_FULL, CODEC_RAW, CODEC_DEFLATE_RAW, FormatError } from './format';
import { createStrictInflateRaw, pumpStrictInflate, assertExactInflateConsumption, classifyInflateError } from './inflate';
import { archiveSpillDir } from './spill';
import { Crc32Hasher } from './crc';
import type { Store, VersionMeta, BlobFile } from './store';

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
 * Apply one DELTA record's payload to an already-restored parent content,
 * streaming the decoded operation stream so a 192 MiB inserted scan never
 * exists on the heap at once. Large inserted bytes spill into tmp files owned
 * by `content`; DEFLATE payloads must consume their bytes exactly (a trailing
 * byte is COMPRESSED_TRAILING_BYTES).
 *
 * Returns the decoded-stream CRC and size so callers can verify against the
 * record header without keeping the decoded stream around.
 */
export async function applyDeltaPayloadStreamed(input: {
  payload: Buffer;
  codec: number;
  parentContent: SegmentedContent;
  tmpDir: string;
  label: string;
  maxDecodedBytes?: number;
}): Promise<{ opsCount: number; decodedBytes: number; decodedCrc: number; spilledBytes: number }> {
  const { payload, codec, parentContent, tmpDir, label } = input;
  const hasher = new Crc32Hasher();
  let reader: StreamByteReader;
  let inf: ReturnType<typeof createStrictInflateRaw> | null = null;
  let streamEnded = false;

  if (codec === CODEC_RAW) {
    const { PassThrough } = require('node:stream') as typeof import('node:stream');
    const passthrough = new PassThrough();
    passthrough.end(payload);
    reader = new StreamByteReader(passthrough);
  } else if (codec === CODEC_DEFLATE_RAW) {
    inf = createStrictInflateRaw();
    reader = new StreamByteReader(inf.engine, (err) => classifyInflateError(err));
  } else {
    throw new FormatError(REASON.CODEC_UNSUPPORTED, `unsupported codec ${codec}`);
  }

  try {
    if (inf) {
      // Drive inflate concurrently with the pull-based parser. Capture the
      // first inflate failure (classified onto the format reason taxonomy)
      // so it wins regardless of whether the parser or the pump sees it first.
      let inflateFailure: FormatError | null = null;
      const pumped = pumpStrictInflate(inf, [payload]).catch((err) => {
        inflateFailure = classifyInflateError(err);
      });
      let result: Awaited<ReturnType<typeof parentContent.applyOpsFromStream>>;
      try {
        result = await parentContent.applyOpsFromStream(reader, {
          tmpDir,
          label,
          maxDecodedBytes: input.maxDecodedBytes,
          onDecodedBytes: (chunk) => hasher.update(chunk),
        });
      } catch (err) {
        await pumped.catch(() => undefined);
        // A truncated/errored inflate usually surfaces here as a truncated ops
        // stream; prefer the classified inflate reason when available.
        throw inflateFailure ?? err;
      }
      await pumped;
      if (inflateFailure) throw inflateFailure;
      streamEnded = true;
      assertExactInflateConsumption(inf, payload.length);
      // Defense in depth: the decoded ops reader must also hold no surplus.
      const decodedTrailing = await reader.drainRemaining();
      if (decodedTrailing !== 0) {
        throw new FormatError(REASON.DELTA_OPS_MALFORMED,
          `${decodedTrailing} decoded byte(s) remain after the delta op stream`);
      }
      return {
        opsCount: result.opsCount,
        decodedBytes: result.decodedBytes,
        decodedCrc: hasher.digest() >>> 0,
        spilledBytes: result.spilledBytes,
      };
    }

    const result = await parentContent.applyOpsFromStream(reader, {
      tmpDir,
      label,
      maxDecodedBytes: input.maxDecodedBytes,
      onDecodedBytes: (chunk) => hasher.update(chunk),
    });
    streamEnded = true;
    // A RAW ops payload must likewise be consumed exactly.
    const trailing = await reader.drainRemaining();
    if (trailing !== 0) {
      throw new FormatError(REASON.DELTA_OPS_MALFORMED, `${trailing} trailing byte(s) remain after RAW delta ops stream`);
    }
    return {
      opsCount: result.opsCount,
      decodedBytes: result.decodedBytes,
      decodedCrc: hasher.digest() >>> 0,
      spilledBytes: result.spilledBytes,
    };
  } catch (err) {
    if (!streamEnded && inf) {
      // Ensure the inflate machinery is fully settled before surfaces close.
      inf.engine.resume();
    }
    throw err;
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

  let content: SegmentedContent;
  if (root.codec === CODEC_RAW) {
    // Large RAW roots (the 256 MiB storage-limit profile) stay file-backed:
    // no multi-hundred-MiB Buffer is ever allocated.
    const blob: BlobFile = await store.openBlobFile(archiveId, root.versionId);
    content = SegmentedContent.fromFile(blob, 0, root.restoredSize, () => blob.release());
  } else {
    // Compressed roots in the shipped profiles are small; one-shot inflate
    // keeps the common path simple.
    const rootPayload = await store.readBlob(archiveId, root.versionId);
    const rootContent = decompressPayload(rootPayload, root.codec);
    content = SegmentedContent.fromBuffer(rootContent);
  }

  const tmpDir = archiveSpillDir(store.rootDir, archiveId);
  for (let i = chain.length - 2; i >= 0; i -= 1) {
    const delta = chain[i];
    if (!delta.blob) throw new Error(`readable delta ${delta.versionId} has no blob`);
    const payload = await store.readBlob(archiveId, delta.versionId);
    await applyDeltaPayloadStreamed({
      payload,
      codec: delta.codec,
      parentContent: content,
      tmpDir,
      label: `restore-v${delta.versionId}`,
    });
  }
  if (content.size !== target.restoredSize) {
    await content.dispose();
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
