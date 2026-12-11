/**
 * On-disk persistence for one archive root.
 *
 *   <dataDir>/archives/<archiveId>/
 *     archive.json                 archive-level metadata
 *     versions/<versionId>.json    per-version status + verification result
 *     blobs/<versionId>.bin        verified framed payload (codec bytes)
 *     tmp/                         temporary files (always cleaned)
 *
 * Version JSON files are published with temp-file + rename so a reader never
 * observes a half-written record. All state is plain files; a service restart
 * simply re-reads them.
 */
import fs from 'node:fs/promises';
import fssync from 'node:fs';
import path from 'node:path';
import type { RecordStatus, ReasonCode } from './format';

export interface BlockedBy {
  versionId: number;
  reason: ReasonCode | string;
}

export interface ChunkedMetaInfo {
  format: 'LABARC/2-CHUNKED';
  chunkPlainSize: number;
  chunkCount: number;
  /** Index of the first bad chunk observed by the latest diagnosis, if any. */
  firstBadIndex?: number | null;
  badIndexes?: number[];
}

export interface ChunkRepairAudit {
  chunkIndex: number;
  repairedAt: number;
  candidateCompressedLength: number;
  candidateCompressedCrc32: number;
  /** CRC-32 of the rebuilt container payload after repair. */
  rebuiltPayloadCrc32: number;
  /** CRC-32 of the originally uploaded record payload (header payloadCrc32). */
  recordPayloadCrc32: number;
  /** True when the rebuilt container is byte-identical to the original upload. */
  matchesRecordPayload: boolean;
}

export interface VersionMeta {
  archiveId: string;
  versionId: number;
  recordType: number;
  parentId: number;
  restoredSize: number;
  codec: number;
  payloadLength: number;
  payloadCrc32: number;
  contentCrc32: number;
  status: RecordStatus;
  /** Machine-readable failure code when status !== 'readable'. */
  reason?: ReasonCode | string;
  /** Human-readable detail. */
  message?: string;
  /** For status 'blocked': the nearest unreadable ancestor. */
  blockedBy?: BlockedBy;
  opsCount?: number;
  /** Relative blob path inside the archive dir when readable. */
  blob?: string;
  createdAt: number;
  /** Wall-clock milliseconds spent verifying this record. */
  verifyMs?: number;
  /** Present for codec = CHUNKED_DEFLATE FULL versions. */
  chunked?: ChunkedMetaInfo;
  /** Audit record of the latest successful single-chunk repair. */
  chunkRepair?: ChunkRepairAudit;
  /** Wall-clock ms of the latest descendant revalidation pass. */
  lastRevalidatedAt?: number;
}

export interface ArchiveMeta {
  id: string;
  label?: string;
  createdAt: number;
  updatedAt: number;
  uploads: number;
  lastUploadAt?: number;
  lastReport?: IngestSummary;
}

export interface IngestSummary {
  receivedBytes: number;
  recordCount: number;
  readable: number;
  corrupt: number;
  blocked: number;
  malformed: number;
  finishedAt: number;
}

export interface FileEntry {
  path: string;
  size: number;
}

export interface StorageStats {
  archiveId: string;
  dir: string;
  /** Sum of stat.size (logical length) of every retained file, bytes. */
  logicalBytes: number;
  fileCount: number;
  files: FileEntry[];
}

const JSON_SUFFIX = '.json';

export class Store {
  readonly rootDir: string;
  private readonly blobCache = new Map<string, { buf: Buffer; size: number }>();
  private cachedBytes = 0;
  private readonly maxCacheBytes: number;

  constructor(rootDir: string, maxCacheBytes = 512 * 1024 * 1024) {
    this.rootDir = path.resolve(rootDir);
    this.maxCacheBytes = maxCacheBytes;
  }

  archiveDir(archiveId: string): string {
    return path.join(this.rootDir, 'archives', archiveId);
  }

  private versionsDir(archiveId: string): string {
    return path.join(this.archiveDir(archiveId), 'versions');
  }

  private blobsDir(archiveId: string): string {
    return path.join(this.archiveDir(archiveId), 'blobs');
  }

  private tmpDir(archiveId: string): string {
    return path.join(this.archiveDir(archiveId), 'tmp');
  }

  archiveMetaPath(archiveId: string): string {
    return path.join(this.archiveDir(archiveId), 'archive.json');
  }

  versionMetaPath(archiveId: string, versionId: number): string {
    return path.join(this.versionsDir(archiveId), `${versionId}${JSON_SUFFIX}`);
  }

  blobPath(archiveId: string, versionId: number): string {
    return path.join(this.blobsDir(archiveId), `${versionId}.bin`);
  }

  async ensureLayout(archiveId: string): Promise<void> {
    await fs.mkdir(this.versionsDir(archiveId), { recursive: true });
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    await fs.mkdir(this.tmpDir(archiveId), { recursive: true });
  }

  async readArchiveMeta(archiveId: string): Promise<ArchiveMeta | null> {
    try {
      const raw = await fs.readFile(this.archiveMetaPath(archiveId), 'utf8');
      return JSON.parse(raw) as ArchiveMeta;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
  }

  async upsertArchiveMeta(archiveId: string, patch: Partial<ArchiveMeta>): Promise<ArchiveMeta> {
    const now = Date.now();
    const existing = (await this.readArchiveMeta(archiveId)) ?? {
      id: archiveId,
      createdAt: now,
      updatedAt: now,
      uploads: 0,
    };
    const meta: ArchiveMeta = {
      ...existing,
      ...patch,
      id: archiveId,
      createdAt: existing.createdAt,
      updatedAt: now,
    };
    await this.atomicWriteJson(this.archiveMetaPath(archiveId), meta);
    return meta;
  }

  async listArchiveIds(): Promise<string[]> {
    const base = path.join(this.rootDir, 'archives');
    let entries: fssync.Dirent[];
    try {
      entries = await fs.readdir(base, { withFileTypes: true });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return [];
      throw err;
    }
    return entries.filter((e) => e.isDirectory()).map((e) => e.name).sort();
  }

  async listVersionMetas(archiveId: string): Promise<VersionMeta[]> {
    const dir = this.versionsDir(archiveId);
    let names: string[];
    try {
      names = await fs.readdir(dir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return [];
      throw err;
    }
    const metas: VersionMeta[] = [];
    for (const name of names) {
      if (!name.endsWith(JSON_SUFFIX)) continue;
      try {
        const raw = await fs.readFile(path.join(dir, name), 'utf8');
        metas.push(JSON.parse(raw) as VersionMeta);
      } catch {
        // Ignore a stray/temp JSON that never got renamed.
      }
    }
    metas.sort((a, b) => a.versionId - b.versionId);
    return metas;
  }

  async getVersionMeta(archiveId: string, versionId: number): Promise<VersionMeta | null> {
    try {
      const raw = await fs.readFile(this.versionMetaPath(archiveId, versionId), 'utf8');
      return JSON.parse(raw) as VersionMeta;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
  }

  async putVersionMeta(meta: VersionMeta): Promise<void> {
    await fs.mkdir(this.versionsDir(meta.archiveId), { recursive: true });
    await this.atomicWriteJson(this.versionMetaPath(meta.archiveId, meta.versionId), meta);
  }

  /** Persist a verified payload blob atomically. */
  async writeBlob(archiveId: string, versionId: number, payload: Buffer): Promise<string> {
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    const finalPath = this.blobPath(archiveId, versionId);
    const tmpPath = path.join(this.tmpDir(archiveId), `v${versionId}.${process.pid}.${Date.now()}.tmp`);
    await fs.writeFile(tmpPath, payload);
    await fs.rename(tmpPath, finalPath);
    const key = this.cacheKey(archiveId, versionId);
    const previous = this.blobCache.get(key);
    if (previous) this.cachedBytes -= previous.size;
    this.blobCache.set(key, { buf: payload, size: payload.length });
    this.cachedBytes += payload.length;
    this.evictCache();
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  async readBlob(archiveId: string, versionId: number): Promise<Buffer> {
    const key = this.cacheKey(archiveId, versionId);
    const cached = this.blobCache.get(key);
    if (cached) return cached.buf;
    const buf = await fs.readFile(this.blobPath(archiveId, versionId));
    this.blobCache.set(key, { buf, size: buf.length });
    this.cachedBytes += buf.length;
    this.evictCache();
    return buf;
  }

  /**
   * Read a retained blob straight from disk, bypassing the LRU cache. Chunk
   * diagnosis / repair use this so out-of-band storage corruption is observed
   * even when an earlier read cached the previously-good bytes.
   */
  async readBlobFromDisk(archiveId: string, versionId: number): Promise<Buffer> {
    return fs.readFile(this.blobPath(archiveId, versionId));
  }

  /** Drop any cached blob bytes (e.g. after an out-of-band file replacement). */
  invalidateBlobCache(archiveId: string, versionId: number): void {
    const key = this.cacheKey(archiveId, versionId);
    const entry = this.blobCache.get(key);
    if (entry) {
      this.cachedBytes -= entry.size;
      this.blobCache.delete(key);
    }
  }

  private cacheKey(archiveId: string, versionId: number): string {
    return `${archiveId}\u0000${versionId}`;
  }

  private evictCache(): void {
    while (this.cachedBytes > this.maxCacheBytes && this.blobCache.size > 1) {
      const oldestKey = this.blobCache.keys().next().value;
      if (oldestKey === undefined) break;
      const entry = this.blobCache.get(oldestKey);
      if (!entry) {
        this.blobCache.delete(oldestKey);
        continue;
      }
      this.blobCache.delete(oldestKey);
      this.cachedBytes -= entry.size;
    }
  }

  evictArchive(archiveId: string): void {
    const prefix = `${archiveId}\u0000`;
    for (const key of [...this.blobCache.keys()]) {
      if (key.startsWith(prefix)) {
        const entry = this.blobCache.get(key);
        if (entry) this.cachedBytes -= entry.size;
        this.blobCache.delete(key);
      }
    }
  }

  async deleteArchive(archiveId: string): Promise<void> {
    this.evictArchive(archiveId);
    await fs.rm(this.archiveDir(archiveId), { recursive: true, force: true });
  }

  /** Remove leftover temp files from interrupted uploads. */
  async cleanTmp(archiveId: string): Promise<void> {
    const dir = this.tmpDir(archiveId);
    let names: string[];
    try {
      names = await fs.readdir(dir);
    } catch {
      return;
    }
    await Promise.all(names.map((n) => fs.rm(path.join(dir, n), { force: true })));
  }

  async storageStats(archiveId: string): Promise<StorageStats> {
    const dir = this.archiveDir(archiveId);
    const files: FileEntry[] = [];
    let logicalBytes = 0;
    const walk = async (current: string, relPrefix: string): Promise<void> => {
      let entries: fssync.Dirent[];
      try {
        entries = await fs.readdir(current, { withFileTypes: true });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') return;
        throw err;
      }
      for (const entry of entries) {
        const full = path.join(current, entry.name);
        const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
        if (entry.isDirectory()) {
          await walk(full, rel);
        } else if (entry.isFile()) {
          const st = await fs.stat(full);
          files.push({ path: rel, size: st.size });
          logicalBytes += st.size;
        }
      }
    };
    await walk(dir, '');
    files.sort((a, b) => b.size - a.size || a.path.localeCompare(b.path));
    return { archiveId, dir, logicalBytes, fileCount: files.length, files };
  }

  async totalDataBytes(): Promise<number> {
    const ids = await this.listArchiveIds();
    let total = 0;
    for (const id of ids) {
      total += (await this.storageStats(id)).logicalBytes;
    }
    return total;
  }

  private async atomicWriteJson(filePath: string, value: unknown): Promise<void> {
    await fs.mkdir(path.dirname(filePath), { recursive: true });
    const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    await fs.writeFile(tmp, `${JSON.stringify(value, null, 2)}\n`, 'utf8');
    await fs.rename(tmp, filePath);
  }
}
