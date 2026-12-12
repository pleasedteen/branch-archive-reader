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

/** Positioned, reference-counted reader over one retained blob file. */
export class BlobFile {
  refs = 1;
  private closed = false;

  constructor(
    private readonly fh: import('node:fs/promises').FileHandle,
    readonly size: number,
    private readonly onRelease: () => void,
  ) {}

  /** Read exactly `length` bytes at `filePosition` into a fresh/supplied buffer. */
  async read(filePosition: number, length: number): Promise<Buffer> {
    if (this.closed) throw new Error('blob file handle is closed');
    const out = Buffer.allocUnsafe(length);
    const { bytesRead } = await this.fh.read(out, 0, length, filePosition);
    if (bytesRead !== length) throw new Error(`blob short read: wanted ${length}, got ${bytesRead}`);
    return out;
  }

  /** Read into an existing buffer (bounded-memory block reads). */
  async readInto(out: Buffer, filePosition: number): Promise<number> {
    if (this.closed) throw new Error('blob file handle is closed');
    const { bytesRead } = await this.fh.read(out, 0, out.length, filePosition);
    return bytesRead;
  }

  release(): void {
    this.onRelease();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.fh.close().catch(() => undefined);
  }
}

export class Store {
  readonly rootDir: string;
  private readonly blobCache = new Map<string, { buf: Buffer; size: number }>();
  private cachedBytes = 0;
  private readonly maxCacheBytes: number;
  private readonly blobFiles = new Map<string, BlobFile>();
  private readonly maxOpenBlobFiles = 8;
  /**
   * Blobs at or above this size are persisted but never retained in the
   * in-memory cache: a single 256 MiB FULL payload must not pin that much
   * RSS. They are read back from disk (bounded by the cache budget) instead.
   */
  private readonly maxCachedBlobBytes: number;

  constructor(rootDir: string, maxCacheBytes = 64 * 1024 * 1024, maxCachedBlobBytes = 32 * 1024 * 1024) {
    this.rootDir = path.resolve(rootDir);
    this.maxCacheBytes = maxCacheBytes;
    this.maxCachedBlobBytes = maxCachedBlobBytes;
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

  /** Public accessor used by streaming delta verification spills. */
  tmpPath(archiveId: string): string {
    return this.tmpDir(archiveId);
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

  /**
   * A persistent, positioned reader for one retained blob. File handles are
   * pooled so concurrent range reads share one descriptor; callers must
   * release() when their restoration ends.
   */
  async openBlobFile(archiveId: string, versionId: number): Promise<BlobFile> {
    const key = this.blobFileKey(archiveId, versionId);
    const existing = this.blobFiles.get(key);
    if (existing) {
      existing.refs += 1;
      return existing;
    }
    const fh = await fs.open(this.blobPath(archiveId, versionId), 'r');
    const st = await fh.stat();
    const blob = new BlobFile(fh, st.size, () => this.releaseBlobFile(key));
    this.blobFiles.set(key, blob);
    this.trimBlobFiles();
    return blob;
  }

  private blobFileKey(archiveId: string, versionId: number): string {
    return `${archiveId}\u0000${versionId}`;
  }

  private trimBlobFiles(): void {
    while (this.blobFiles.size > this.maxOpenBlobFiles) {
      const oldestKey = this.blobFiles.keys().next().value;
      if (oldestKey === undefined) break;
      const blob = this.blobFiles.get(oldestKey);
      if (!blob) {
        this.blobFiles.delete(oldestKey);
        continue;
      }
      if (blob.refs > 0) break; // in use; keep the rest rather than closing it
      this.blobFiles.delete(oldestKey);
      void blob.close();
    }
  }

  private releaseBlobFile(key: string): void {
    // Map deletion happens when refs drop to zero and the handle can be pooled.
    const blob = this.blobFiles.get(key);
    if (!blob) return;
    blob.refs -= 1;
    if (blob.refs <= 0) this.trimBlobFiles();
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

  /**
   * Move an already-verified FrameSpool region onto the retained blob path
   * without copying the whole frame through one Buffer. Large FULL payloads
   * are published this way; only the payload region (excluding record header
   * and trailer) is retained. The spool file is consumed on success.
   */
  async publishSpooledBlob(
    archiveId: string,
    versionId: number,
    spool: {
      publishRegionAs(finalPath: string, regionStart: number, regionLength: number): Promise<void>;
      dispose(): Promise<void>;
    },
    regionStart: number,
    regionLength: number,
  ): Promise<string> {
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    const finalPath = this.blobPath(archiveId, versionId);
    await spool.publishRegionAs(finalPath, regionStart, regionLength);
    await spool.dispose();
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  /** Persist a verified payload blob atomically. */
  async writeBlob(archiveId: string, versionId: number, payload: Buffer): Promise<string> {
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    const finalPath = this.blobPath(archiveId, versionId);
    const tmpPath = path.join(this.tmpDir(archiveId), `v${versionId}.${process.pid}.${Date.now()}.tmp`);
    await fs.writeFile(tmpPath, payload);
    await fs.rename(tmpPath, finalPath);
    this.cacheBlob(archiveId, versionId, payload);
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  async readBlob(archiveId: string, versionId: number): Promise<Buffer> {
    const key = this.cacheKey(archiveId, versionId);
    const cached = this.blobCache.get(key);
    if (cached) return cached.buf;
    const buf = await fs.readFile(this.blobPath(archiveId, versionId));
    this.cacheBlob(archiveId, versionId, buf);
    return buf;
  }

  /** Retain a blob only when it fits both the total budget and per-blob ceiling. */
  private cacheBlob(archiveId: string, versionId: number, buf: Buffer): void {
    if (buf.length >= this.maxCachedBlobBytes) {
      // Too large to pin: ensure no stale entry lingers, rely on disk reads.
      const key = this.cacheKey(archiveId, versionId);
      const old = this.blobCache.get(key);
      if (old) {
        this.blobCache.delete(key);
        this.cachedBytes -= old.size;
      }
      return;
    }
    const key = this.cacheKey(archiveId, versionId);
    const existing = this.blobCache.get(key);
    if (existing) this.cachedBytes -= existing.size;
    this.blobCache.set(key, { buf, size: buf.length });
    this.cachedBytes += buf.length;
    this.evictCache();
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

  /** Remove leftover temp files (including spill dirs) from interrupted uploads. */
  async cleanTmp(archiveId: string): Promise<void> {
    const dir = this.tmpDir(archiveId);
    let names: string[];
    try {
      names = await fs.readdir(dir);
    } catch {
      return;
    }
    await Promise.all(names.map((n) => fs.rm(path.join(dir, n), { recursive: true, force: true })));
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
