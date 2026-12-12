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
import { BlobHandlePool } from './blobio';
import { crc32 } from './crc';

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

/**
 * Default resident cache for *small* blobs. Large FULL payloads are never
 * cached in memory; they are read through the BlobHandlePool in fixed windows,
 * which keeps the service peak RSS bounded regardless of the 256 MiB root.
 */
const DEFAULT_CACHE_BYTES = 8 * 1024 * 1024;
/** Blobs at or above this size bypass the in-memory cache entirely. */
export const BLOB_MEMORY_LIMIT = 1 * 1024 * 1024;

export class Store {
  readonly rootDir: string;
  private readonly blobCache = new Map<string, { buf: Buffer; size: number }>();
  private cachedBytes = 0;
  private readonly maxCacheBytes: number;
  readonly handles = new BlobHandlePool();

  constructor(rootDir: string, maxCacheBytes: number = DEFAULT_CACHE_BYTES) {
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

  /**
   * Open a temp blob file for streaming ingestion. The caller writes verified
   * payload chunks through the returned handle, then calls commitBlobStream()
   * to atomically publish the file. Nothing frame-sized is buffered in memory.
   */
  async openBlobStream(archiveId: string, versionId: number): Promise<{
    fh: fssync.promises.FileHandle;
    tmpPath: string;
    write: (chunk: Buffer) => Promise<void>;
    bytesWritten: () => number;
  }> {
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    const tmpPath = path.join(this.tmpDir(archiveId), `v${versionId}.${process.pid}.${Date.now()}.tmp`);
    // 'w+' so the same handle can stream writes and then serve the windowed
    // content-CRC read-back used to verify a large RAW FULL without reloading.
    const fh = await fssync.promises.open(tmpPath, 'w+');
    let bytesWritten = 0;
    return {
      fh,
      tmpPath,
      write: async (chunk: Buffer): Promise<void> => {
        if (chunk.length === 0) return;
        await fh.write(chunk);
        bytesWritten += chunk.length;
      },
      bytesWritten: () => bytesWritten,
    };
  }

  /** Publish a streamed temp blob and optionally cache small payloads. */
  async commitBlobStream(
    archiveId: string,
    versionId: number,
    stream: { fh: fssync.promises.FileHandle; tmpPath: string },
    payloadLength: number,
  ): Promise<string> {
    await stream.fh.sync();
    await stream.fh.close();
    const finalPath = this.blobPath(archiveId, versionId);
    await fs.rename(stream.tmpPath, finalPath);
    if (payloadLength <= BLOB_MEMORY_LIMIT) {
      const buf = await fs.readFile(finalPath);
      this.blobCache.set(this.cacheKey(archiveId, versionId), { buf, size: buf.length });
      this.cachedBytes += buf.length;
      this.evictCache();
    }
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  /** Persist a verified payload blob atomically (small in-memory payloads). */
  async writeBlob(archiveId: string, versionId: number, payload: Buffer): Promise<string> {
    await fs.mkdir(this.blobsDir(archiveId), { recursive: true });
    const finalPath = this.blobPath(archiveId, versionId);
    const tmpPath = path.join(this.tmpDir(archiveId), `v${versionId}.${process.pid}.${Date.now()}.tmp`);
    await fs.writeFile(tmpPath, payload);
    await fs.rename(tmpPath, finalPath);
    if (payload.length <= BLOB_MEMORY_LIMIT) {
      this.blobCache.set(this.cacheKey(archiveId, versionId), { buf: payload, size: payload.length });
      this.cachedBytes += payload.length;
      this.evictCache();
    }
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  /**
   * Open a blob for windowed reads. Small blobs may be served from the memory
   * LRU; large blobs always go through the descriptor pool. Returns the source
   * plus a release hook.
   */
  async openBlobSource(archiveId: string, versionId: number, size: number): Promise<{
    readWindow: (start: number, length: number) => Promise<Buffer>;
    crcWindow: (start: number, length: number) => Promise<number>;
    close: () => Promise<void>;
  }> {
    const key = this.cacheKey(archiveId, versionId);
    const cached = this.blobCache.get(key);
    if (cached) {
      return {
        readWindow: async (start: number, length: number) =>
          Buffer.from(cached.buf.subarray(start, start + length)),
        crcWindow: async (start: number, length: number) =>
          crc32(cached.buf.subarray(start, start + length)) >>> 0,
        close: async () => { /* memory source */ },
      };
    }
    const blobPath = this.blobPath(archiveId, versionId);
    const src = await this.handles.acquire(blobPath, size);
    return {
      readWindow: (start: number, length: number) => src.read(start, length),
      crcWindow: (start: number, length: number) => src.crc32(start, length),
      close: async () => { /* pooled descriptor */ },
    };
  }

  async readBlob(archiveId: string, versionId: number): Promise<Buffer> {
    const key = this.cacheKey(archiveId, versionId);
    const cached = this.blobCache.get(key);
    if (cached) return cached.buf;
    const buf = await fs.readFile(this.blobPath(archiveId, versionId));
    if (buf.length <= BLOB_MEMORY_LIMIT) {
      this.blobCache.set(key, { buf, size: buf.length });
      this.cachedBytes += buf.length;
      this.evictCache();
    }
    return buf;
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
    await this.handles.closeAll();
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
