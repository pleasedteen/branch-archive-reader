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
  /**
   * Large INSERT/REPLACE op data that was spooled to disk during streaming
   * ingestion (one file per large op). Each entry maps an op index in the
   * encoded ops stream to `blobs/spool/<versionId>.op<opIndex>.bin`.
   * Small ops stay inside the compressed `blob` and are decoded on demand.
   */
  largeOps?: LargeOpRef[];
  /** Relative path of a spooled decoded FULL content (large DEFLATE FULL). */
  rootSpool?: string;
  createdAt: number;
  /** Wall-clock milliseconds spent verifying this record. */
  verifyMs?: number;
}

export interface LargeOpRef {
  opIndex: number;
  /** Path relative to the archive directory. */
  file: string;
  dataLength: number;
}

/** A streamed file destination: write chunks with backpressure, then commit. */
export interface FileSink {
  /** Final path relative to the archive directory after commit. */
  readonly relPath: string;
  write(chunk: Buffer): Promise<void>;
  /** End the stream, atomically rename tmp file to the final path. */
  commit(): Promise<string>;
  /** Destroy the stream and remove the temporary file (failure cleanup). */
  discard(): Promise<void>;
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

  constructor(rootDir: string, maxCacheBytes = 64 * 1024 * 1024) {
    this.rootDir = path.resolve(rootDir);
    this.maxCacheBytes = maxCacheBytes;
  }

  archiveDir(archiveId: string): string {
    return path.join(this.rootDir, 'archives', archiveId);
  }

  /** Absolute filesystem path for a path relative to the archive directory. */
  archiveAbsPath(archiveId: string, relPath: string): string {
    return path.join(this.archiveDir(archiveId), relPath);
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

  /** Deterministic spool file for one large delta op's raw data. */
  spoolRelPath(versionId: number, opIndex: number): string {
    return path.join('blobs', 'spool', `${versionId}.op${opIndex}.bin`);
  }

  /** Deterministic spool file for a large decoded FULL content. */
  rootSpoolRelPath(versionId: number): string {
    return path.join('blobs', 'spool', `${versionId}.root.bin`);
  }

  /**
   * Create a streaming sink that writes to a temp file in `tmp/` and renames
   * it onto `finalRel` (relative to the archive dir) on commit. Large records
   * use this instead of `writeBlob(Buffer)` so a 192 MiB payload never has to
   * be assembled in memory.
   */
  async createFileSink(archiveId: string, finalRel: string): Promise<FileSink> {
    await fs.mkdir(path.join(this.archiveDir(archiveId), path.dirname(finalRel)), { recursive: true });
    const tmpPath = path.join(
      this.tmpDir(archiveId),
      `sink.${process.pid}.${Date.now()}.${Math.random().toString(36).slice(2, 8)}.tmp`,
    );
    const finalPath = this.archiveAbsPath(archiveId, finalRel);
    const ws = fssync.createWriteStream(tmpPath, { flags: 'w' });
    // Errors are also surfaced to the write/commit promises; a persistent
    // no-op listener prevents an asynchronous sink error from crashing the
    // single-process service if a one-shot listener was already removed.
    ws.on('error', () => undefined);
    let closed = false;
    const write = (chunk: Buffer): Promise<void> => new Promise((resolve, reject) => {
      if (ws.destroyed) {
        reject(new Error('file sink already destroyed'));
        return;
      }
      const onError = (err: Error): void => {
        ws.removeListener('drain', onDrain);
        reject(err);
      };
      const onDrain = (): void => {
        ws.removeListener('error', onError);
        resolve();
      };
      ws.once('error', onError);
      const ok = ws.write(chunk);
      if (ok) {
        ws.removeListener('error', onError);
        resolve();
      } else {
        ws.once('drain', onDrain);
      }
    });
    const commit = (): Promise<string> => new Promise((resolve, reject) => {
      if (closed) {
        reject(new Error('file sink already committed'));
        return;
      }
      closed = true;
      ws.end(() => {
        fs.rename(tmpPath, finalPath)
          .then(() => resolve(finalRel))
          .catch(reject);
      });
      ws.once('error', reject);
    });
    const discard = async (): Promise<void> => {
      if (!closed) {
        closed = true;
        ws.destroy();
      }
      await fs.rm(tmpPath, { force: true }).catch(() => undefined);
    };
    return { relPath: finalRel, write, commit, discard };
  }

  /** Streaming sink for the verified frame payload (`blobs/<vid>.bin`). */
  createBlobSink(archiveId: string, versionId: number): Promise<FileSink> {
    return this.createFileSink(archiveId, path.join('blobs', `${versionId}.bin`));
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
    this.blobCache.set(this.cacheKey(archiveId, versionId), { buf: payload, size: payload.length });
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
