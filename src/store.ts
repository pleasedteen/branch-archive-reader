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
 *
 * Memory discipline: blob payloads are streamed to a tmp file and renamed in
 * (never held whole in a write buffer beyond the bounded network read chunk),
 * and random reads go through a small LRU pool of open file handles with
 * bounded pread-style buffers — no blob bytes are cached whole. This keeps
 * peak RSS well below the size of the 256 MiB FULL snapshot.
 */
import fs from 'node:fs/promises';
import fssync from 'node:fs';
import path from 'node:path';
import type { FileRangeReader } from './delta';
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

/** Random-access handle to one blob, usable as a delta.ts FileRangeReader. */
export interface BlobHandle extends FileRangeReader {
  fileId: string;
  size: number;
  close(): Promise<void>;
}

const JSON_SUFFIX = '.json';

const MAX_OPEN_HANDLES = 16;

class FileBlobHandle implements BlobHandle {
  constructor(
    public readonly fileId: string,
    private readonly fh: fssync.promises.FileHandle,
    public readonly size: number,
  ) {}

  async read(position: number, length: number): Promise<Buffer> {
    const buf = Buffer.allocUnsafe(length);
    let total = 0;
    while (total < length) {
      const { bytesRead } = await this.fh.read(buf, total, length - total, position + total);
      if (bytesRead <= 0) throw new Error(`unexpected EOF reading ${this.fileId} at ${position + total}`);
      total += bytesRead;
    }
    return buf;
  }

  async close(): Promise<void> {
    await this.fh.close();
  }
}

export class Store {
  readonly rootDir: string;
  /** LRU pool of open random-access blob handles; payload bytes are never cached whole. */
  private readonly handlePool = new Map<string, { handle: BlobHandle; size: number }>();

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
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

  blobFileId(archiveId: string, versionId: number): string {
    return path.join(this.archiveDir(archiveId), this.blobRelativePath(versionId));
  }

  private blobRelativePath(versionId: number): string {
    return path.join('blobs', `${versionId}.bin`);
  }

  tmpPayloadPath(archiveId: string, versionId: number): string {
    return path.join(this.tmpDir(archiveId), `v${versionId}.${process.pid}.${Date.now()}.tmp`);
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

  /** Open a write stream for streaming a (potentially 256 MiB) payload to tmp. */
  async openPayloadWriter(tmpPath: string): Promise<fssync.WriteStream> {
    await fs.mkdir(path.dirname(tmpPath), { recursive: true });
    return fssync.createWriteStream(tmpPath, { flags: 'w' });
  }

  /** Promote a fully verified tmp payload to its final blob path atomically. */
  async commitPayload(archiveId: string, versionId: number, tmpPath: string): Promise<string> {
    const finalPath = this.blobPath(archiveId, versionId);
    await fs.rename(tmpPath, finalPath);
    return path.relative(this.archiveDir(archiveId), finalPath);
  }

  /** Open a random-access handle from the LRU file-handle pool. */
  async openBlob(archiveId: string, versionId: number): Promise<BlobHandle> {
    const key = this.blobFileId(archiveId, versionId);
    const pooled = this.handlePool.get(key);
    if (pooled) {
      // Refresh LRU recency.
      this.handlePool.delete(key);
      this.handlePool.set(key, pooled);
      return pooled.handle;
    }
    const fullPath = this.blobPath(archiveId, versionId);
    const st = await fs.stat(fullPath);
    const fh = await fssync.promises.open(fullPath, 'r');
    const handle = new FileBlobHandle(key, fh, st.size);
    this.handlePool.set(key, { handle, size: st.size });
    await this.evictHandles();
    return handle;
  }

  private async evictHandles(): Promise<void> {
    while (this.handlePool.size > MAX_OPEN_HANDLES) {
      const oldestKey = this.handlePool.keys().next().value;
      if (oldestKey === undefined) break;
      const entry = this.handlePool.get(oldestKey);
      this.handlePool.delete(oldestKey);
      if (entry) await entry.handle.close().catch(() => { /* already closed */ });
    }
  }

  evictArchive(archiveId: string): void {
    const prefix = `${this.archiveDir(archiveId)}${path.sep}`;
    for (const key of [...this.handlePool.keys()]) {
      if (key.startsWith(prefix)) {
        const entry = this.handlePool.get(key);
        this.handlePool.delete(key);
        if (entry) void entry.handle.close().catch(() => { /* noop */ });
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
