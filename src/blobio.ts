/**
 * File-backed SegmentSource for verified payload blobs.
 *
 * A FULL root blob can be 256 MiB; keeping it out of the resident set is what
 * lets the service (and the offline tool) stay under the RSS budget. Reads go
 * through a reusable pooled file descriptor in fixed-size windows, and CRC-32
 * is accumulated window by window with the streaming hasher — no blob is ever
 * fully buffered.
 */
import fssync from 'node:fs';
import { promisify } from 'node:util';
import { Crc32Hasher } from './crc';
import type { SegmentSource } from './delta';

export const BLOB_IO_WINDOW = 256 * 1024;

/** Promise wrapper over the callback-style positional fd read. */
function fdRead(fd: number, buffer: Buffer, offset: number, length: number, position: number): Promise<number> {
  return new Promise((resolve, reject) => {
    fssync.read(fd, buffer, offset, length, position, (err, bytesRead) => {
      if (err) reject(err);
      else resolve(bytesRead);
    });
  });
}
const fdClose = promisify(fssync.close);
const fdOpen = promisify(fssync.open);

type WritableLike = { write(chunk: Buffer): boolean; once(event: 'drain', cb: () => void): unknown };

export class FileBlobSource implements SegmentSource {
  constructor(
    private readonly fd: number,
    private readonly totalSize: number,
    private readonly windowSize: number = BLOB_IO_WINDOW,
  ) {}

  private async readInto(out: Buffer, fileOffset: number, length: number): Promise<number> {
    let total = 0;
    while (total < length) {
      const bytesRead = await fdRead(
        this.fd,
        out,
        total,
        length - total,
        fileOffset + total,
      );
      if (bytesRead <= 0) break;
      total += bytesRead;
    }
    return total;
  }

  async read(start: number, length: number): Promise<Buffer> {
    const out = Buffer.alloc(length);
    const got = await this.readInto(out, start, length);
    if (got !== length) throw new Error(`blob short read at ${start}: wanted ${length}, got ${got}`);
    return out;
  }

  async crc32(start: number, length: number): Promise<number> {
    const hasher = new Crc32Hasher();
    const window = Buffer.alloc(Math.min(this.windowSize, Math.max(1, length)));
    let remaining = length;
    let offset = start;
    while (remaining > 0) {
      const n = Math.min(window.length, remaining);
      const got = await this.readInto(window, offset, n);
      if (got <= 0) throw new Error(`blob CRC read hit EOF at offset ${offset}`);
      hasher.update(got === window.length ? window : window.subarray(0, got));
      offset += got;
      remaining -= got;
    }
    return hasher.digest() >>> 0;
  }

  async writeRange(writable: WritableLike, start: number, length: number): Promise<void> {
    const window = Buffer.alloc(Math.min(this.windowSize, Math.max(1, length)));
    let remaining = length;
    let offset = start;
    while (remaining > 0) {
      const n = Math.min(window.length, remaining);
      const got = await this.readInto(window, offset, n);
      if (got <= 0) throw new Error(`blob range read hit EOF at offset ${offset}`);
      const chunk = got === window.length ? window : window.subarray(0, got);
      if (!writable.write(chunk)) {
        await new Promise<void>((resolve) => writable.once('drain', () => resolve()));
      }
      offset += got;
      remaining -= got;
    }
  }

  get size(): number {
    return this.totalSize;
  }
}

/**
 * Pool of open blob file descriptors, keyed by path. Bounded by an LRU cap so
 * a long-running service never accumulates unbounded descriptors; evicted
 * entries are closed.
 */
export class BlobHandlePool {
  private readonly open = new Map<string, { fd: number; size: number }>();

  constructor(private readonly maxHandles: number = 32) {}

  async acquire(filePath: string, size: number): Promise<FileBlobSource> {
    const existing = this.open.get(filePath);
    if (existing) {
      // LRU touch.
      this.open.delete(filePath);
      this.open.set(filePath, existing);
      return new FileBlobSource(existing.fd, existing.size);
    }
    const fd = (await fdOpen(filePath, 'r')) as number;
    this.open.set(filePath, { fd, size });
    while (this.open.size > this.maxHandles) {
      const oldestKey = this.open.keys().next().value;
      if (oldestKey === undefined) break;
      const entry = this.open.get(oldestKey)!;
      this.open.delete(oldestKey);
      await fdClose(entry.fd).catch(() => { /* already gone */ });
    }
    return new FileBlobSource(fd, size);
  }

  async closeAll(): Promise<void> {
    for (const entry of this.open.values()) {
      await fdClose(entry.fd).catch(() => { /* ignore */ });
    }
    this.open.clear();
  }

  async evict(filePath: string): Promise<void> {
    const entry = this.open.get(filePath);
    if (!entry) return;
    this.open.delete(filePath);
    await fdClose(entry.fd).catch(() => { /* ignore */ });
  }
}
