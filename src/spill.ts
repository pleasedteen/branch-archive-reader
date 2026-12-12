/**
 * Spill files for large delta insertions.
 *
 * A calibration delta can insert 192 MiB of scan data while the whole service
 * process must stay under a 160 MiB RSS cap, so inserted bytes above a small
 * threshold are streamed to a per-restoration temp file instead of being held
 * in heap Buffers. File-backed Segments point at (file, position, length);
 * reads always pass an explicit position, so one open FileHandle serves any
 * number of concurrent range requests safely.
 *
 * A SpillFile is owned by exactly one SegmentedContent restoration and deleted
 * when that restoration is disposed (both after ingest verification and at
 * the end of every HTTP read).
 */
import fs from 'node:fs/promises';
import path from 'node:path';

/** Minimal positioned-read contract shared by spill files and retained blobs. */
export interface PositionedReadable {
  readInto(out: Buffer, filePosition: number): Promise<number>;
}

/** Inserted data larger than this goes to disk; smaller stays on the heap. */
export const SPILL_THRESHOLD = 256 * 1024;

export class SpillFile implements PositionedReadable {
  readonly filePath: string;
  private fh: fs.FileHandle | null = null;
  private writeOffset = 0;
  private disposed = false;

  private constructor(filePath: string, fh: fs.FileHandle) {
    this.filePath = filePath;
    this.fh = fh;
  }

  static async create(tmpDir: string, label: string): Promise<SpillFile> {
    await fs.mkdir(tmpDir, { recursive: true });
    const name = `spill-${label}-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}.bin`;
    const filePath = path.join(tmpDir, name);
    // 'wx+' creates exclusively (no truncation on collision) and opens the
    // descriptor for both writing and positioned reads.
    const fh = await fs.open(filePath, 'wx+');
    return new SpillFile(filePath, fh);
  }

  /** Append bytes; returns the starting position of the appended region. */
  async append(buf: Buffer): Promise<number> {
    if (this.disposed || !this.fh) throw new Error('spill file already disposed');
    const position = this.writeOffset;
    await this.fh.write(buf, 0, buf.length, position);
    this.writeOffset += buf.length;
    return position;
  }

  /** Positioned read into `out`; safe for concurrent callers on one handle. */
  async readInto(out: Buffer, filePosition: number): Promise<number> {
    if (this.disposed || !this.fh) throw new Error('spill file already disposed');
    const { bytesRead } = await this.fh.read(out, 0, out.length, filePosition);
    return bytesRead;
  }

  /** Positioned read that fills `out` completely (or throws at short read). */
  async read(out: Buffer, filePosition: number): Promise<number> {
    let total = 0;
    while (total < out.length) {
      const n = await this.readInto(out.subarray(total), filePosition + total);
      if (n <= 0) break;
      total += n;
    }
    if (total !== out.length) throw new Error(`spool short read: wanted ${out.length}, got ${total}`);
    return total;
  }

  get size(): number {
    return this.writeOffset;
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    const fh = this.fh;
    this.fh = null;
    if (fh) await fh.close().catch(() => undefined);
    await fs.unlink(this.filePath).catch(() => undefined);
  }
}

/** Default per-archive scratch directory used by a restoration. */
export function archiveSpillDir(rootDir: string, archiveId: string): string {
  return path.join(rootDir, 'archives', archiveId, 'tmp', 'spills');
}

/**
 * Append-only spool for an incoming record frame. Large frames (the 256 MiB
 * FULL payload) are streamed to disk in bounded chunks instead of being
 * concatenated into one heap Buffer; the frame is then verified and published
 * straight from the file. Small frames can stay in memory.
 */
export class FrameSpool {
  readonly filePath: string;
  private fh: fs.FileHandle | null = null;
  private offset = 0;
  private disposed = false;

  private constructor(filePath: string, fh: fs.FileHandle) {
    this.filePath = filePath;
    this.fh = fh;
  }

  static async create(tmpDir: string, label: string): Promise<FrameSpool> {
    await fs.mkdir(tmpDir, { recursive: true });
    const name = `frame-${label}-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}.bin`;
    const filePath = path.join(tmpDir, name);
    const fh = await fs.open(filePath, 'wx+');
    return new FrameSpool(filePath, fh);
  }

  async append(buf: Buffer): Promise<void> {
    if (this.disposed || !this.fh) throw new Error('frame spool already disposed');
    await this.fh.write(buf, 0, buf.length, this.offset);
    this.offset += buf.length;
  }

  get length(): number {
    return this.offset;
  }

  /** Positioned read into `out`. */
  async read(out: Buffer, filePosition: number): Promise<number> {
    if (this.disposed || !this.fh) throw new Error('frame spool already disposed');
    const { bytesRead } = await this.fh.read(out, 0, out.length, filePosition);
    return bytesRead;
  }

  /**
   * Publish only the byte region [regionStart, regionStart+regionLength) as
   * the retained blob, copied in bounded blocks (no whole-file Buffer). The
   * spool itself is then removed.
   */
  async publishRegionAs(
    finalPath: string,
    regionStart: number,
    regionLength: number,
    blockSize = 256 * 1024,
  ): Promise<void> {
    if (this.disposed || !this.fh) throw new Error('frame spool already disposed');
    await fs.mkdir(path.dirname(finalPath), { recursive: true });
    const out = await fs.open(finalPath, 'wx+');
    try {
      let srcPos = regionStart;
      let dstPos = 0;
      let remaining = regionLength;
      while (remaining > 0) {
        const take = Math.min(blockSize, remaining);
        const block = Buffer.allocUnsafe(take);
        const { bytesRead: got } = await this.fh.read(block, 0, take, srcPos);
        if (got !== take) throw new Error(`spool region short read: wanted ${take}, got ${got}`);
        await out.write(block, 0, take, dstPos);
        srcPos += take;
        dstPos += take;
        remaining -= take;
      }
      await out.sync().catch(() => undefined);
    } finally {
      await out.close();
    }
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    if (this.fh) await this.fh.close().catch(() => undefined);
    await fs.unlink(this.filePath).catch(() => undefined);
  }
}
