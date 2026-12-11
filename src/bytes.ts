/**
 * Pull-based byte reader over a paused-mode Readable.
 *
 * `nextPiece(n)` returns at most n bytes from the stream, pulling a new chunk
 * only when the current one is exhausted. This lets ingest stream a 256 MiB
 * payload in bounded pieces instead of buffering the whole frame.
 *
 * Async iteration (rather than 'data' listeners) means the stream stays
 * paused between pulls: while upload processing awaits filesystem work, other
 * HTTP requests are still served.
 */
import type { Readable } from 'node:stream';
import type { FileHandle } from 'node:fs/promises';

export class ByteReader {
  private readonly iterator: AsyncIterator<Buffer | Uint8Array>;
  private current: Buffer = Buffer.alloc(0);
  private pos = 0;
  private ended = false;
  private failed: unknown = null;
  /** Total bytes handed to callers (or skipped) so far. */
  consumed = 0;

  constructor(stream: Readable) {
    this.iterator = (stream as AsyncIterable<Buffer | Uint8Array>)[Symbol.asyncIterator]();
  }

  get exhausted(): boolean {
    return this.ended && this.pos >= this.current.length;
  }

  /** Pull the next chunk from the underlying stream (empty Buffer at EOF). */
  private async pull(): Promise<void> {
    if (this.ended) return;
    let result: IteratorResult<Buffer | Uint8Array>;
    try {
      result = await this.iterator.next();
    } catch (err) {
      this.ended = true;
      this.failed = err;
      return;
    }
    if (result.done) {
      this.ended = true;
      this.current = Buffer.alloc(0);
      this.pos = 0;
      return;
    }
    const value = result.value;
    this.current = Buffer.isBuffer(value) ? value : Buffer.from(value as Uint8Array);
    this.pos = 0;
  }

  /**
   * Read between 0 and `maxBytes`. Returns null at EOF (no bytes available).
   * The returned buffer is a view into the underlying stream chunk; callers
   * must consume it before the next call.
   */
  async nextPiece(maxBytes: number): Promise<Buffer | null> {
    if (!(maxBytes > 0)) return Buffer.alloc(0);
    while (this.pos >= this.current.length) {
      if (this.ended) return null;
      await this.pull();
      if (this.failed) throw this.failed;
    }
    const available = this.current.length - this.pos;
    const take = Math.min(available, maxBytes);
    const piece = this.current.subarray(this.pos, this.pos + take);
    this.pos += take;
    this.consumed += take;
    return piece;
  }

  /** Read exactly n bytes, or the short tail (length < n) at EOF. */
  async readExact(n: number): Promise<Buffer> {
    if (n <= 0) return Buffer.alloc(0);
    const parts: Buffer[] = [];
    let got = 0;
    while (got < n) {
      const piece = await this.nextPiece(n - got);
      if (piece === null) break;
      parts.push(Buffer.from(piece));
      got += piece.length;
    }
    return got === 1 ? parts[0] : Buffer.concat(parts, got);
  }

  /** Discard exactly n bytes (or whatever remains at EOF); returns count. */
  async skip(n: number): Promise<number> {
    let skipped = 0;
    while (skipped < n) {
      const piece = await this.nextPiece(n - skipped);
      if (piece === null) break;
      skipped += piece.length;
    }
    return skipped;
  }

  /** Feed the next n bytes (or the short tail) to a callback in bounded pieces. */
  async pipeTo(n: number, pieceSize: number, sink: (chunk: Buffer) => Promise<void> | void): Promise<number> {
    let piped = 0;
    while (piped < n) {
      const piece = await this.nextPiece(Math.min(n - piped, pieceSize));
      if (piece === null) break;
      await sink(piece);
      piped += piece.length;
    }
    return piped;
  }
}

/**
 * Read `length` bytes at `offset` from an open file in bounded chunks, handing
 * each chunk synchronously to `sink`. Peak memory is one chunk.
 */
export async function readFileChunks(
  fh: FileHandle,
  offset: number,
  length: number,
  sink: (chunk: Buffer) => void,
  chunkBytes = 4 * 1024 * 1024,
): Promise<void> {
  let pos = offset;
  let remaining = length;
  while (remaining > 0) {
    const take = Math.min(remaining, chunkBytes);
    const buffer = Buffer.allocUnsafe(take);
    const result = await fh.read(buffer, 0, take, pos);
    if (result.bytesRead !== take) {
      throw new Error(`short read at ${pos}: ${result.bytesRead}/${take}`);
    }
    sink(buffer);
    pos += take;
    remaining -= take;
  }
}
