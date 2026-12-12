/**
 * Bounded byte sources shared by the online ingest path (HTTP request stream)
 * and the offline inspection tool (random-access file).
 *
 * Both sources expose the same small interface:
 *   - readExact(n)      pull exactly n bytes (or the short tail at EOF)
 *   - peekExact(n)      look ahead without consuming
 *   - consume(n)        discard already-peeked bytes
 *   - hasMore()         cheap end-of-stream probe
 *
 * A source never holds more than a few chunks plus the bounded resynchronization
 * window (see scanner.ts), so a 256 MiB archive flows through in fixed-size
 * pieces instead of being buffered whole.
 */
import type { Readable } from 'node:stream';
import fssync from 'node:fs';

/** Promise wrapper over the callback-style positional fd read. */
function fdRead(fd: number, buffer: Buffer, offset: number, length: number, position: number): Promise<number> {
  return new Promise((resolve, reject) => {
    fssync.read(fd, buffer, offset, length, position, (err, bytesRead) => {
      if (err) reject(err);
      else resolve(bytesRead);
    });
  });
}

export interface ExactRead {
  buf: Buffer;
  /** True when the source ended before n bytes were available. */
  eof: boolean;
}

export interface ByteSource {
  /** Read exactly n bytes; at EOF returns whatever remains with eof=true. */
  readExact(n: number): Promise<ExactRead>;
  /**
   * Look at the next n bytes without consuming them. Returns eof=true with the
   * available short tail when the source ends early.
   */
  peekExact(n: number): Promise<ExactRead>;
  /** Discard n previously peeked/buffered bytes (n <= bufferedBytes()). */
  consume(n: number): Promise<void>;
  /**
   * Cheap end-of-stream check: resolves true when at least one more byte can
   * be read. Only pulls a single chunk when nothing is buffered, so it never
   * causes a large frame to accumulate in memory.
   */
  hasMore(): Promise<boolean>;
  /** Move the read cursor (random-access sources only). */
  seek?(position: number): Promise<void>;
  /** Bytes currently held in memory and reachable by peekExact. */
  bufferedBytes(): number;
  /** Logical bytes pulled from the underlying medium so far. */
  position(): number;
  /** Release any underlying handle (file descriptor etc.). */
  close(): Promise<void>;
}

/** Default read granularity for network streams. */
export const STREAM_CHUNK = 64 * 1024;

/**
 * Streaming source over a Readable.
 *
 * The stream runs in flowing mode: every `'data'` chunk is appended to a queue
 * and consumed by the scanner as fast as it is verified. HTTP request streams
 * already apply socket backpressure through their own high-water mark, so this
 * layer does not pause/resume (doing so races with a mid-upload socket close
 * and could strand a pending read). A socket destroyed mid-upload still emits
 * `'close'`, which resolves any pending read with an EOF short tail so partial
 * frames can be classified.
 */
export class StreamByteSource implements ByteSource {
  private readonly chunks: Buffer[] = [];
  private offsetInFirst = 0;
  private buffered = 0;
  private pulled = 0;
  private ended = false;
  private paused = false;
  private waiters: Array<() => void> = [];
  private failure: Error | null = null;
  /** Set when the peer disconnected mid-stream (ECONNRESET / aborted). */
  private aborted = false;
  private attached = false;
  private readonly stream: Readable;
  /** Queue ceiling: the upstream is paused once queued bytes cross this. */
  private readonly highWaterMark: number;
  /** Hysteresis low-water mark at which the upstream is resumed. */
  private readonly lowWaterMark: number;

  constructor(stream: Readable, highWaterMark: number = 2 * 1024 * 1024) {
    this.stream = stream;
    this.highWaterMark = highWaterMark;
    this.lowWaterMark = Math.floor(highWaterMark / 2);
    this.attach();
  }

  /** Whether the source ended because the peer disconnected mid-upload. */
  wasAborted(): boolean {
    return this.aborted;
  }

  private attach(): void {
    if (this.attached) return;
    this.attached = true;
    const onData = (chunk: Buffer): void => {
      this.chunks.push(chunk);
      this.buffered += chunk.length;
      this.pulled += chunk.length;
      this.wake();
      // Bound the queue: stop pulling from the socket until the scanner drains.
      if (this.buffered >= this.highWaterMark && !this.paused) {
        this.stream.pause();
        this.paused = true;
      }
    };
    const onEnd = (): void => {
      this.ended = true;
      this.wake();
    };
    const onClose = (): void => {
      // A socket destroyed/reset mid-upload closes without a final 'end'.
      this.ended = true;
      this.wake();
    };
    const onError = (err: Error): void => {
      const code = (err as NodeJS.ErrnoException).code;
      if (code === 'ECONNRESET' || err.message === 'aborted' || (this.stream as { aborted?: boolean }).aborted) {
        // A client disconnect is an expected end-of-input for an upload, not a
        // fatal parser error: surface it as EOF so the partial frame can be
        // classified and already committed versions stay published.
        this.aborted = true;
        this.ended = true;
      } else {
        this.failure = err;
        this.ended = true;
      }
      this.wake();
    };
    this.stream.on('data', onData);
    this.stream.once('end', onEnd);
    this.stream.once('close', onClose);
    this.stream.once('error', onError);
  }

  private wake(): void {
    const pending = this.waiters;
    this.waiters = [];
    for (const w of pending) w();
  }

  /**
   * Wait for the next state change (a data chunk, end, close or error). Always
   * registers a waiter so the caller genuinely yields the event loop instead
   * of spinning when some bytes are buffered but not enough to satisfy the
   * current read.
   */
  private waitForChange(): Promise<void> {
    if (this.ended) return Promise.resolve();
    return new Promise((resolve, reject) => {
      this.waiters.push(() => {
        if (this.failure) reject(this.failure);
        else resolve();
      });
    });
  }

  private async ensure(want: number): Promise<boolean> {
    while (this.buffered < want && !this.ended) {
      // eslint-disable-next-line no-await-in-loop
      await this.waitForChange();
    }
    if (this.failure) throw this.failure;
    return this.buffered >= want;
  }

  bufferedBytes(): number {
    return this.buffered;
  }

  async hasMore(): Promise<boolean> {
    if (this.buffered > 0) return true;
    if (this.ended) return false;
    await this.waitForChange();
    if (this.failure) throw this.failure;
    return this.buffered > 0;
  }

  position(): number {
    return this.pulled - this.buffered;
  }

  private drainBuffered(n: number): Buffer {
    if (n === 0) return Buffer.alloc(0);
    if (
      this.chunks.length === 1 &&
      this.offsetInFirst === 0 &&
      n === this.chunks[0].length
    ) {
      const out = this.chunks[0];
      this.chunks.length = 0;
      this.offsetInFirst = 0;
      this.buffered = 0;
      this.maybeResume();
      return out;
    }
    const out = Buffer.alloc(n);
    let written = 0;
    while (written < n) {
      const head = this.chunks[0];
      const avail = head.length - this.offsetInFirst;
      const take = Math.min(avail, n - written);
      head.copy(out, written, this.offsetInFirst, this.offsetInFirst + take);
      written += take;
      this.offsetInFirst += take;
      this.buffered -= take;
      if (this.offsetInFirst === head.length) {
        this.chunks.shift();
        this.offsetInFirst = 0;
      }
    }
    this.maybeResume();
    return out;
  }

  /** Resume the upstream once the queue drains below the low-water mark. */
  private maybeResume(): void {
    if (this.paused && this.buffered <= this.lowWaterMark) {
      this.paused = false;
      this.stream.resume();
    }
  }

  async readExact(n: number): Promise<ExactRead> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    const ok = await this.ensure(n);
    const take = Math.min(n, this.buffered);
    return { buf: this.drainBuffered(take), eof: !ok || take < n };
  }

  async peekExact(n: number): Promise<ExactRead> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    // A peek must never block until the full request is satisfiable: if bytes
    // are already queued, return up to n of them immediately. Only wait when
    // the queue is empty, so a trailer probe on an open stream that currently
    // holds just four bytes resolves with those four instead of stalling.
    if (this.buffered === 0 && !this.ended) {
      await this.waitForChange();
    }
    const take = Math.min(n, this.buffered);
    const out = Buffer.alloc(take);
    let written = 0;
    for (const chunk of this.chunks) {
      if (written >= take) break;
      const first = written === 0 ? this.offsetInFirst : 0;
      const avail = chunk.length - first;
      const step = Math.min(avail, take - written);
      chunk.copy(out, written, first, first + step);
      written += step;
    }
    return { buf: out, eof: this.ended && take < n };
  }

  async consume(n: number): Promise<void> {
    if (n > this.buffered) throw new RangeError(`consume ${n} > buffered ${this.buffered}`);
    this.drainBuffered(n);
  }

  async close(): Promise<void> {
    this.chunks.length = 0;
    this.buffered = 0;
    this.ended = true;
    this.wake();
  }
}

/**
 * File-backed source for offline inspection. Reads go through a fixed-size
 * cache window so even a 256 MiB archive is inspected with a tiny steady-state
 * resident set. A peek larger than the cache (only used by the scanner's
 * bounded resynchronization after a damaged frame) is served by a one-shot
 * buffer that is released immediately afterwards.
 */
export class FileByteSource implements ByteSource {
  private buffer: Buffer;
  private bufStart = 0; // logical file position of buffer[0]
  private bufLen = 0; // valid bytes in the buffer
  private pos = 0; // logical read cursor
  private readonly fileSize: number;

  constructor(
    private readonly fd: number,
    fileSize: number,
    bufferSize: number = 128 * 1024,
  ) {
    this.fileSize = fileSize;
    this.buffer = Buffer.alloc(bufferSize);
  }

  position(): number {
    return this.pos;
  }

  bufferedBytes(): number {
    return Math.max(0, this.bufStart + this.bufLen - this.pos);
  }

  async hasMore(): Promise<boolean> {
    if (this.bufferedBytes() > 0) return true;
    return this.pos < this.fileSize;
  }

  private async fillAt(filePos: number, minLen: number): Promise<number> {
    let total = 0;
    while (total < minLen && filePos + total < this.fileSize) {
      const bytesRead = await fdRead(
        this.fd,
        this.buffer,
        total,
        Math.min(this.buffer.length - total, this.fileSize - (filePos + total)),
        filePos + total,
      );
      if (bytesRead <= 0) break;
      total += bytesRead;
    }
    this.bufStart = filePos;
    this.bufLen = total;
    return total;
  }

  private async loadAround(want: number): Promise<boolean> {
    if (this.pos >= this.bufStart && this.pos + want <= this.bufStart + this.bufLen) {
      return true; // already resident
    }
    const got = await this.fillAt(this.pos, Math.min(want, this.buffer.length));
    return got >= want;
  }

  /** Read up to n bytes from the file at the cursor into a fresh buffer. */
  private async directRead(n: number): Promise<{ buf: Buffer; eof: boolean }> {
    const out = Buffer.alloc(n);
    let total = 0;
    while (total < n) {
      const bytesRead = await fdRead(this.fd, out, total, n - total, this.pos + total);
      if (bytesRead <= 0) break;
      total += bytesRead;
    }
    this.pos += total;
    // The cursor moved outside the cache window.
    this.bufLen = 0;
    this.bufStart = this.pos;
    return { buf: out.subarray(0, total), eof: total < n };
  }

  async readExact(n: number): Promise<ExactRead> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    if (n > this.buffer.length) return this.directRead(n);
    const ok = await this.loadAround(n);
    const local = this.pos - this.bufStart;
    const take = Math.min(n, this.bufLen - local);
    const out = Buffer.from(this.buffer.subarray(local, local + take));
    this.pos += take;
    return { buf: out, eof: !ok || take < n };
  }

  async peekExact(n: number): Promise<ExactRead> {
    if (n <= 0) return { buf: Buffer.alloc(0), eof: false };
    if (n > this.buffer.length) {
      // Bounded one-shot window (resync scan after a damaged frame); the
      // cursor is not moved, so the normal cache path remains authoritative.
      const out = Buffer.alloc(n);
      let total = 0;
      while (total < n) {
        const bytesRead = await fdRead(this.fd, out, total, n - total, this.pos + total);
        if (bytesRead <= 0) break;
        total += bytesRead;
      }
      // EOF when the read stopped at or before the file's last byte.
      const eof = this.pos + total >= this.fileSize;
      return { buf: out.subarray(0, total), eof };
    }
    const ok = await this.loadAround(n);
    const local = this.pos - this.bufStart;
    const take = Math.min(n, this.bufLen - local);
    const out = Buffer.from(this.buffer.subarray(local, local + take));
    const eof = !ok || take < n || this.pos + take >= this.fileSize;
    return { buf: out, eof };
  }

  async consume(n: number): Promise<void> {
    // A random-access source "consumes" by moving the cursor; large one-shot
    // peek windows (resync) intentionally bypass the small cache, so the move
    // is not limited to bufferedBytes.
    if (n < 0 || this.pos + n > this.fileSize) {
      throw new RangeError(`consume ${n} moves outside [0, ${this.fileSize}]`);
    }
    this.pos += n;
    if (this.pos < this.bufStart || this.pos >= this.bufStart + this.bufLen) {
      // Cursor left the cached window; it will be refilled on the next read.
      this.bufLen = 0;
      this.bufStart = this.pos;
    }
  }

  async seek(position: number): Promise<void> {
    if (position < 0 || position > this.fileSize) {
      throw new RangeError(`seek ${position} outside [0, ${this.fileSize}]`);
    }
    this.pos = position;
    // Invalidate the cache window; the next read/peek refills at the cursor.
    this.bufLen = 0;
    this.bufStart = position;
  }

  async close(): Promise<void> {
    // Descriptor ownership stays with the caller; nothing to close here.
  }
}
