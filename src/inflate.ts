/**
 * Bounded decoded piece sources.
 *
 * Ingest needs to consume a 256 MiB RAW payload or a compressed delta whose
 * decoded ops stream can itself be ~192 MiB, without ever buffering either.
 * A PieceSource yields decoded bytes in bounded chunks, pulling encoded bytes
 * from the HTTP stream on demand. For DEFLATE the inflater is driven with
 * writable backpressure and drained through async iteration, so neither the
 * encoded input queue nor the decoded output queue grows beyond highWaterMark.
 */
import zlib from 'node:zlib';
import { FormatError, REASON } from './format';

export interface RawPieceReader {
  nextPiece(maxBytes: number): Promise<Buffer | null>;
}

export interface PieceSource {
  nextPiece(maxBytes: number): Promise<Buffer | null>;
  /** Read exactly n decoded bytes (or the short tail at end of stream). */
  readExact(n: number): Promise<Buffer>;
  /** Total encoded payload bytes pulled from the underlying reader. */
  encodedConsumed: number;
  /** Resolves once decoding has stopped (normally or after an error). */
  settle(): Promise<void>;
}

/** FIFO of decoded chunks feeding a pull consumer, with a closed/error state. */
class ChunkQueue {
  private chunks: Buffer[] = [];
  private bufferedBytes = 0;
  private waiter: ((value: Buffer | null) => void) | null = null;
  private spaceWaiter: (() => void) | null = null;
  private closed = false;
  private failure: Error | null = null;

  constructor(private readonly highWaterBytes = 2 * 1024 * 1024) {}

  /** Enqueue a chunk, waiting while the buffered queue is over high water. */
  async push(chunk: Buffer): Promise<void> {
    if (this.closed) return;
    while (this.bufferedBytes >= this.highWaterBytes) {
      await new Promise<void>((resolve) => { this.spaceWaiter = resolve; });
      if (this.closed) return;
    }
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w(chunk);
      return;
    }
    this.chunks.push(chunk);
    this.bufferedBytes += chunk.length;
  }

  close(): void {
    this.closed = true;
    if (this.spaceWaiter) {
      const w = this.spaceWaiter;
      this.spaceWaiter = null;
      w();
    }
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w(null);
    }
  }

  fail(err: Error): void {
    if (this.failure) return;
    this.failure = err;
    if (this.spaceWaiter) {
      const w = this.spaceWaiter;
      this.spaceWaiter = null;
      w();
    }
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w(null);
    }
  }

  async next(): Promise<Buffer | null> {
    if (this.failure) throw this.failure;
    if (this.chunks.length > 0) {
      const chunk = this.chunks.shift()!;
      this.bufferedBytes -= chunk.length;
      if (this.spaceWaiter) {
        const w = this.spaceWaiter;
        this.spaceWaiter = null;
        w();
      }
      return chunk;
    }
    if (this.closed) return null;
    return new Promise<Buffer | null>((resolve, reject) => {
      this.waiter = (value) => {
        if (this.failure) reject(this.failure);
        else resolve(value);
      };
    });
  }
}

function classifyInflateError(err: Error): FormatError {
  const e = err as NodeJS.ErrnoException;
  if (e.code === 'Z_BUF_ERROR' || /unexpected end of file|buffer error|invalid distance|invalid code/i.test(e.message)) {
    return new FormatError(REASON.COMPRESSED_DATA_TRUNCATED, `deflate stream truncated: ${e.message}`);
  }
  return new FormatError(REASON.COMPRESSION_FAILED, `deflate decompression failed: ${e.message}`);
}

/**
 * Build a decoded piece source for `payloadLength` encoded bytes.
 *
 * `onEncoded` is called synchronously with every encoded byte pulled, so the
 * caller can accumulate the frame CRC and payload CRC over the wire bytes.
 */
export function makePieceSource(
  codec: number,
  payloadLength: number,
  body: RawPieceReader,
  onEncoded: (chunk: Buffer) => void,
): PieceSource {
  if (codec === 0) {
    // RAW: decoded bytes are exactly the encoded bytes.
    let remaining = payloadLength;
    let consumed = 0;
    return {
      get encodedConsumed() {
        return consumed;
      },
      async nextPiece(maxBytes: number): Promise<Buffer | null> {
        if (remaining <= 0) return null;
        const piece = await body.nextPiece(Math.min(maxBytes, remaining, 4 * 1024 * 1024));
        if (piece === null) return null;
        const take = Math.min(piece.length, remaining);
        consumed += take;
        remaining -= take;
        onEncoded(piece.subarray(0, take));
        return piece.subarray(0, take);
      },
      async readExact(n: number): Promise<Buffer> {
        const parts: Buffer[] = [];
        let got = 0;
        while (got < n) {
          const piece = await this.nextPiece(n - got);
          if (piece === null) break;
          parts.push(Buffer.from(piece));
          got += piece.length;
        }
        return got === 1 ? parts[0] : Buffer.concat(parts, got);
      },
      async settle() { /* synchronous */ },
    };
  }
  if (codec !== 1) {
    throw new FormatError(REASON.CODEC_UNSUPPORTED, `unsupported codec ${codec}`);
  }

  const queue = new ChunkQueue();
  const inflater = zlib.createInflateRaw();
  let consumed = 0;

  const pumpInput = async (): Promise<void> => {
    try {
      let remaining = payloadLength;
      while (remaining > 0) {
        const piece = await body.nextPiece(Math.min(remaining, 256 * 1024));
        if (piece === null) {
          throw new FormatError(
            REASON.COMPRESSED_DATA_TRUNCATED,
            `deflate stream truncated: payload ended ${remaining} bytes early`,
          );
        }
        consumed += piece.length;
        remaining -= piece.length;
        onEncoded(piece);
        if (!inflater.write(piece)) {
          await new Promise<void>((resolve) => {
            const done = (): void => {
              inflater.off('drain', done);
              inflater.off('close', done);
              resolve();
            };
            inflater.once('drain', done);
            inflater.once('close', done);
          });
        }
        if (inflater.destroyed) return;
      }
      if (!inflater.destroyed) inflater.end();
    } catch (err) {
      inflater.destroy(err as Error);
    }
  };

  const pumpOutput = async (): Promise<void> => {
    try {
      // Iteration completes only for a well-formed stream that reached its
      // final block; a truncated stream rejects.
      for await (const chunk of inflater) {
        await queue.push(chunk as Buffer);
      }
      queue.close();
    } catch (err) {
      queue.fail(classifyInflateError(err as Error));
    }
  };

  // Both pumps run concurrently; the inflater's buffers bound progress.
  const inputDone = pumpInput();
  const outputDone = pumpOutput();

  let current: Buffer = Buffer.alloc(0);
  let pos = 0;
  const nextPiece = async (maxBytes: number): Promise<Buffer | null> => {
    while (pos >= current.length) {
      const next = await queue.next();
      if (next === null) return null;
      current = next;
      pos = 0;
    }
    const take = Math.min(maxBytes, current.length - pos);
    const out = current.subarray(pos, pos + take);
    pos += take;
    return out;
  };
  return {
    get encodedConsumed() {
      return consumed;
    },
    async settle() {
      await Promise.allSettled([inputDone, outputDone]);
    },
    nextPiece,
    async readExact(n: number): Promise<Buffer> {
      const parts: Buffer[] = [];
      let got = 0;
      while (got < n) {
        const piece = await nextPiece(n - got);
        if (piece === null) break;
        parts.push(Buffer.from(piece));
        got += piece.length;
      }
      return got === 1 ? parts[0] : Buffer.concat(parts, got);
    },
  };
}
