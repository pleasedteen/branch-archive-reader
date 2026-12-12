/**
 * Strict streaming raw-DEFLATE (RFC 1951) inflate.
 *
 * The one-shot `zlib.inflateRawSync` used for small payloads happily ignores
 * bytes that follow a complete deflate stream. The format contract requires
 * the opposite for DELTA payloads: the compressed stream must consume the
 * payload exactly — a single complete trailing byte, even when every CRC is
 * valid, makes the version corrupt (COMPRESSED_TRAILING_BYTES).
 *
 * Node's zlib engine exposes `bytesWritten`, the number of *consumed* input
 * bytes (verified on Node 22: with one trailing byte it equals payloadLength-1
 * once the output stream ends). Truncated streams emit Z_BUF_ERROR /
 * "unexpected end of file", mapped to COMPRESSED_DATA_TRUNCATED like the
 * one-shot path.
 *
 * Backpressure is real: callers `await engine.write(chunk)` and pause when it
 * returns false, so a tiny compressed payload that expands to hundreds of MiB
 * never gets fully materialized on the heap.
 */
import zlib from 'node:zlib';
import { FormatError, REASON } from './format';

export interface StrictInflate {
  engine: zlib.InflateRaw;
  /** Input bytes consumed by the inflate engine so far. */
  consumed(): number;
}

export function createStrictInflateRaw(maxOutputLength?: number): StrictInflate {
  const engine = zlib.createInflateRaw({
    ...(maxOutputLength !== undefined ? { maxOutputLength } : {}),
  });
  return {
    engine,
    consumed: () => engine.bytesWritten,
  };
}

/** Map a raw zlib failure onto the format reason taxonomy. */
export function classifyInflateError(err: unknown): FormatError {
  const e = err as NodeJS.ErrnoException;
  if (e instanceof FormatError) return e;
  if (e.code === 'Z_BUF_ERROR' || /unexpected end of file|buffer error/i.test(e.message ?? '')) {
    return new FormatError(REASON.COMPRESSED_DATA_TRUNCATED, `deflate stream truncated: ${e.message}`);
  }
  return new FormatError(REASON.COMPRESSION_FAILED, `deflate decompression failed: ${e.message}`);
}

/**
 * Pump `payload` chunks into a strict inflate engine, awaiting backpressure.
 * Resolves once the engine has been ended and fully flushed ('finish').
 */
export async function pumpStrictInflate(inf: StrictInflate, payloadChunks: Buffer[]): Promise<void> {
  const { engine } = inf;
  for (const chunk of payloadChunks) {
    if (!engine.write(chunk)) {
      await new Promise<void>((resolve, reject) => {
        engine.once('drain', resolve);
        engine.once('error', reject);
      });
    }
  }
  await new Promise<void>((resolve, reject) => {
    engine.end((err: Error | null) => (err ? reject(err) : resolve()));
  });
}

/**
 * Verify that the inflate engine consumed exactly `payloadLength` input bytes.
 * Call after the engine's output stream has ended.
 */
export function assertExactInflateConsumption(inf: StrictInflate, payloadLength: number): void {
  const consumed = inf.consumed();
  if (consumed > payloadLength) {
    throw new FormatError(
      REASON.COMPRESSION_FAILED,
      `inflate consumed ${consumed} bytes but payload is only ${payloadLength}`,
    );
  }
  if (consumed < payloadLength) {
    throw new FormatError(
      REASON.COMPRESSED_TRAILING_BYTES,
      `compressed stream ended after ${consumed} of ${payloadLength} payload bytes; ` +
        `${payloadLength - consumed} trailing byte(s) present after the stream`,
    );
  }
}
