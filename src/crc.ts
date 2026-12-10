/**
 * CRC-32/ISO-HDLC (polynomial 0xEDB88320, reflected), the same variant used by
 * zlib / gzip. Node 22 ships a native `zlib.crc32`; we use it when available and
 * fall back to a table implementation so the code also runs on older runtimes.
 */
import zlib from 'node:zlib';

const CRC_TABLE: Uint32Array = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n += 1) {
    let c = n;
    for (let k = 0; k < 8; k += 1) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[n] = c >>> 0;
  }
  return table;
})();

type NativeCrc32 = (data: Buffer | Uint8Array, value?: number) => number | bigint;

const nativeCrc32: NativeCrc32 | undefined =
  typeof (zlib as unknown as { crc32?: NativeCrc32 }).crc32 === 'function'
    ? (zlib as unknown as { crc32: NativeCrc32 }).crc32
    : undefined;

/** One-shot CRC32. `initial` is the digest returned by a previous call (chaining). */
export function crc32(data: Buffer | Uint8Array, initial = 0): number {
  if (nativeCrc32) {
    const result = nativeCrc32(data, initial >>> 0);
    return Number(typeof result === 'bigint' ? result.toString() : result) >>> 0;
  }
  let crc = (~initial) >>> 0;
  for (let i = 0; i < data.length; i += 1) {
    crc = CRC_TABLE[(crc ^ data[i]) & 0xff] ^ (crc >>> 8);
  }
  return (~crc) >>> 0;
}

/** Streaming CRC32 accumulator. */
export class Crc32Hasher {
  private digestValue = 0;

  update(data: Buffer | Uint8Array): this {
    this.digestValue = crc32(data, this.digestValue);
    return this;
  }

  digest(): number {
    return this.digestValue >>> 0;
  }
}
