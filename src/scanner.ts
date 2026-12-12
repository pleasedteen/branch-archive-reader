/**
 * Shared streaming frame reader for LABARC/1 archives.
 *
 * The same reader drives both:
 *   - the online service ingest path (StreamByteSource over the HTTP body), and
 *   - the offline `labarc inspect` tool (FileByteSource over a local file),
 * so classification of damaged records is identical on both sides.
 *
 * Frames are parsed incrementally:
 *
 *   prefix (4) -> header (56) -> payload chunks (streamed to the sink as they
 *   arrive) -> trailer (4).
 *
 * A FrameSink receives the parsed header once, then zero or more fixed-size
 * payload chunks, then either onFrameEnd (with the trailer) or onShort (the
 * source ended inside the frame). Payload bytes are never accumulated into a
 * frame-sized buffer, so a 256 MiB FULL record flows through in ~256 KiB pieces
 * and neither process ever holds the whole record in memory.
 *
 * Resynchronization
 * -----------------
 * A length-prefixed stream loses its frame boundary only when one frame is
 * physically short. When a read hits the source end inside a frame the reader
 * scans forward within a bounded window for the next plausible frame prefix (a
 * well-formed 56-byte record header whose self-CRC validates and whose declared
 * length is consistent), moves the cursor there and continues parsing.
 *
 * The two ambiguous tail failures of a record whose body ends 0..3 bytes
 * early are distinguished by whether resynchronization finds a successor:
 *
 *   - a next frame is locatable  -> MISSING_TRAILER_CHECKSUM (the record is
 *     complete enough to identify and blame; subsequent records continue);
 *   - the source ends first      -> RECORD_TRUNCATED (the upload/file itself
 *     was cut mid last-frame).
 *
 * Memory stays bounded: payload chunks are PAYLOAD_CHUNK-sized and the rolling
 * resync window is capped at RESYNC_WINDOW_CAP.
 */
import {
  FRAME_PREFIX_SIZE,
  MAX_FRAME_LENGTH,
  RECORD_HEADER_CRC_OFFSET,
  RECORD_HEADER_SIZE,
  REASON,
  TRAILER_SIZE,
  parseRecordHeader,
  type RecordHeaderFields,
} from './format';
import { crc32 } from './crc';
import { Crc32Hasher } from './crc';
import type { ByteSource } from './source';

/** Maximum bytes scanned while looking for the next frame boundary. */
export const RESYNC_WINDOW_CAP = 16 * 1024 * 1024;
/** Minimum legal frame body: a 56-byte header (a zero-length payload plus its
 * 4-byte trailer still reaches 60, but the framing floor is the header alone). */
const MIN_FRAME_LENGTH = RECORD_HEADER_SIZE;
/** Payload streaming granularity. */
export const PAYLOAD_CHUNK = 256 * 1024;

export type ShortReason =
  | typeof REASON.MISSING_TRAILER_CHECKSUM
  | typeof REASON.RECORD_TRUNCATED;

/** Sink for the bytes and lifecycle events of one streaming frame parse. */
export interface FrameSink {
  /** Called once the fixed header of a new frame has been read and parsed. */
  onFrameStart(
    sequence: number,
    frameLength: number,
    header: RecordHeaderFields & { headerCrcValid: boolean },
    headerBytes: Buffer,
  ): Promise<void> | void;
  /** Called for every payload chunk (never for the trailer). */
  onPayloadChunk(chunk: Buffer): Promise<void> | void;
  /** Called once after the complete 4-byte trailer has been read. */
  onFrameEnd(sequence: number, trailer: Buffer): Promise<void> | void;
  /**
   * Called when the source ended inside the frame (header or payload/trailer).
   * `partialHeader` is present when the 56-byte header itself was fully read;
   * `resynchronized` tells whether a successor frame was located. Parsing
   * continues at the next frame only when resynchronized is true.
   */
  onShort(event: {
    sequence: number;
    frameLength: number;
    partialHeader: Buffer;
    header?: RecordHeaderFields & { headerCrcValid: boolean };
    reason: ShortReason;
    resynchronized: boolean;
    gapBytes: number;
    /**
     * True when the source ended because the peer disconnected mid-upload
     * rather than the byte stream ending cleanly. A partial frame on an
     * aborted connection is not a published (corrupt) record.
     */
    connectionAborted: boolean;
  }): Promise<void> | void;
  /** A 1..3 byte trailing run that is not a whole frame prefix. */
  onPrefixTruncated(sequence: number, bytes: number): Promise<void> | void;
  /** An implausible frame length; framing cannot continue. */
  onBadPrefix(sequence: number, frameLength: number, message: string): Promise<void> | void;
  /** Clean end of source between frames. */
  onEnd(): Promise<void> | void;
}

export function peekVersionId(body: Buffer): number | undefined {
  if (body.length < 16) return undefined;
  try {
    const id = Number(body.readBigUInt64LE(8));
    return Number.isSafeInteger(id) && id > 0 ? id : undefined;
  } catch {
    return undefined;
  }
}

/** Strong format-specific anchor: a 56-byte header with a valid self-CRC. */
function headerAnchorValid(candidate: Buffer): boolean {
  if (candidate.length < RECORD_HEADER_SIZE) return false;
  if (candidate.readUInt32LE(0) !== RECORD_HEADER_SIZE) return false;
  const storedCrc = candidate.readUInt32LE(RECORD_HEADER_CRC_OFFSET);
  if ((crc32(candidate.subarray(0, RECORD_HEADER_CRC_OFFSET)) >>> 0) !== (storedCrc >>> 0)) return false;
  try {
    parseRecordHeader(candidate);
  } catch {
    return false;
  }
  return true;
}

function declaredFrameLength(buf: Buffer): number | undefined {
  if (buf.length < FRAME_PREFIX_SIZE) return undefined;
  const len = buf.readUInt32LE(0);
  return len >= MIN_FRAME_LENGTH && len <= MAX_FRAME_LENGTH ? len : undefined;
}

export class FrameReader {
  private sequence = 0;
  private totalBytes = 0;
  private stopped = false;
  private frameHasher = new Crc32Hasher();

  constructor(private readonly source: ByteSource) {}

  bytesConsumed(): number {
    return this.totalBytes;
  }

  /** Running CRC over the current frame's header + payload bytes. */
  private pendingFrameCrc(_sequence: number): number {
    return this.frameHasher.digest() >>> 0;
  }

  stop(): void {
    this.stopped = true;
  }

  /** Whether the underlying source ended due to a peer disconnect. */
  private connectionAborted(): boolean {
    const probe = this.source as unknown as { wasAborted?: () => boolean };
    return typeof probe.wasAborted === 'function' ? probe.wasAborted() : false;
  }

  /** Parse the whole source, dispatching lifecycle events to `sink`. */
  async run(sink: FrameSink): Promise<void> {
    let endSignalled = false;
    const finish = async (): Promise<void> => {
      if (!endSignalled) {
        endSignalled = true;
        await sink.onEnd();
      }
    };
    while (!this.stopped) {
      const prefix = await this.source.readExact(FRAME_PREFIX_SIZE);
      this.totalBytes += prefix.buf.length;
      if (prefix.eof && prefix.buf.length === 0) {
        await finish();
        return;
      }
      if (prefix.eof || prefix.buf.length < FRAME_PREFIX_SIZE) {
        this.stopped = true;
        await sink.onPrefixTruncated(this.sequence, prefix.buf.length);
        await finish();
        return;
      }

      const frameLength = prefix.buf.readUInt32LE(0);
      this.sequence += 1;
      const sequence = this.sequence;

      if (frameLength < MIN_FRAME_LENGTH || frameLength > MAX_FRAME_LENGTH) {
        this.stopped = true;
        await sink.onBadPrefix(sequence, frameLength, `implausible frameLength ${frameLength}`);
        await finish();
        return;
      }

      const headerRead = await this.source.readExact(RECORD_HEADER_SIZE);
      this.totalBytes += headerRead.buf.length;
      let header: (RecordHeaderFields & { headerCrcValid: boolean }) | undefined;
      if (!headerRead.eof && headerRead.buf.length === RECORD_HEADER_SIZE) {
        try {
          header = parseRecordHeader(headerRead.buf);
        } catch {
          header = undefined;
        }
      }

      if (headerRead.eof || headerRead.buf.length < RECORD_HEADER_SIZE || !header) {
        // Header itself cut off: no frame can be blamed with parsed fields.
        const resync = headerRead.eof || headerRead.buf.length < RECORD_HEADER_SIZE
          ? await this.findAnchor()
          : null;
        this.stopped = resync === null;
        await sink.onShort({
          sequence,
          frameLength,
          partialHeader: headerRead.buf,
          reason: resync === null ? REASON.RECORD_TRUNCATED : REASON.MISSING_TRAILER_CHECKSUM,
          resynchronized: resync !== null,
          gapBytes: resync ?? 0,
          connectionAborted: this.connectionAborted(),
        });
        if (resync === null) {
          await finish();
          return;
        }
        continue;
      }

      this.frameHasher = new Crc32Hasher();
      this.frameHasher.update(headerRead.buf);
      await sink.onFrameStart(sequence, frameLength, header, headerRead.buf);

      // Stream payload chunks.
      const payloadLength = header.payloadLength;
      let payloadGot = 0;
      let cut = false;
      while (payloadGot < payloadLength) {
        const n = Math.min(PAYLOAD_CHUNK, payloadLength - payloadGot);
        const r = await this.source.readExact(n);
        this.totalBytes += r.buf.length;
        if (r.buf.length > 0) {
          this.frameHasher.update(r.buf);
          await sink.onPayloadChunk(r.buf);
        }
        payloadGot += r.buf.length;
        if (r.eof || r.buf.length < n) {
          cut = true;
          break;
        }
      }

      if (!cut) {
        // The whole payload is present and the cursor sits at the declared
        // trailer offset. Four outcomes are possible:
        //   1. four trailer bytes whose frame CRC matches -> complete, no
        //      matter whether the stream stays open, hits EOF or has a
        //      successor buffered (a matching CRC over the exact header+
        //      payload is itself definitive);
        //   2. four trailer bytes with a WRONG CRC, but a valid next-frame
        //      anchor begins exactly at the declared boundary -> the frame is
        //      complete and merely carries TRAILER_CRC_MISMATCH;
        //   3. a missing/short trailer with a locatable successor ->
        //      MISSING_TRAILER_CHECKSUM and resynchronize;
        //   4. otherwise, at EOF -> RECORD_TRUNCATED.
        const declaredTrailer = frameLength - (RECORD_HEADER_SIZE + payloadLength);
        const probe = await this.source.peekExact(TRAILER_SIZE + 1);
        const haveFour = probe.buf.length >= TRAILER_SIZE && declaredTrailer === TRAILER_SIZE;
        if (haveFour) {
          const trailer = Buffer.from(probe.buf.subarray(0, TRAILER_SIZE));
          const storedFrameCrc = trailer.readUInt32LE(0) >>> 0;
          const actualFrameCrc = this.pendingFrameCrc(sequence);
          const boundaryAnchor =
            storedFrameCrc === actualFrameCrc || (await this.anchorAtOffset(TRAILER_SIZE));
          if (boundaryAnchor) {
            await this.source.consume(TRAILER_SIZE);
            this.totalBytes += TRAILER_SIZE;
            await sink.onFrameEnd(sequence, trailer);
            continue;
          }
        }
        // Short/missing trailer. Do NOT pre-consume trailer bytes: when only
        // part of the trailer physically exists, blindly consuming the declared
        // trailer length would eat into the next frame's prefix and skip it.
        // Leave the cursor at the trailer offset and let findAnchor locate the
        // real next-frame boundary (offset 0 for a fully omitted trailer whose
        // successor starts immediately, or a positive gap otherwise).
        const verdict = await this.resyncFromDeclaredEnd();
        this.stopped = verdict === null;
        await sink.onShort({
          sequence,
          frameLength,
          partialHeader: headerRead.buf,
          header,
          reason: verdict === null ? REASON.RECORD_TRUNCATED : REASON.MISSING_TRAILER_CHECKSUM,
          resynchronized: verdict !== null,
          gapBytes: verdict ?? 0,
          connectionAborted: this.connectionAborted(),
        });
        if (verdict === null) {
          await finish();
          return;
        }
        continue;
      }

      // Payload (or header) physically cut before the declared frame end: try
      // to resynchronize anywhere within the bounded window.
      const gap = await this.findAnchor();
      this.stopped = gap === null;
      await sink.onShort({
        sequence,
        frameLength,
        partialHeader: headerRead.buf,
        header,
        reason: gap === null ? REASON.RECORD_TRUNCATED : REASON.MISSING_TRAILER_CHECKSUM,
        resynchronized: gap !== null,
        gapBytes: gap ?? 0,
        connectionAborted: this.connectionAborted(),
      });
      if (gap === null) {
        await finish();
        return;
      }
    }
  }

  /**
   * Test whether a valid next frame prefix+header begins exactly `offset`
   * bytes ahead of the current cursor (without moving the cursor). Used to
   * tell a complete-but-bad-trailer frame from a physically short frame.
   */
  private async anchorAtOffset(offset: number): Promise<boolean> {
    const need = offset + FRAME_PREFIX_SIZE + RECORD_HEADER_SIZE;
    const peek = await this.source.peekExact(need);
    if (peek.buf.length < need) return false;
    const nextLen = declaredFrameLength(peek.buf.subarray(offset));
    if (nextLen === undefined) return false;
    const hdr = peek.buf.subarray(offset + FRAME_PREFIX_SIZE, offset + FRAME_PREFIX_SIZE + RECORD_HEADER_SIZE);
    // A valid header self-CRC is the strong anchor; accept either trailer
    // convention (with or without the 4-byte trailer) so a successor that
    // itself omits a trailer still counts as a locatable boundary.
    if (!headerAnchorValid(hdr)) return false;
    const withTrailer = RECORD_HEADER_SIZE + hdr.readUInt32LE(36) + TRAILER_SIZE;
    const withoutTrailer = RECORD_HEADER_SIZE + hdr.readUInt32LE(36);
    return nextLen === withTrailer || nextLen === withoutTrailer;
  }

  /**
   * Resynchronize from the trailer offset of a short frame. The cursor still
   * sits at the frame's trailer region; findAnchor scans from there (the
   * successor prefix may start at offset 0 when the trailer was fully omitted,
   * or a few bytes ahead when a partial trailer survived). Returns null at EOF
   * or when no valid anchor lies within the bounded window.
   */
  private async resyncFromDeclaredEnd(): Promise<number | null> {
    if (!(await this.source.hasMore())) return null;
    return this.findAnchor();
  }

  /**
   * Scan forward from the current cursor for the next frame prefix. On success
   * moves the cursor onto the prefix and returns the number of gap bytes
   * skipped relative to the starting cursor; returns null at EOF or when
   * nothing valid lies within the bounded window.
   *
   * The whole window is one bounded peek (at most RESYNC_WINDOW_CAP plus one
   * header), so offsets are always relative to the current cursor and no
   * rolling-window bookkeeping is needed.
   */
  private async findAnchor(): Promise<number | null> {
    const want = RESYNC_WINDOW_CAP + FRAME_PREFIX_SIZE + RECORD_HEADER_SIZE;
    const peek = await this.source.peekExact(want);
    const buf = peek.buf;
    if (buf.length < FRAME_PREFIX_SIZE) return null;
    const limit = buf.length - FRAME_PREFIX_SIZE;
    for (let i = 0; i <= limit; i += 1) {
      const nextLen = declaredFrameLength(buf.subarray(i));
      if (nextLen === undefined) continue;
      if (i + FRAME_PREFIX_SIZE + RECORD_HEADER_SIZE > buf.length) continue;
      const hdr = buf.subarray(i + FRAME_PREFIX_SIZE, i + FRAME_PREFIX_SIZE + RECORD_HEADER_SIZE);
      if (!headerAnchorValid(hdr)) continue;
      const withTrailer = RECORD_HEADER_SIZE + hdr.readUInt32LE(36) + TRAILER_SIZE;
      const withoutTrailer = RECORD_HEADER_SIZE + hdr.readUInt32LE(36);
      if (nextLen !== withTrailer && nextLen !== withoutTrailer) continue;
      if (i > 0) {
        await this.source.consume(i);
        this.totalBytes += i;
      }
      return i;
    }
    return null;
  }
}
