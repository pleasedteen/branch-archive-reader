/**
 * Builds the headline verification archive for cross-entry consistency and the
 * 192 MiB RSS budget:
 *
 *   v1  FULL  256 MiB near-incompressible (RAW)
 *   v2  DELTA small insertion, parent 1        -> readable
 *   v3  FULL  small DEFLATE payload cut so the compressed stream never ends
 *             (outer frame fully formed, valid frame/payload CRCs) -> corrupt
 *   v4  DELTA parent 3                          -> blocked
 *   v5  DELTA good branch parent 1, AFTER v3/v4 -> readable (the key branch)
 *   v6  DELTA parent 5, small replacement       -> readable
 *   v7  frame cut mid-body (no trailer)         -> corrupt/RECORD_TRUNCATED
 *
 * A sidecar JSON records expected verdicts and expected range bytes for the
 * readable side branches, so the harness can check range readback without
 * materializing the 256 MiB oracle in the measuring process.
 */
const fs = require('node:fs');
const path = require('node:path');
const { crc32 } = require('../dist/crc.js');
const {
  CODEC_RAW, CODEC_DEFLATE_RAW, RECORD_HEADER_SIZE, TRAILER_SIZE,
  compressPayload, encodeRecordHeader, recordFrameChunks, writeArchiveHeader,
} = require('../dist/format.js');
const { encodeOps, insertOp, replaceOp } = require('../dist/delta.js');
const { fillRandom } = require('../dist/builder.js');

const OUT_DIR = process.argv[2] || '/tmp/labarc-work';
const ARCHIVE = path.join(OUT_DIR, 'headline.labarc');
const SIDECAR = path.join(OUT_DIR, 'headline.expectations.json');
const FULL_BYTES = 256 * 1024 * 1024;

function deltaPayload(ops, codec = CODEC_DEFLATE_RAW) {
  const opsBytes = encodeOps(ops);
  return { opsBytes, payload: compressPayload(opsBytes, codec, 6) };
}

function frame(header, payload) {
  const c = recordFrameChunks(header, payload);
  return [c.prefix, c.header, c.payload, c.trailer];
}

async function main() {
  fs.mkdirSync(OUT_DIR, { recursive: true });
  const chunks = [writeArchiveHeader('headline consistency + rss', 1700000004000)];
  const expectations = [];
  // range snapshots: versionId -> [{start,end,base64}]
  const ranges = {};

  // ---- v1: 256 MiB RAW near-incompressible FULL ----
  const base = Buffer.allocUnsafe(FULL_BYTES);
  fillRandom(base, 0x9e3779b9);
  const baseCrc = crc32(base) >>> 0;
  chunks.push(...frame({
    recordType: 1, versionId: 1, parentId: 0, restoredSize: base.length,
    codec: CODEC_RAW, payloadLength: base.length, payloadCrc32: baseCrc, contentCrc32: baseCrc,
  }, base));
  expectations.push({ versionId: 1, parentId: 0, recordType: 1, status: 'readable' });
  // Range snapshots from known base offsets.
  ranges[1] = [
    { start: 0, end: 65535, base64: base.subarray(0, 65536).toString('base64') },
    { start: FULL_BYTES - 8192, end: FULL_BYTES - 1, base64: base.subarray(FULL_BYTES - 8192).toString('base64') },
  ];

  // ---- v2: small insertion, parent 1 ----
  const ins2 = Buffer.alloc(4096);
  ins2.write('HEADLINE v2 insertion marker', 0, 'ascii');
  fillRandom(ins2.subarray(30), 0x1002);
  const ops2 = [insertOp(1234567, ins2)];
  const dp2 = deltaPayload(ops2);
  const size2 = base.length + ins2.length;
  // expected content for ranges: compute against a lightweight segmented model
  const { SegmentedContent } = require('../dist/delta.js');
  const c2 = SegmentedContent.fromBuffer(base).applyOps(ops2);
  const crc2 = c2.crc32() >>> 0;
  chunks.push(...frame({
    recordType: 2, versionId: 2, parentId: 1, restoredSize: size2,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp2.payload.length,
    payloadCrc32: crc32(dp2.payload) >>> 0, contentCrc32: crc2,
  }, dp2.payload));
  expectations.push({ versionId: 2, parentId: 1, recordType: 2, status: 'readable' });
  ranges[2] = [
    { start: 1234567, end: 1234567 + ins2.length - 1, base64: c2.slice(1234567, 1234567 + ins2.length).toString('base64') },
    { start: 0, end: 4095, base64: c2.slice(0, 4096).toString('base64') },
  ];

  // ---- v3: FULL whose DEFLATE stream is truncated (frame itself complete) ----
  const c3 = Buffer.alloc(512 * 1024);
  fillRandom(c3, 23);
  const goodP3 = compressPayload(c3, CODEC_DEFLATE_RAW, 6);
  const truncP3 = Buffer.from(goodP3.subarray(0, Math.max(16, goodP3.length - 64)));
  chunks.push(...frame({
    recordType: 1, versionId: 3, parentId: 0, restoredSize: c3.length,
    codec: CODEC_DEFLATE_RAW, payloadLength: truncP3.length,
    payloadCrc32: crc32(truncP3) >>> 0, contentCrc32: crc32(c3) >>> 0,
  }, truncP3));
  expectations.push({ versionId: 3, parentId: 0, recordType: 1, status: 'corrupt', reason: 'COMPRESSED_DATA_TRUNCATED' });

  // ---- v4: valid delta whose parent v3 is corrupt -> blocked ----
  const ops4 = [insertOp(16, Buffer.from('blocked-by-v3', 'ascii'))];
  const dp4 = deltaPayload(ops4);
  chunks.push(...frame({
    recordType: 2, versionId: 4, parentId: 3, restoredSize: c3.length + 13,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp4.payload.length,
    payloadCrc32: crc32(dp4.payload) >>> 0, contentCrc32: 0,
  }, dp4.payload));
  expectations.push({ versionId: 4, parentId: 3, recordType: 2, status: 'blocked', reason: 'PARENT_UNREADABLE', blockedByVersion: 3 });

  // ---- v5: GOOD branch from readable ancestor v1, after the damage ----
  const rep5Old = 256;
  const rep5 = Buffer.alloc(512);
  rep5.write('HEADLINE v5 replaced region', 0, 'ascii');
  fillRandom(rep5.subarray(29), 505);
  const ins5 = Buffer.from('HEADLINE v5 tail insertion bytes!!', 'ascii');
  const ops5 = [replaceOp(1000, rep5Old, rep5), insertOp(4096, ins5)];
  const dp5 = deltaPayload(ops5);
  const c5 = SegmentedContent.fromBuffer(base).applyOps(ops5);
  const crc5 = c5.crc32() >>> 0;
  chunks.push(...frame({
    recordType: 2, versionId: 5, parentId: 1, restoredSize: c5.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp5.payload.length,
    payloadCrc32: crc32(dp5.payload) >>> 0, contentCrc32: crc5,
  }, dp5.payload));
  expectations.push({ versionId: 5, parentId: 1, recordType: 2, status: 'readable' });
  ranges[5] = [
    { start: 1000, end: 1000 + rep5.length - 1, base64: c5.slice(1000, 1000 + rep5.length).toString('base64') },
    { start: 4096, end: 4096 + ins5.length - 1, base64: c5.slice(4096, 4096 + ins5.length).toString('base64') },
  ];

  // ---- v6: good child of the side branch v5 ----
  const ops6 = [insertOp(0, Buffer.from('HEADLINE v6 head insertion!!', 'ascii'))];
  const dp6 = deltaPayload(ops6);
  const c6 = SegmentedContent.fromBuffer(base).applyOps(ops5).applyOps(ops6);
  const crc6 = c6.crc32() >>> 0;
  chunks.push(...frame({
    recordType: 2, versionId: 6, parentId: 5, restoredSize: c6.size,
    codec: CODEC_DEFLATE_RAW, payloadLength: dp6.payload.length,
    payloadCrc32: crc32(dp6.payload) >>> 0, contentCrc32: crc6,
  }, dp6.payload));
  expectations.push({ versionId: 6, parentId: 5, recordType: 2, status: 'readable' });
  ranges[6] = [
    { start: 0, end: 4095, base64: c6.slice(0, 4096).toString('base64') },
    { start: c6.size - 1024, end: c6.size - 1, base64: c6.slice(c6.size - 1024, c6.size).toString('base64') },
  ];

  // ---- v7: frame cut mid-body (header + partial payload, no trailer) ----
  const h7 = {
    recordType: 2, versionId: 7, parentId: 1, restoredSize: base.length + 512,
    codec: CODEC_RAW, payloadLength: 4096, payloadCrc32: 0, contentCrc32: 0,
  };
  const header7 = encodeRecordHeader(h7);
  const frameLength7 = RECORD_HEADER_SIZE + 4096 + TRAILER_SIZE;
  const prefix7 = Buffer.alloc(4);
  prefix7.writeUInt32LE(frameLength7, 0);
  const partial7 = Buffer.alloc(128);
  fillRandom(partial7, 99);
  chunks.push(prefix7, header7, partial7);
  expectations.push({ versionId: 7, parentId: 1, recordType: 2, status: 'corrupt', reason: 'RECORD_TRUNCATED' });

  const total = chunks.reduce((a, c) => a + c.length, 0);
  const fh = await fs.promises.open(ARCHIVE, 'w');
  try {
    for (const c of chunks) await fh.write(c, 0, c.length, null);
  } finally {
    await fh.close();
  }
  fs.writeFileSync(SIDECAR, JSON.stringify({
    archive: path.basename(ARCHIVE),
    totalBytes: total,
    fullBytes: FULL_BYTES,
    expectations,
    ranges,
  }, null, 2));
  console.log(`wrote ${ARCHIVE} (${total} bytes)`);
  console.log(`wrote ${SIDECAR}`);
}

main().catch((e) => { console.error(e); process.exit(1); });
