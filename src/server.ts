/**
 * LAB archive HTTP service (Node built-ins only).
 *
 * Routes (all under /api/v1 unless noted):
 *   GET    /health
 *   GET    /
 *   GET    /archives                         list archives + counts + bytes
 *   PUT    /archives/:id/archive              stream-upload a LABARC/1 archive
 *   POST   /archives/:id/archive              alias of PUT
 *   GET    /archives/:id                     archive metadata + versions
 *   DELETE /archives/:id                       remove an archive and its files
 *   GET    /archives/:id/storage              retained-file logical sizes
 *   GET    /archives/:id/versions/:vid       one version status/detail
 *   GET    /archives/:id/versions/:vid/content
 *                                             restored bytes, Range supported
 *   HEAD   .../content                        headers only
 */
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { Store } from './store';
import { ingestArchive } from './ingest';
import { restoreVersion, VersionNotFoundError, VersionUnreadableError, resolveBlockedRootCause } from './content';
import { isValidArchiveId, REASON } from './format';
import {
  diagnoseVersionChunks,
  repairChunk,
  parseChunkIndexSegment,
  RepairHttpError,
} from './repair';

export const SERVICE_VERSION = '1.1.0';
export const MIB = 1024 * 1024;
/** Max raw repair-piece body (a 1 MiB plaintext chunk stays near 1 MiB compressed). */
export const MAX_CHUNK_REPAIR_BODY = 16 * MIB;

interface RangeSpec {
  start: number;
  end: number; // inclusive
}

type RangeDecision =
  | { mode: 'full' }
  | { mode: 'range'; range: RangeSpec }
  | { mode: 'invalid'; code: string; message: string };

function json(res: http.ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const payload = JSON.stringify(body, null, 2);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
    ...headers,
  });
  res.end(payload);
}

function errorJson(res: http.ServerResponse, status: number, code: string, message: string, extra: Record<string, unknown> = {}): void {
  json(res, status, { error: { code, message, ...extra } });
}

function parseNonNegativeInt(value: string | null | undefined): number | null {
  if (value === null || value === undefined || value === '') return null;
  if (!/^\d+$/.test(value)) return Number.NaN;
  const n = Number(value);
  return Number.isSafeInteger(n) && n >= 0 ? n : Number.NaN;
}

/** Collect a raw request body up to maxBytes (used by the chunk repair PUT). */
function readRawBody(req: http.IncomingMessage, maxBytes: number): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const parts: Buffer[] = [];
    let size = 0;
    let settled = false;
    const cleanup = (): void => {
      req.off('data', onData);
      req.off('end', onEnd);
      req.off('error', onError);
      req.off('aborted', onAbort);
    };
    const fail = (err: Error): void => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };
    const onData = (chunk: Buffer): void => {
      size += chunk.length;
      if (size > maxBytes) {
        fail(new RepairHttpError(413, REASON.REPAIR_BODY_TOO_LARGE,
          `repair body exceeds ${maxBytes} bytes`, { maxBytes, received: size }));
        req.destroy();
        return;
      }
      parts.push(chunk);
    };
    const onEnd = (): void => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(Buffer.concat(parts, size));
    };
    const onError = (err: Error): void => fail(err);
    const onAbort = (): void => fail(new Error('client aborted repair request'));
    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
    req.on('aborted', onAbort);
  });
}

/**
 * Resolve a byte range from the Range header or query parameters
 * (`start`, `end` inclusive, or `start` + `length`).
 */
export function resolveRange(req: http.IncomingMessage, url: URL, size: number): RangeDecision {
  const q = url.searchParams;
  if (q.has('start') || q.has('end') || q.has('length')) {
    const start = parseNonNegativeInt(q.get('start')) ?? 0;
    if (Number.isNaN(start)) return { mode: 'invalid', code: 'BAD_RANGE', message: "query 'start' must be a non-negative integer" };
    let end: number;
    if (q.has('length')) {
      const length = parseNonNegativeInt(q.get('length'));
      if (length === null || Number.isNaN(length) || length <= 0) {
        return { mode: 'invalid', code: 'BAD_RANGE', message: "query 'length' must be a positive integer" };
      }
      end = start + length - 1;
    } else {
      const parsedEnd = parseNonNegativeInt(q.get('end'));
      end = parsedEnd === null ? size - 1 : parsedEnd;
      if (Number.isNaN(end)) return { mode: 'invalid', code: 'BAD_RANGE', message: "query 'end' must be a non-negative integer" };
    }
    if (start >= size) return { mode: 'invalid', code: 'RANGE_NOT_SATISFIABLE', message: `start ${start} >= size ${size}` };
    if (end < start) return { mode: 'invalid', code: 'BAD_RANGE', message: `end ${end} < start ${start}` };
    if (end >= size) end = size - 1;
    return { mode: 'range', range: { start, end } };
  }

  const header = req.headers.range;
  if (!header) return { mode: 'full' };
  const match = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
  if (!match) {
    return { mode: 'invalid', code: 'BAD_RANGE', message: `unsupported Range header '${header}' (single bytes range only)` };
  }
  const [, a, b] = match;
  if (a === '' && b === '') {
    return { mode: 'invalid', code: 'BAD_RANGE', message: "empty Range spec 'bytes=-'" };
  }
  if (a === '') {
    // Suffix range: bytes=-N
    const suffix = parseNonNegativeInt(b);
    if (suffix === null || Number.isNaN(suffix) || suffix <= 0) {
      return { mode: 'invalid', code: 'BAD_RANGE', message: `invalid suffix length '${b}'` };
    }
    if (suffix >= size) return { mode: 'range', range: { start: 0, end: size - 1 } };
    return { mode: 'range', range: { start: size - suffix, end: size - 1 } };
  }
  const start = parseNonNegativeInt(a);
  if (start === null || Number.isNaN(start)) {
    return { mode: 'invalid', code: 'BAD_RANGE', message: `invalid range start '${a}'` };
  }
  if (start >= size) return { mode: 'invalid', code: 'RANGE_NOT_SATISFIABLE', message: `range start ${start} >= content size ${size}` };
  let end = b === '' ? size - 1 : parseNonNegativeInt(b);
  if (end === null || Number.isNaN(end)) {
    return { mode: 'invalid', code: 'BAD_RANGE', message: `invalid range end '${b}'` };
  }
  if (end < start) return { mode: 'invalid', code: 'BAD_RANGE', message: `range end ${end} < start ${start}` };
  if (end >= size) end = size - 1; // lenient clamping per RFC 9110
  return { mode: 'range', range: { start, end } };
}

function writeRangeToResponse(
  res: http.ServerResponse,
  write: (start: number, end: number) => Promise<void>,
  start: number,
  end: number,
): Promise<void> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const onClose = (): void => {
      if (!settled) {
        settled = true;
        reject(new Error('client closed the response before the range finished'));
      }
    };
    res.once('close', onClose);
    write(start, end).then(
      () => {
        if (settled) return;
        settled = true;
        res.off('close', onClose);
        resolve();
      },
      (err) => {
        if (settled) return;
        settled = true;
        res.off('close', onClose);
        reject(err);
      },
    );
  });
}

export function createServer(store: Store): http.Server {
  const server = http.createServer((req, res) => {
    // Client aborts can surface as response stream errors; the request handler
    // and range writer already race on 'close'. A no-op listener prevents an
    // aborted socket from crashing the process.
    res.on('error', () => {
      /* client gone */
    });
    handleRequest(req, res, store).catch((err) => {
      // Last-resort guard: never let one request kill the service.
      if (!res.headersSent) {
        errorJson(res, 500, 'INTERNAL_ERROR', (err as Error)?.message ?? 'internal error');
      } else {
        res.destroy();
      }
    });
  });

  server.on('clientError', (err, socket) => {
    try {
      socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
    } catch {
      socket.destroy();
    }
    void err;
  });

  return server;
}

async function handleRequest(req: http.IncomingMessage, res: http.ServerResponse, store: Store): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://127.0.0.1');
  const pathParts = url.pathname.split('/').filter(Boolean);
  const method = req.method ?? 'GET';

  // Basic CORS for local browser review tooling.
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,HEAD,PUT,POST,DELETE,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type,Range');
  res.setHeader('Access-Control-Expose-Headers', 'Content-Range,Accept-Ranges,X-Archive-Id,X-Version-Id,X-Restored-Size');
  if (method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const handleUpload = async (archiveId: string): Promise<void> => {
    if (!isValidArchiveId(archiveId)) {
      errorJson(res, 400, 'BAD_ARCHIVE_ID', 'archive id must match [A-Za-z0-9._-]{1,128}');
      return;
    }
    if (req.headers['content-length'] === '0') {
      errorJson(res, 400, 'EMPTY_UPLOAD', 'request body is empty');
      return;
    }
    try {
      const report = await ingestArchive({ archiveId, stream: req, store });
      if (report.fatal) {
        json(res, 400, report, { 'X-Archive-Id': archiveId });
      } else {
        json(res, 200, report, { 'X-Archive-Id': archiveId });
      }
    } catch (err) {
      // Client disconnect / reset mid-upload: committed versions are already
      // on disk; there is no response to send if the socket is gone.
      if (!res.headersSent) {
        errorJson(res, 500, 'UPLOAD_INTERRUPTED', (err as Error).message);
      } else {
        res.destroy();
      }
    }
  };

  if (method === 'GET' && (url.pathname === '/' || url.pathname === '/index.html')) {
    json(res, 200, {
      service: 'lab-archive-service',
      version: SERVICE_VERSION,
      format: 'LABARC/1 (legacy) + LABARC/2 chunked compression (LCK1)',
      docs: ['docs/FORMAT.md', 'docs/FORMAT2.md', 'docs/API.md'],
      endpoints: [
        'GET /health',
        'GET /api/v1/archives',
        'PUT /api/v1/archives/:id/archive',
        'GET /api/v1/archives/:id',
        'GET /api/v1/archives/:id/storage',
        'GET /api/v1/archives/:id/versions/:vid',
        'GET /api/v1/archives/:id/versions/:vid/content',
        'GET /api/v1/archives/:id/versions/:vid/chunks',
        'PUT /api/v1/archives/:id/versions/:vid/chunks/:index',
      ],
    });
    return;
  }

  if (method === 'GET' && url.pathname === '/health') {
    json(res, 200, { status: 'ok', service: 'lab-archive-service', version: SERVICE_VERSION, time: new Date().toISOString() });
    return;
  }

  if (pathParts[0] !== 'api' || pathParts[1] !== 'v1') {
    errorJson(res, 404, 'NOT_FOUND', `no route for ${method} ${url.pathname}`);
    return;
  }
  const rest = pathParts.slice(2);

  // /api/v1/archives
  if (rest.length === 1 && rest[0] === 'archives' && method === 'GET') {
    const ids = await store.listArchiveIds();
    const archives = [];
    for (const id of ids) {
      const meta = await store.readArchiveMeta(id);
      const versions = await store.listVersionMetas(id);
      const stats = await store.storageStats(id);
      archives.push({
        id,
        label: meta?.label ?? null,
        createdAt: meta?.createdAt ?? null,
        updatedAt: meta?.updatedAt ?? null,
        uploads: meta?.uploads ?? 0,
        versions: versions.length,
        readable: versions.filter((v) => v.status === 'readable').length,
        corrupt: versions.filter((v) => v.status === 'corrupt').length,
        blocked: versions.filter((v) => v.status === 'blocked').length,
        logicalBytes: stats.logicalBytes,
      });
    }
    json(res, 200, { archives });
    return;
  }

  // POST /api/v1/archives?id=<id> (or X-Archive-Id header) — collection alias.
  if (rest.length === 1 && rest[0] === 'archives' && method === 'POST') {
    const id = url.searchParams.get('id') ?? (typeof req.headers['x-archive-id'] === 'string' ? req.headers['x-archive-id'] : null);
    if (!id || !isValidArchiveId(id)) {
      errorJson(res, 400, 'BAD_ARCHIVE_ID', "provide archive id via ?id= or X-Archive-Id header ([A-Za-z0-9._-]{1,128})");
      return;
    }
    await handleUpload(id);
    return;
  }

  // /api/v1/archives/:id/...
  if (rest.length >= 1 && rest[0] === 'archives') {
    const archiveId = rest[1];
    if (!archiveId || !isValidArchiveId(archiveId)) {
      errorJson(res, 400, 'BAD_ARCHIVE_ID', 'archive id must match [A-Za-z0-9._-]{1,128}');
      return;
    }
    const sub = rest.slice(2);

    // Upload: canonical PUT/POST /archives/:id/archive, plus RESTful alias
    // PUT /archives/:id with the raw LABARC/1 body.
    const uploadSubpath = sub.length === 1 && sub[0] === 'archive' && (method === 'PUT' || method === 'POST');
    const uploadBarePut = sub.length === 0 && method === 'PUT';
    if (uploadSubpath || uploadBarePut) {
      await handleUpload(archiveId);
      return;
    }

    // Archive detail
    if (sub.length === 0 && method === 'GET') {
      const meta = await store.readArchiveMeta(archiveId);
      if (!meta) {
        errorJson(res, 404, 'ARCHIVE_NOT_FOUND', `archive '${archiveId}' has no retained state`);
        return;
      }
      const versions = await store.listVersionMetas(archiveId);
      json(res, 200, { archive: meta, versions });
      return;
    }

    // Delete
    if (sub.length === 0 && method === 'DELETE') {
      await store.deleteArchive(archiveId);
      json(res, 200, { deleted: true, archiveId });
      return;
    }

    // Storage accounting
    if (sub.length === 1 && sub[0] === 'storage' && method === 'GET') {
      const meta = await store.readArchiveMeta(archiveId);
      if (!meta) {
        errorJson(res, 404, 'ARCHIVE_NOT_FOUND', `archive '${archiveId}' has no retained state`);
        return;
      }
      const stats = await store.storageStats(archiveId);
      json(res, 200, {
        archiveId,
        logicalBytes: stats.logicalBytes,
        logicalMebibytes: Number((stats.logicalBytes / MIB).toFixed(3)),
        fileCount: stats.fileCount,
        files: stats.files,
      });
      return;
    }

    // /versions/:vid
    if (sub.length === 2 && sub[0] === 'versions' && method === 'GET') {
      const versionId = Number(sub[1]);
      if (!Number.isSafeInteger(versionId) || versionId <= 0) {
        errorJson(res, 400, 'BAD_VERSION_ID', `version id '${sub[1]}' is not a positive integer`);
        return;
      }
      const meta = await store.getVersionMeta(archiveId, versionId);
      if (!meta) {
        errorJson(res, 404, 'VERSION_NOT_FOUND', `archive '${archiveId}' has no version ${versionId}`);
        return;
      }
      const rootCause = meta.status === 'blocked' ? await resolveBlockedRootCause(store, archiveId, meta) : null;
      json(res, 200, { version: meta, rootCause });
      return;
    }

    // GET /versions/:vid/chunks — per-chunk diagnosis for a LABARC/2 chunked FULL.
    if (sub.length === 3 && sub[0] === 'versions' && sub[2] === 'chunks' && method === 'GET') {
      const versionId = Number(sub[1]);
      if (!Number.isSafeInteger(versionId) || versionId <= 0) {
        errorJson(res, 400, 'BAD_VERSION_ID', `version id '${sub[1]}' is not a positive integer`);
        return;
      }
      try {
        const result = await diagnoseVersionChunks(store, archiveId, versionId);
        const d = result.diagnosis;
        json(res, 200, {
          archiveId,
          versionId,
          version: result.meta,
          diagnosis: d,
          repair: d.firstBadIndex !== null && !d.ok
            ? {
                method: 'PUT',
                path: `/api/v1/archives/${archiveId}/versions/${versionId}/chunks/${d.firstBadIndex}`,
                body: 'raw replacement compressed chunk bytes (the same raw-DEFLATE chunk addressed by the directory)',
                acceptedChecks: ['chunk plainLength', 'chunk plainCrc32', 'reassembled restoredSize', 'reassembled contentCrc32'],
              }
            : null,
          revalidated: result.revalidated ?? null,
        });
      } catch (err) {
        if (err instanceof RepairHttpError) {
          errorJson(res, err.status, err.code, err.message, { archiveId, versionId, ...err.extra });
          return;
        }
        throw err;
      }
      return;
    }

    // PUT/POST /versions/:vid/chunks/:index — upload one replacement chunk.
    if (sub.length === 4 && sub[0] === 'versions' && sub[2] === 'chunks' && (method === 'PUT' || method === 'POST')) {
      const versionId = Number(sub[1]);
      const chunkIndex = parseChunkIndexSegment(sub[3]);
      if (!Number.isSafeInteger(versionId) || versionId <= 0) {
        errorJson(res, 400, 'BAD_VERSION_ID', `version id '${sub[1]}' is not a positive integer`);
        return;
      }
      if (chunkIndex === null) {
        errorJson(res, 400, REASON.CHUNK_INDEX_OUT_OF_RANGE, `chunk index '${sub[3]}' is not a non-negative integer`);
        return;
      }
      let candidate: Buffer;
      try {
        candidate = await readRawBody(req, MAX_CHUNK_REPAIR_BODY);
      } catch (err) {
        if (err instanceof RepairHttpError) {
          errorJson(res, err.status, err.code, err.message, { archiveId, versionId, chunkIndex, ...err.extra });
          return;
        }
        throw err;
      }
      try {
        const outcome = await repairChunk(store, archiveId, versionId, chunkIndex, candidate);
        json(res, 200, {
          ok: true,
          archiveId,
          versionId,
          repairedChunk: chunkIndex,
          version: outcome.meta,
          diagnosis: {
            ok: outcome.diagnosis.ok,
            chunkCount: outcome.diagnosis.chunkCount,
            chunkPlainSize: outcome.diagnosis.chunkPlainSize,
            badIndexes: outcome.diagnosis.badIndexes,
            contentCrc32: outcome.diagnosis.contentCrc32,
          },
          rebuilt: outcome.rebuilt,
          revalidated: outcome.revalidated,
        });
      } catch (err) {
        if (err instanceof RepairHttpError) {
          errorJson(res, err.status, err.code, err.message, { archiveId, versionId, chunkIndex, ...err.extra });
          return;
        }
        throw err;
      }
      return;
    }

    // /versions/:vid/content
    if (sub.length === 3 && sub[0] === 'versions' && sub[2] === 'content' && (method === 'GET' || method === 'HEAD')) {
      const versionId = Number(sub[1]);
      if (!Number.isSafeInteger(versionId) || versionId <= 0) {
        errorJson(res, 400, 'BAD_VERSION_ID', `version id '${sub[1]}' is not a positive integer`);
        return;
      }

      let restored;
      try {
        restored = await restoreVersion(store, archiveId, versionId);
      } catch (err) {
        if (err instanceof VersionNotFoundError) {
          errorJson(res, 404, 'VERSION_NOT_FOUND', err.message);
          return;
        }
        if (err instanceof VersionUnreadableError) {
          const rootCause = err.meta.status === 'blocked'
            ? await resolveBlockedRootCause(store, archiveId, err.meta)
            : null;
          errorJson(res, 409, 'VERSION_NOT_READABLE', err.message, {
            archiveId,
            versionId,
            status: err.meta.status,
            reason: err.meta.reason ?? null,
            blockedBy: err.meta.blockedBy ?? null,
            rootCause,
          });
          return;
        }
        throw err;
      }

      const { meta, content } = restored;
      const decision = resolveRange(req, url, meta.restoredSize);
      const baseHeaders: Record<string, string> = {
        'Content-Type': 'application/octet-stream',
        'Accept-Ranges': 'bytes',
        'X-Archive-Id': archiveId,
        'X-Version-Id': String(versionId),
        'X-Restored-Size': String(meta.restoredSize),
        'X-Version-Status': meta.status,
        ETag: `"labarc-${archiveId}-${versionId}-${(meta.contentCrc32 >>> 0).toString(16)}"`,
        'Cache-Control': 'no-store',
      };

      if (decision.mode === 'invalid') {
        const status = decision.code === 'RANGE_NOT_SATISFIABLE' ? 416 : 400;
        const rangeHeader = { 'Content-Range': `bytes */${meta.restoredSize}` };
        if (method === 'HEAD') {
          res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', ...rangeHeader });
          res.end();
        } else {
          json(res, status, { error: { code: decision.code, message: decision.message } }, rangeHeader);
        }
        return;
      }

      if (decision.mode === 'full') {
        res.writeHead(200, { ...baseHeaders, 'Content-Length': String(meta.restoredSize) });
        if (method === 'HEAD') {
          res.end();
          return;
        }
        await writeRangeToResponse(res, (s, e) => content.writeRange(res, s, e + 1), 0, meta.restoredSize - 1);
        res.end();
        return;
      }

      const { start, end } = decision.range;
      res.writeHead(206, {
        ...baseHeaders,
        'Content-Length': String(end - start + 1),
        'Content-Range': `bytes ${start}-${end}/${meta.restoredSize}`,
      });
      if (method === 'HEAD') {
        res.end();
        return;
      }
      await writeRangeToResponse(res, (s, e) => content.writeRange(res, s, e + 1), start, end);
      res.end();
      return;
    }
  }

  errorJson(res, 404, 'NOT_FOUND', `no route for ${method} ${url.pathname}`);
}

function main(): void {
  const dataDir = process.env.LAB_ARCHIVE_DATA_DIR ?? require('node:path').join(process.cwd(), 'data');
  const host = process.env.HOST ?? '127.0.0.1';
  const port = Number(process.env.PORT ?? 8787);
  const store = new Store(dataDir);
  const server = createServer(store);

  server.listen(port, host, () => {
    const addr = server.address() as AddressInfo | null;
    const actualPort = addr && typeof addr === 'object' ? addr.port : port;
    // Machine-readable ready marker consumed by the replay orchestrator.
    console.log(`LAB_ARCHIVE_READY ${JSON.stringify({ port: actualPort, host, dataDir: store.rootDir })}`);
    console.log(`lab-archive service listening on http://${host}:${actualPort} (data: ${store.rootDir})`);
  });

  const shutdown = (signal: string): void => {
    console.log(`received ${signal}, shutting down`);
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(1), 5000).unref();
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

if (require.main === module) {
  main();
}
