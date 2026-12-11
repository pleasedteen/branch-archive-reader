/**
 * Linux /proc memory reporting used by the /health endpoint and by the
 * replay's per-process RSS enforcement. VmHWM is the kernel-maintained peak
 * resident-set size since process start, so sampling it (or reading it once
 * near shutdown) yields the exact peak RSS.
 */
import fs from 'node:fs';

export interface RssSnapshot {
  /** Current resident set size in bytes (VmRSS). */
  rssBytes: number | null;
  /** Peak resident set size in bytes (VmHWM). */
  hwmBytes: number | null;
}

export function readProcStatus(pid: number | 'self' = 'self'): RssSnapshot {
  const file = pid === 'self' ? '/proc/self/status' : `/proc/${pid}/status`;
  try {
    const text = fs.readFileSync(file, 'utf8');
    const rss = /^VmRSS:\s+(\d+)\s+kB/m.exec(text);
    const hwm = /^VmHWM:\s+(\d+)\s+kB/m.exec(text);
    return {
      rssBytes: rss ? Number(rss[1]) * 1024 : null,
      hwmBytes: hwm ? Number(hwm[1]) * 1024 : null,
    };
  } catch {
    return { rssBytes: null, hwmBytes: null };
  }
}

/** /health payload fragment for the service process itself. */
export function selfRssReport(): { rssBytes: number | null; peakRssBytes: number | null } {
  const snap = readProcStatus('self');
  return { rssBytes: snap.rssBytes, peakRssBytes: snap.hwmBytes };
}
