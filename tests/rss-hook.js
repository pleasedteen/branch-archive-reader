/**
 * Peak-RSS recorder. On process exit it reads the kernel-maintained resident
 * set high-water mark (/proc/self/status VmHWM, in KiB) and writes it to the
 * file named by LAB_RSS_REPORT. VmHWM is the true peak since process start,
 * so no sampling can miss a transient spike (important for a 192 MiB budget).
 */
const fs = require('node:fs');

function report() {
  const out = process.env.LAB_RSS_REPORT;
  if (!out) return;
  let hwmKb = -1;
  try {
    const status = fs.readFileSync('/proc/self/status', 'utf8');
    const m = /^VmHWM:\s+(\d+)\s+kB/m.exec(status);
    if (m) hwmKb = Number(m[1]);
  } catch { /* platform without /proc */ }
  try {
    fs.writeFileSync(out, JSON.stringify({
      pid: process.pid,
      vmHwmKb: hwmKb,
      vmHwmMiB: hwmKb < 0 ? null : Number((hwmKb / 1024).toFixed(2)),
      nodeRssMiB: Number((process.memoryUsage.rss() / 1024 / 1024).toFixed(2)),
    }));
  } catch { /* ignore */ }
}

process.on('exit', report);
process.on('SIGTERM', () => { report(); process.exit(0); });
process.on('SIGINT', () => { report(); process.exit(0); });
