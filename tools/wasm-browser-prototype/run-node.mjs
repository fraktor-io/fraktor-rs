// SPDX-License-Identifier: Apache-2.0
// Hosts the module on the Node event loop: owns its timers, pumps it on later turns and prints a report.
// Usage: node run-node.mjs <path to wasm_browser_prototype.wasm>
import { readFileSync } from "node:fs";

const timers = new Map();
const stats = { pumps: 0, timersSet: 0, timersCleared: 0, timersFired: 0, staleTimers: 0, maxTimerMs: 0 };
const pumpChannel = new MessageChannel();
let exports;
let pumpRequested = false;
let finish;
const done = new Promise((resolve) => (finish = resolve));

pumpChannel.port1.onmessage = () => {
  pumpRequested = false;
  stats.pumps++;
  if (exports.pump() === 1) finish();
};
const env = {
  host_now_ms: () => performance.now(),
  host_random_u64: () => new BigInt64Array(crypto.getRandomValues(new BigInt64Array(1)).buffer)[0],
  host_request_pump: () => {
    if (!pumpRequested) {
      pumpRequested = true;
      pumpChannel.port2.postMessage(null);
    }
  },
  host_set_timer: (token, millis) => {
    stats.timersSet++;
    stats.maxTimerMs = Math.max(stats.maxTimerMs, millis);
    timers.set(token, setTimeout(() => {
      timers.delete(token);
      stats.timersFired++;
      if (exports.on_timer(token) !== 1) stats.staleTimers++;
    }, millis));
  },
  host_clear_timer: (token) => {
    stats.timersCleared++;
    clearTimeout(timers.get(token));
    timers.delete(token);
  },
};
const module = new WebAssembly.Module(readFileSync(process.argv[2]));
exports = new WebAssembly.Instance(module, { env }).exports;
const started = performance.now();
exports.start(30, 3);
await done;
pumpChannel.port1.close();
const report = {
  runtime: "node",
  node: process.version,
  ticks: exports.ticks_fired(),
  earlyTicks: exports.early_ticks(),
  terminated: true,
  totalMs: Math.round(performance.now() - started),
  openTimers: timers.size,
  ...stats,
};
console.log(JSON.stringify(report));
process.exitCode = report.ticks === 3 && report.earlyTicks === 0 && report.openTimers === 0 ? 0 : 1;
