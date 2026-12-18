// SPDX-License-Identifier: Apache-2.0
// Hosts the module on the Node event loop and runs three generations in one instance:
// a normal run, a stop with queued work and a pending timer, and a recreation that
// receives stale callbacks of the earlier generations. Prints one JSON report.
// Usage: node run-node.mjs <path to wasm_browser_prototype.wasm>
import { readFileSync } from "node:fs";

const DELAY_MS = 30;
const started = performance.now();
const timers = new Map();
const generations = new Map();
const pumpChannel = new MessageChannel();
const requested = new Set();
let exports;

const at = () => Math.round((performance.now() - started) * 1000) / 1000;
function record(generation) {
  if (!generations.has(generation)) {
    generations.set(generation, { generation, events: [], pumps: 0, tokens: [], timersCleared: 0, timersFired: 0, released: 0 });
  }
  return generations.get(generation);
}
const log = (generation, event) => record(generation).events.push(`${at()} ${event}`);

function release(generation) {
  for (const [key, handle] of timers) {
    if (key.startsWith(`${generation}:`)) {
      clearTimeout(handle);
      timers.delete(key);
      record(generation).released++;
    }
  }
}

pumpChannel.port1.onmessage = () => {
  const due = [...requested];
  requested.clear();
  for (const generation of due) {
    record(generation).pumps++;
    if (exports.pump(generation) === 1) {
      release(generation);
      log(generation, "terminated");
      record(generation).finish();
    }
  }
};
const env = {
  host_now_ms: () => performance.now(),
  host_random_u64: () => crypto.getRandomValues(new BigInt64Array(1))[0],
  host_request_pump: (generation) => {
    if (requested.size === 0) pumpChannel.port2.postMessage(null);
    requested.add(generation);
  },
  host_set_timer: (generation, token, millis) => {
    record(generation).tokens.push(token);
    log(generation, `set timer ${token} for ${millis.toFixed(3)} ms`);
    timers.set(`${generation}:${token}`, setTimeout(() => {
      timers.delete(`${generation}:${token}`);
      record(generation).timersFired++;
      log(generation, `timer ${token} answered ${exports.on_timer(generation, token)}`);
    }, millis));
  },
  host_clear_timer: (generation, token) => {
    record(generation).timersCleared++;
    clearTimeout(timers.get(`${generation}:${token}`));
    timers.delete(`${generation}:${token}`);
  },
};

// Waits on the event loop until `condition` holds, or fails after five seconds.
async function until(condition, what) {
  const deadline = performance.now() + 5000;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
function create(generation) {
  const done = new Promise((resolve) => (record(generation).finish = resolve));
  if (exports.create(generation, DELAY_MS) !== 1) throw new Error(`generation ${generation} was refused`);
  log(generation, "created");
  return done;
}
function results(generation) {
  const entry = record(generation);
  delete entry.finish;
  return { ...entry, pongs: exports.pongs(generation), ticks: exports.ticks(generation), earlyTicks: exports.early_ticks(generation) };
}

exports = new WebAssembly.Instance(new WebAssembly.Module(readFileSync(process.argv[2])), { env }).exports;

// Generation 1 exchanges five pings and delivers one tick, then stops.
let done = create(1);
exports.ping(1, 5);
exports.arm_tick(1);
await until(() => exports.pongs(1) === 5 && exports.ticks(1) === 1, "generation 1 to finish its work");
exports.request_stop(1);
log(1, "stop requested");
await done;

// Generation 2 stops while a long exchange is queued and its tick is pending.
done = create(2);
exports.arm_tick(2);
await until(() => record(2).tokens.length > 0, "generation 2 to wait on a host timer");
const armed = [...timers.keys()].filter((key) => key.startsWith("2:"));
exports.ping(2, 1_000_000);
exports.request_stop(2);
log(2, `stop requested with the tick pending, the exchange queued and host timers ${JSON.stringify(armed)} armed`);
await done;

// Generation 3 is created in the same instance and first receives stale callbacks,
// among them a late timer callback for every token generation 2 ever armed.
const tokensOfTwo = record(2).tokens;
const refused = exports.create(2, DELAY_MS) === 0;
done = create(3);
const staleAnswers = [
  ...tokensOfTwo.map((token) => exports.on_timer(2, token)),
  exports.on_timer(1, 0),
  exports.pump(2),
  exports.request_stop(2),
  exports.ping(2, 1),
  exports.arm_tick(1),
];
log(3, `stale callbacks answered ${JSON.stringify(staleAnswers)}`);
exports.ping(3, 5);
exports.arm_tick(3);
await until(() => exports.pongs(3) === 5 && exports.ticks(3) === 1, "generation 3 to finish its work");
exports.request_stop(3);
log(3, "stop requested");
await done;
pumpChannel.port1.close();

const report = {
  runtime: "node",
  node: process.version,
  instance: "one instance, three generations",
  recreateWithOldIdRefused: refused,
  staleCallbacks: staleAnswers.length,
  staleAnswers,
  staleRejections: exports.stale_rejections(),
  openTimers: timers.size,
  generations: [1, 2, 3].map(results),
};
console.log(JSON.stringify(report));
const [one, two, three] = report.generations;
const ok = refused && staleAnswers.every((answer) => answer === 2) && report.staleRejections === staleAnswers.length
  && report.openTimers === 0 && tokensOfTwo.length > 0
  && one.pongs === 5 && one.ticks === 1 && one.earlyTicks === 0
  && two.pongs < 1_000_000 && two.ticks === 0
  && three.pongs === 5 && three.ticks === 1 && three.earlyTicks === 0;
process.exitCode = ok ? 0 : 1;
