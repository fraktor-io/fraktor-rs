// SPDX-License-Identifier: Apache-2.0
// The host side of the module and the scenario both runtimes run: three generations in
// one instance, namely a normal run, a stop with queued work and a pending timer, and a
// recreation that first receives stale callbacks of the earlier generations. It uses only
// globals that browsers and Node share (performance, crypto, MessageChannel, setTimeout).

const DELAY_MS = 30;
// The deadline of the ask that is answered: far beyond DEADLINE_MS, so its scheduled
// timeout can end within the scenario only because the reply cancelled it.
const ANSWERED_ASK_TIMEOUT_MS = 60_000;
// Every wait of the scenario ends with an error after this long instead of hanging.
const DEADLINE_MS = 5000;

// The JavaScript host: owns the module's timers and pumps, keyed by generation, and keeps
// a per-generation record with an event log.
class Host {
  constructor() {
    this.started = performance.now();
    this.timers = new Map();
    this.generations = new Map();
    this.requested = new Set();
    this.pumpChannel = new MessageChannel();
    this.pumpChannel.port1.onmessage = () => this.pumpRequested();
    this.exports = null;
  }

  record(generation) {
    if (!this.generations.has(generation)) {
      const entry = { generation, events: [], pumps: 0, tokens: [], timersCleared: 0, timersFired: 0, released: 0 };
      this.generations.set(generation, entry);
    }
    return this.generations.get(generation);
  }

  log(generation, event) {
    const at = Math.round((performance.now() - this.started) * 1000) / 1000;
    this.record(generation).events.push(`${at} ${event}`);
  }

  // Stops pumping and drops every timer, so a failed run leaves nothing to keep the process alive.
  close() {
    this.pumpChannel.port1.close();
    for (const handle of this.timers.values()) clearTimeout(handle);
  }

  // Drops whatever the host still holds for a terminated generation.
  release(generation) {
    for (const [key, handle] of this.timers) {
      if (key.startsWith(`${generation}:`)) {
        clearTimeout(handle);
        this.timers.delete(key);
        this.record(generation).released++;
      }
    }
  }

  pumpRequested() {
    const due = [...this.requested];
    this.requested.clear();
    for (const generation of due) {
      this.record(generation).pumps++;
      if (this.exports.pump(generation) === 1) {
        this.release(generation);
        this.log(generation, "terminated");
        this.record(generation).finish();
      }
    }
  }

  imports() {
    const key = (generation, token) => `${generation}:${token}`;
    const env = {
      host_now_ms: () => performance.now(),
      host_random_u64: () => crypto.getRandomValues(new BigInt64Array(1))[0],
      host_request_pump: (generation) => {
        if (this.requested.size === 0) this.pumpChannel.port2.postMessage(null);
        this.requested.add(generation);
      },
      host_set_timer: (generation, token, millis) => {
        this.record(generation).tokens.push(token);
        this.log(generation, `set timer ${token} for ${millis.toFixed(3)} ms`);
        const fire = () => {
          this.timers.delete(key(generation, token));
          this.record(generation).timersFired++;
          this.log(generation, `timer ${token} answered ${this.exports.on_timer(generation, token)}`);
        };
        this.timers.set(key(generation, token), setTimeout(fire, millis));
      },
      host_clear_timer: (generation, token) => {
        this.record(generation).timersCleared++;
        clearTimeout(this.timers.get(key(generation, token)));
        this.timers.delete(key(generation, token));
      },
    };
    return { env };
  }

  // Creates `generation` and resolves when it has terminated.
  create(generation) {
    const done = new Promise((resolve) => (this.record(generation).finish = resolve));
    if (this.exports.create(generation, DELAY_MS) !== 1) throw new Error(`generation ${generation} was refused`);
    this.log(generation, "created");
    return done;
  }

  results(generation) {
    const entry = { ...this.record(generation) };
    delete entry.finish;
    const { exports } = this;
    return {
      ...entry,
      pongs: exports.pongs(generation),
      ticks: exports.ticks(generation),
      earlyTicks: exports.early_ticks(generation),
      askReplies: exports.ask_replies(generation),
      askCancelledTimeouts: exports.ask_cancelled_timeouts(generation),
      askTimeouts: exports.ask_timeouts(generation),
      earlyAskTimeouts: exports.early_ask_timeouts(generation),
      askFailures: exports.ask_failures(generation),
    };
  }
}

// Waits on the event loop until `condition` holds, or fails after five seconds.
async function until(condition, what) {
  const deadline = performance.now() + DEADLINE_MS;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${what} after ${DEADLINE_MS} ms`);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

// Settles like `promise`, or fails once the deadline has passed.
function within(promise, what) {
  let timer;
  const expired = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out waiting for ${what} after ${DEADLINE_MS} ms`)), DEADLINE_MS);
  });
  return Promise.race([promise, expired]).finally(() => clearTimeout(timer));
}

// Exchanges five pings, delivers one tick, completes one typed ask by its timeout and one by its
// reply, whose scheduled timeout must be cancelled, then stops `generation`.
async function finishWork(host, generation, done) {
  const { exports } = host;
  exports.ping(generation, 5);
  exports.arm_tick(generation);
  exports.ask_silent(generation, DELAY_MS);
  exports.ask_answering(generation, ANSWERED_ASK_TIMEOUT_MS);
  const finished = () => exports.pongs(generation) === 5 && exports.ticks(generation) === 1
    && exports.ask_replies(generation) === 1 && exports.ask_cancelled_timeouts(generation) === 1
    && exports.ask_timeouts(generation) === 1;
  await until(finished, `generation ${generation} to finish its work`);
  exports.request_stop(generation);
  host.log(generation, "stop requested");
  await within(done, `generation ${generation} to terminate`);
}

// Plays the three generations on the instantiated module and builds the report.
async function play(host) {
  const { exports } = host;

  await finishWork(host, 1, host.create(1));

  // Generation 2 stops while a long exchange is queued and its tick is pending.
  let done = host.create(2);
  exports.arm_tick(2);
  await until(() => host.record(2).tokens.length > 0, "generation 2 to wait on a host timer");
  const armed = [...host.timers.keys()].filter((key) => key.startsWith("2:"));
  exports.ping(2, 1_000_000);
  exports.request_stop(2);
  host.log(2, `stop requested with the tick pending, the exchange queued and host timers ${JSON.stringify(armed)} armed`);
  await within(done, "generation 2 to terminate");

  // Generation 3 is created in the same instance and first receives stale callbacks,
  // among them a late timer callback for every token generation 2 ever armed.
  const tokensOfTwo = host.record(2).tokens;
  const refused = exports.create(2, DELAY_MS) === 0;
  done = host.create(3);
  const staleAnswers = [
    ...tokensOfTwo.map((token) => exports.on_timer(2, token)),
    exports.on_timer(1, 0),
    exports.pump(2),
    exports.request_stop(2),
    exports.ping(2, 1),
    exports.arm_tick(1),
    exports.ask_silent(1, DELAY_MS),
    exports.ask_answering(2, DELAY_MS),
  ];
  host.log(3, `stale callbacks answered ${JSON.stringify(staleAnswers)}`);
  await finishWork(host, 3, done);
  host.pumpChannel.port1.close();

  const report = {
    instance: "one instance, three generations",
    recreateWithOldIdRefused: refused,
    staleCallbacks: staleAnswers.length,
    staleAnswers,
    staleRejections: exports.stale_rejections(),
    openTimers: host.timers.size,
    pendingPumps: host.requested.size,
    generations: [1, 2, 3].map((generation) => host.results(generation)),
  };
  const [one, two, three] = report.generations;
  const asksHeld = ({ askReplies, askCancelledTimeouts, askTimeouts, earlyAskTimeouts, askFailures }) =>
    askReplies === 1 && askCancelledTimeouts === 1 && askTimeouts === 1 && earlyAskTimeouts === 0 && askFailures === 0;
  const ok = refused && staleAnswers.every((answer) => answer === 2) && report.staleRejections === staleAnswers.length
    && report.openTimers === 0 && report.pendingPumps === 0 && tokensOfTwo.length > 0
    && one.pongs === 5 && one.ticks === 1 && one.earlyTicks === 0
    && two.pongs < 1_000_000 && two.ticks === 0
    && three.pongs === 5 && three.ticks === 1 && three.earlyTicks === 0
    && asksHeld(one) && asksHeld(three);
  return { ...report, ok };
}

// Runs the scenario on the exports `instantiate(imports)` resolves to for the host's
// imports. Resolves to the report, with `ok` telling whether every check held.
export async function runScenario(instantiate) {
  const host = new Host();
  try {
    host.exports = await instantiate(host.imports());
    return await play(host);
  } finally {
    host.close();
  }
}
