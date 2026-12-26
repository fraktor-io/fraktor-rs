// SPDX-License-Identifier: Apache-2.0
// Checks that the hosts end every wait with a clear error instead of hanging.
// Run with: node --test host_test.mjs
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { runScenario } from "./scenario.mjs";

// Exports of a module whose generations do their work but never terminate.
function neverTerminating() {
  return {
    create: () => 1,
    ping: () => 1,
    arm_tick: () => 1,
    ask_silent: () => 1,
    ask_answering: () => 1,
    request_stop: () => 1,
    pump: () => 0,
    on_timer: () => 0,
    pongs: () => 5,
    ticks: () => 1,
    early_ticks: () => 0,
    ask_replies: () => 1,
    ask_cancelled_timeouts: () => 1,
    ask_timeouts: () => 1,
    early_ask_timeouts: () => 0,
    ask_failures: () => 0,
    stale_rejections: () => 0,
  };
}

test("a generation that never terminates ends the scenario with a timeout", { timeout: 20_000 }, async () => {
  await assert.rejects(runScenario(() => neverTerminating()), /timed out waiting for generation 1 to terminate/);
});

// Runs run-browser.mjs against a stand-in for Chrome written as a shell script.
function runBrowser(chromeScript) {
  const dir = mkdtempSync(join(tmpdir(), "fake-chrome-"));
  const chrome = join(dir, "chrome");
  writeFileSync(chrome, `#!/bin/sh\n${chromeScript}\n`);
  chmodSync(chrome, 0o755);
  const missing = join(dir, "missing");
  const result = spawnSync(process.execPath, ["run-browser.mjs", chrome, missing, missing, missing], {
    cwd: import.meta.dirname,
    env: { ...process.env, WASM_BROWSER_TIMEOUT_MS: "2000" },
    encoding: "utf8",
    timeout: 15_000,
  });
  return { status: result.status, report: JSON.parse(result.stdout || "{}") };
}

test("a browser that never prints its DevTools endpoint times out", { timeout: 20_000 }, () => {
  const { status, report } = runBrowser("exec sleep 30");
  assert.equal(status, 1);
  assert.equal(report.ok, false);
  assert.match(report.error, /timed out waiting for the DevTools endpoint after 2000 ms/);
});

test("a browser that exits before its endpoint is reported as an exit", { timeout: 20_000 }, () => {
  const { status, report } = runBrowser("exit 3");
  assert.equal(status, 1);
  assert.match(report.error, /Chrome exited with code 3 before the DevTools endpoint/);
});

test("an endpoint line split across writes is still read", { timeout: 20_000 }, () => {
  const script = "printf 'DevTools lis' >&2; sleep 0.3; printf 'tening on ws://127.0.0.1:9/devtools/browser/x\\n' >&2; exec sleep 30";
  const { status, report } = runBrowser(script);
  assert.equal(status, 1);
  assert.doesNotMatch(report.error, /DevTools endpoint/);
  assert.match(report.error, /127\.0\.0\.1:9/);
});
