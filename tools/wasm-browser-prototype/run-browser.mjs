// SPDX-License-Identifier: Apache-2.0
// Serves index.html with the approved module, its inventory and its approval record, opens
// it in headless Chrome, and prints the browser report the page writes.
// Usage: node run-browser.mjs <chrome binary> <artifact.wasm> <inventory.json> <approval.json>
// Every wait ends after WASM_BROWSER_TIMEOUT_MS (default 30000) with a report naming what
// it waited for, instead of hanging.
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { extname, join } from "node:path";

const TIMEOUT_MS = Number(process.env.WASM_BROWSER_TIMEOUT_MS ?? 30_000);
const [chromePath, artifact, inventory, approval] = process.argv.slice(2);
const served = { "/artifact.wasm": artifact, "/inventory.json": inventory, "/approval.json": approval };
const types = { ".html": "text/html", ".mjs": "text/javascript", ".json": "application/json", ".wasm": "application/wasm" };
const pages = new Set(["/index.html", "/browser.mjs", "/scenario.mjs"]);

const sleep = (millis) => new Promise((resolve) => setTimeout(resolve, millis));

// Settles like `promise`, or fails once TIMEOUT_MS has passed.
function within(promise, what) {
  let timer;
  const expired = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out waiting for ${what} after ${TIMEOUT_MS} ms`)), TIMEOUT_MS);
  });
  return Promise.race([promise, expired]).finally(() => clearTimeout(timer));
}

async function json(url) {
  try {
    return await (await fetch(url)).json();
  } catch (error) {
    throw new Error(`failed to read ${url}: ${error.cause?.message ?? error.message}`);
  }
}

function serve() {
  const server = createServer(async (request, response) => {
    const path = new URL(request.url, "http://localhost").pathname;
    const file = served[path] ?? (pages.has(path) ? join(import.meta.dirname, path) : null);
    const body = file && (await readFile(file).catch(() => null));
    if (!body) return response.writeHead(404).end();
    response.writeHead(200, { "content-type": types[extname(path)] ?? "application/octet-stream" }).end(body);
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
}

// Reads Chrome's stderr until the DevTools endpoint appears; a line may arrive in pieces.
function endpointOf(chrome) {
  return new Promise((resolve, reject) => {
    let output = "";
    chrome.stderr.on("data", (chunk) => {
      output += chunk.toString();
      const match = /DevTools listening on (ws:\S+)\r?\n/.exec(output);
      if (match) resolve(match[1]);
    });
    chrome.once("error", (error) => reject(new Error(`Chrome did not start: ${error.message}`)));
    chrome.once("exit", (code, signal) =>
      reject(new Error(`Chrome exited with code ${code ?? signal} before the DevTools endpoint appeared`)),
    );
  });
}

// The page target, polled until Chrome lists it under the page's URL.
async function pageTarget(http, page) {
  for (;;) {
    const target = (await json(`${http}/json/list`)).find((entry) => entry.url === page);
    if (target) return target;
    await sleep(100);
  }
}

// A DevTools session whose calls fail, instead of waiting forever, once the socket closes.
async function connect(url) {
  const socket = new WebSocket(url);
  const pending = new Map();
  let closed = null;
  const fail = (reason) => {
    closed ??= new Error(reason);
    for (const call of pending.values()) call.reject(closed);
    pending.clear();
  };
  socket.addEventListener("close", () => fail("the DevTools socket closed"));
  socket.addEventListener("error", () => fail("the DevTools socket failed"));
  socket.addEventListener("message", (event) => {
    const reply = JSON.parse(event.data);
    const call = pending.get(reply.id);
    if (!call) return;
    pending.delete(reply.id);
    call.resolve(reply.result?.result?.value);
  });
  await new Promise((resolve, reject) => {
    socket.addEventListener("open", resolve, { once: true });
    socket.addEventListener("close", () => reject(closed), { once: true });
  });
  let calls = 0;
  const evaluate = (expression) => {
    if (closed) return Promise.reject(closed);
    const id = ++calls;
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      socket.send(JSON.stringify({ id, method: "Runtime.evaluate", params: { expression } }));
    });
  };
  return { evaluate, close: () => socket.close() };
}

async function run(chrome, page) {
  const endpoint = await within(endpointOf(chrome), "the DevTools endpoint");
  const http = endpoint.replace("ws://", "http://").replace(/\/devtools.*/, "");
  const version = await within(json(`${http}/json/version`), "the browser version");
  const target = await within(pageTarget(http, page), "the page target");
  const session = await within(connect(target.webSocketDebuggerUrl), "the DevTools socket");
  try {
    const report = async () => {
      for (;;) {
        const text = await session.evaluate("document.getElementById('report')?.textContent");
        if (text !== undefined && text !== "running") return text;
        await sleep(100);
      }
    };
    return { browser: version.Browser, ...JSON.parse(await within(report(), "the page report")) };
  } finally {
    session.close();
  }
}

const server = await serve();
const page = `http://127.0.0.1:${server.address().port}/index.html`;
const profile = mkdtempSync(join(tmpdir(), "chrome-"));
// Chrome takes its arguments as an array, with no shell in between.
// Ubuntu 24.04 CI runners restrict unprivileged user namespaces via AppArmor, so Chrome for Testing
// requires --no-sandbox when running under CI.
const chromeArguments = [
  "--headless=new",
  "--remote-debugging-port=0",
  "--disable-gpu",
  "--disable-dev-shm-usage",
  ...(process.env.CI === "true" ? ["--no-sandbox"] : []),
  "--user-data-dir=" + profile,
  page,
];
const chrome = spawn(chromePath, chromeArguments, { stdio: ["ignore", "ignore", "pipe"] });
// Chrome's own stderr names a missing library or a sandbox it cannot set up; a failed run reports
// its last lines.
let chromeStderr = "";
chrome.stderr.on("data", (chunk) => {
  chromeStderr = (chromeStderr + chunk.toString()).slice(-4096);
});
let report;
try {
  report = await run(chrome, page);
} catch (error) {
  const tail = chromeStderr.trim().split("\n").slice(-20).join("\n");
  report = { runtime: "browser", ok: false, error: tail ? `${error.message}\nChrome stderr:\n${tail}` : error.message };
} finally {
  chrome.kill();
  server.close();
}
// The report goes out first, so a profile that cannot be removed never costs the run its report.
console.log(JSON.stringify(report));
process.exitCode = report.ok ? 0 : 1;

// Chrome writes to its profile until it exits, so the profile goes only after the exit, or after
// five seconds if Chrome does not exit.
if (chrome.exitCode === null && chrome.signalCode === null) {
  await new Promise((resolve) => {
    const timer = setTimeout(resolve, 5_000);
    chrome.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}
try {
  rmSync(profile, { recursive: true, force: true, maxRetries: 3 });
} catch (error) {
  console.error(`could not remove the Chrome profile ${profile}: ${error.message}`);
}
