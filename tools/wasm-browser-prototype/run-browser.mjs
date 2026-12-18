// SPDX-License-Identifier: Apache-2.0
// Serves index.html with the approved module, its inventory and its approval record, opens
// it in headless Chrome, and prints the browser report the page writes.
// Usage: node run-browser.mjs <chrome binary> <artifact.wasm> <inventory.json> <approval.json>
import { spawn } from "node:child_process";
import { mkdtempSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { extname, join } from "node:path";

const [chromePath, artifact, inventory, approval] = process.argv.slice(2);
const served = { "/artifact.wasm": artifact, "/inventory.json": inventory, "/approval.json": approval };
const types = { ".html": "text/html", ".mjs": "text/javascript", ".json": "application/json", ".wasm": "application/wasm" };
const pages = new Set(["/index.html", "/browser.mjs", "/scenario.mjs"]);
const server = createServer(async (request, response) => {
  const path = new URL(request.url, "http://localhost").pathname;
  const file = served[path] ?? (pages.has(path) ? join(import.meta.dirname, path) : null);
  if (!file) return response.writeHead(404).end();
  const body = await readFile(file);
  response.writeHead(200, { "content-type": types[extname(path)] ?? "application/octet-stream" }).end(body);
}).listen(0, "127.0.0.1");
await new Promise((resolve) => server.once("listening", resolve));
const page = `http://127.0.0.1:${server.address().port}/index.html`;
const profile = mkdtempSync(join(tmpdir(), "chrome-"));
// Chrome takes its arguments as an array, with no shell in between.
const chromeArguments = ["--headless=new", "--remote-debugging-port=0", "--user-data-dir=" + profile, page];
const chrome = spawn(chromePath, chromeArguments, { stdio: ["ignore", "ignore", "pipe"] });
const endpoint = await new Promise((resolve) => {
  chrome.stderr.on("data", (chunk) => {
    const match = /DevTools listening on (ws:\S+)/.exec(chunk.toString());
    if (match) resolve(match[1]);
  });
});
const http = endpoint.replace("ws://", "http://").replace(/\/devtools.*/, "");
const version = await (await fetch(`${http}/json/version`)).json();
const target = (await (await fetch(`${http}/json/list`)).json()).find((entry) => entry.url === page);
const socket = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve) => socket.addEventListener("open", resolve));
let calls = 0;
function evaluate(expression) {
  const id = ++calls;
  return new Promise((resolve) => {
    socket.addEventListener("message", function answer(event) {
      const reply = JSON.parse(event.data);
      if (reply.id !== id) return;
      socket.removeEventListener("message", answer);
      resolve(reply.result?.result?.value);
    });
    socket.send(JSON.stringify({ id, method: "Runtime.evaluate", params: { expression } }));
  });
}
let text = "running";
for (let attempt = 0; attempt < 300 && (text === "running" || text === undefined); attempt++) {
  await new Promise((resolve) => setTimeout(resolve, 100));
  text = await evaluate("document.getElementById('report')?.textContent");
}
socket.close();
chrome.kill();
server.close();
const report = JSON.parse(text === "running" || text === undefined ? '{"ok":false,"error":"no report"}' : text);
console.log(JSON.stringify({ browser: version.Browser, ...report }));
process.exitCode = report.ok ? 0 : 1;
