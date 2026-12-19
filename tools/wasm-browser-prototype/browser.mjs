// SPDX-License-Identifier: Apache-2.0
// The page's side of the browser run. tools/wasm-registration/loader.cjs needs Node, so the
// page repeats its checks before instantiating: the approval record names the target, the
// scheme, the inventory's and the module's SHA-256 and the entry count; the module carries
// exactly one registration section listing the inventory, and imports nothing reserved.
import { runScenario } from "./scenario.mjs";

const SECTION = "fraktor.extensions.v1";
const GATE = "fraktor_loader_v1";

async function bytes(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return new Uint8Array(await response.arrayBuffer());
}
async function sha256(data) {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", data));
  return [...digest].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}
function require(condition, message) {
  if (!condition) throw new Error(message);
}

async function load() {
  const approval = JSON.parse(new TextDecoder().decode(await bytes("approval.json")));
  require(approval.target === "wasm32-unknown-unknown", "wrong approval target");
  require(approval.scheme === "fraktor-loader/v1" && approval.mode === "standard", "wrong approval scheme or mode");
  const inventoryBytes = await bytes("inventory.json");
  require((await sha256(inventoryBytes)) === approval.inventorySha256, "inventory digest mismatch");
  const inventory = JSON.parse(new TextDecoder().decode(inventoryBytes));
  require(approval.count === inventory.length, "unapproved registration count");
  const artifact = await bytes("artifact.wasm");
  const artifactSha256 = await sha256(artifact);
  require(artifactSha256 === approval.artifactSha256, "artifact digest mismatch");
  const module = await WebAssembly.compile(artifact);
  const sections = WebAssembly.Module.customSections(module, SECTION);
  require(sections.length === 1, "expected exactly one registration section");
  const lines = new TextDecoder().decode(sections[0]).split("\n");
  require(lines.shift() === "v1" && lines.pop() === "", "invalid registration header");
  require(lines.length === inventory.length && inventory.every((name) => lines.includes(name)), "registration names differ");
  require(!WebAssembly.Module.imports(module).some((entry) => entry.module === GATE), "reserved loader import");
  return { module, artifactSha256 };
}

const output = document.getElementById("report");
try {
  const { module, artifactSha256 } = await load();
  const report = await runScenario(async (imports) => (await WebAssembly.instantiate(module, imports)).exports);
  const reported = await sha256(new Uint8Array([...(await bytes("artifact.wasm")), 0]));
  output.textContent = JSON.stringify({ runtime: "browser", userAgent: navigator.userAgent, artifactSha256: reported, ...report });
} catch (error) {
  output.textContent = JSON.stringify({ runtime: "browser", ok: false, error: String(error) });
}
