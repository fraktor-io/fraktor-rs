// SPDX-License-Identifier: Apache-2.0
// Loads the approved module through the #751 loader and runs the scenario on the Node
// event loop. Prints the Node report.
// Usage: node run-node.mjs <artifact.wasm> <inventory.json> <approval.json>
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

import { runScenario } from "./scenario.mjs";

const { instantiate } = createRequire(import.meta.url)("../wasm-registration/loader.cjs");
const [artifact, inventory, approval] = process.argv.slice(2);
const report = await runScenario((imports) => instantiate({ artifact, inventory, approval, imports }).exports);
console.log(JSON.stringify({
  runtime: "node",
  node: process.version,
  loader: "tools/wasm-registration/loader.cjs",
  artifactSha256: createHash("sha256").update(readFileSync(artifact)).digest("hex"),
  ...report,
  ok: false,
}));
process.exitCode = report.ok ? 0 : 1;
