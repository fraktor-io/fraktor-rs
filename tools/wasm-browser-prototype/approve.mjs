// SPDX-License-Identifier: Apache-2.0
// Writes the #751 approval record for a built module and its reviewed inventory, as the
// release reviewer of tools/wasm-registration/README.md would. The record is synthetic:
// it approves whatever bytes it is given, so it proves the loader path, not a release.
// Usage: node approve.mjs <artifact.wasm> <inventory.json> <approval.json>
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";

const [artifact, inventory, approval] = process.argv.slice(2);
const digest = (file) => createHash("sha256").update(readFileSync(file)).digest("hex");
const record = {
  scheme: "fraktor-loader/v1",
  target: "wasm32-unknown-unknown",
  mode: "standard",
  count: JSON.parse(readFileSync(inventory, "utf8")).length,
  artifactSha256: digest(artifact),
  inventorySha256: digest(inventory),
};
writeFileSync(approval, `${JSON.stringify(record, null, 2)}\n`);
