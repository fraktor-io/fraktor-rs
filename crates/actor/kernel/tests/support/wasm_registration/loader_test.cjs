// SPDX-License-Identifier: Apache-2.0
"use strict";

// Fixture records are forged here for negative controls only. A release
// receives its trusted record and independently reviewed names out of band.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { createHash } = require("node:crypto");
const { instantiate } = require("../../../../../../tools/wasm-registration/loader.cjs");

const [dir, opt] = process.argv.slice(2);
const mode = "standard";
assert(["off", "fat"].includes(opt));
const artifact = name => path.join(dir, name + "-" + opt + ".wasm");
const inventory = path.join(__dirname, "expected.json");
const empty = path.join(__dirname, "zero.json");
const approval = path.join(dir, "fixture-approval-" + opt + ".json");
const hash = file => createHash("sha256").update(fs.readFileSync(file)).digest("hex");
const events = [];
const imports = { probe: { observe: event => events.push(event) } };

function fixture(name, list = inventory, changes = {}) {
  const file = artifact(name);
  const record = {
    target: "wasm32-unknown-unknown",
    scheme: "fraktor-loader/v1",
    mode,
    count: list === empty ? 0 : 3,
    artifactSha256: hash(file),
    inventorySha256: hash(list),
    ...changes,
  };
  fs.writeFileSync(approval, JSON.stringify(record));
  return { artifact: file, inventory: list, approval, mode, imports };
}

function refuse(options, reason) {
  events.length = 0;
  assert.throws(() => instantiate(options), reason);
  assert.deepEqual(events, []);
}

function checkStream(instance) {
  function frame(text) {
    const bytes = Buffer.from(text, "ascii");
    assert.equal(bytes.length, 8);
    return instance.exports.stream_frame(bytes.readUInt32LE(0), bytes.readUInt32LE(4));
  }
  for (const text of ['{"n":12}', '{"x":97}']) {
    assert.equal(frame(text), Buffer.from(text).readBigInt64LE(0));
  }
  assert.equal(frame('{"n":123'), 0n);
  assert.equal(frame('!invalid'), -1n);
  console.log(mode, opt, "stream framing verified", "two frames, incomplete, invalid");
}

function run(instance, expected) {
  for (let attempt = 0; attempt < 2; attempt++) {
    events.length = 0;
    assert.equal(instance.exports.start(), 1, "serialization must be registered");
    if (typeof instance.exports.stream_frame === "function") {
      checkStream(instance);
    }
    assert.deepEqual(events.sort(), expected);
  }
}

for (const name of ["good", "reverse", "split"]) run(instantiate(fixture(name)), [1, 2, 3, 4]);
refuse({ ...fixture("good"), approval: undefined }, /missing input/);
refuse({ ...fixture("good"), inventory: undefined }, /missing input/);
refuse(fixture("good", inventory, { target: "wasm32-wasi" }), /target/);
refuse(fixture("good", inventory, { scheme: "fraktor-loader\/v0" }), /scheme/);
refuse({ ...fixture("good"), mode: "unknown" }, /mode/);
refuse({ ...fixture("good"), inventory: empty }, /inventory digest/);
refuse({ ...fixture("good"), imports: { ...imports, fraktor_loader_v1: {} } }, /reserved/);
refuse(fixture("reserved"), /reserved loader import/);
refuse(fixture("omitted"), /exactly one/);
refuse(fixture("duplicate"), /duplicate/);
refuse(fixture("partial"), /differ/);
refuse(fixture("empty"), /differ/);
refuse(fixture("empty", empty, { count: undefined }), /count/);
run(instantiate(fixture("empty", empty)), []);

// Unlike split, lost omits the second entry from both collection paths.
refuse({ ...fixture("good"), artifact: artifact("lost") }, /artifact digest/);
events.length = 0;
const lost = instantiate(fixture("lost"));
assert.throws(() => lost.exports.start(), WebAssembly.RuntimeError);
assert.deepEqual(events, []);

events.length = 0;
const uninitialized = instantiate(fixture("manual"));
assert.throws(() => uninitialized.exports.start(), WebAssembly.RuntimeError);
assert.deepEqual(events, []);
const initialized = instantiate(fixture("manual"));
initialized.exports.initialize();
initialized.exports.initialize();
assert.deepEqual(events, []);
run(initialized, [1, 2, 3, 4]);

const reduced = path.join(dir, "one-name.json");
fs.writeFileSync(reduced, '["first::ENTRY","fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER"]');
refuse({ ...fixture("partial"), inventory: reduced }, /inventory digest/);
refuse(fixture("partial", reduced), /count/);
const malformed = path.join(dir, "duplicate.json");
fs.writeFileSync(malformed, '["first::ENTRY","first::ENTRY","fraktor_stream_kernel::kernel::materializer::SYSTEM_MATERIALIZER"]');
refuse(fixture("good", malformed), /duplicate/);

// Two identical section names must not be treated as one. Append a second
// custom section containing just its name to valid final bytes.
const label = Buffer.from("fraktor.extensions.v1");
fs.writeFileSync(artifact("twice"), Buffer.concat([
  fs.readFileSync(artifact("good")), Buffer.from([0, label.length + 1, label.length]), label,
]));
refuse(fixture("twice"), /exactly one/);

// Switch the artifact after verification during import resolution. Even the
// first start must use the original module, never a second read of the path.
fs.copyFileSync(artifact("good"), artifact("swap"));
const swap = fixture("swap");
let changed = false;
swap.imports = {
  get probe() {
    fs.copyFileSync(artifact("partial"), artifact("swap"));
    changed = true;
    return imports.probe;
  },
};
const original = instantiate(swap);
assert(changed);
run(original, [1, 2, 3, 4]);
refuse(swap, /artifact digest/);

function direct(name) {
  return new WebAssembly.Instance(new WebAssembly.Module(fs.readFileSync(artifact(name))), imports);
}

// Direct instantiation cannot detect an entry missing from both the list and the binary.
run(direct("partial"), [1, 2]);
events.length = 0;
assert.throws(() => direct("omitted").exports.start(), WebAssembly.RuntimeError);
assert.deepEqual(events, []);
console.log(mode, opt, "loader and registration controls passed");
