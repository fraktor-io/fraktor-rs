// SPDX-License-Identifier: Apache-2.0
"use strict";

const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { TextDecoder } = require("node:util");

const section = "fraktor.extensions.v1";
const gate = "fraktor_loader_v1";
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function requireMatch(condition, message) {
  if (!condition) throw new Error(message);
}

function readOnce(file) {
  requireMatch(typeof file === "string" && file.length > 0, "missing input path");
  // No caller-owned views or shared backing stores cross the approval boundary.
  return new Uint8Array(readFileSync(file));
}

function digest(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

function names(values) {
  requireMatch(Array.isArray(values), "expected an explicit array of names");
  const result = new Set();
  for (const name of values) {
    requireMatch(typeof name === "string" && name.length > 0 && !/[\s\0]/u.test(name), "invalid registration name");
    requireMatch(!result.has(name), "duplicate registration name");
    result.add(name);
  }
  return result;
}

function inspectManifest(module, expected) {
  const sections = WebAssembly.Module.customSections(module, section);
  requireMatch(sections.length === 1, "expected exactly one registration section");
  const lines = decoder.decode(sections[0]).split("\n");
  requireMatch(lines.shift() === "v1" && lines.pop() === "", "invalid registration header");
  const actual = names(lines);
  requireMatch(expected.size === actual.size && [...expected].every(name => actual.has(name)),
    "registration names differ from independent inventory");
}

function instantiate({ artifact, inventory, approval, mode = "standard", imports = {} }) {
  requireMatch(mode === "standard", "invalid loader mode");
  const record = JSON.parse(decoder.decode(readOnce(approval)));
  requireMatch(record?.target === "wasm32-unknown-unknown", "wrong approval target");
  requireMatch(record.scheme === "fraktor-loader/v1" && record.mode === mode, "wrong approval scheme or mode");
  const inventoryBytes = readOnce(inventory);
  requireMatch(digest(inventoryBytes) === record.inventorySha256, "inventory digest mismatch");
  const expected = names(JSON.parse(decoder.decode(inventoryBytes)));
  requireMatch(record.count === expected.size, "unapproved registration count");
  const bytes = readOnce(artifact);
  requireMatch(digest(bytes) === record.artifactSha256, "artifact digest mismatch");
  const module = new WebAssembly.Module(bytes);
  inspectManifest(module, expected);
  requireMatch(!WebAssembly.Module.imports(module).some(entry => entry.module === gate), "reserved loader import");
  requireMatch(!(gate in imports), "reserved loader namespace");
  return new WebAssembly.Instance(module, imports);
}

module.exports = { instantiate };
