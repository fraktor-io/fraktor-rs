// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Pure verdict comparing the Node and headless Chrome reports produced by
//! `tools/wasm-browser-prototype/run-node.mjs` and `run-browser.mjs` (#1718).

extern crate alloc;

use alloc::vec::Vec;

/// Per-generation pong and tick counts observed in a runtime report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationCounts {
  /// Generation identifier.
  pub generation: u32,
  /// Number of pongs observed for the generation.
  pub pongs:      u64,
  /// Number of ticks observed for the generation.
  pub ticks:      u64,
}

/// Fields extracted from a single runtime (Node or browser) report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeReport {
  /// Hex-encoded SHA-256 digest of the Wasm artifact executed by the runtime.
  pub artifact_sha256: Vec<u8>,
  /// Whether the runtime scenario reported overall success.
  pub ok:              bool,
  /// Number of host timers still open at the end of the scenario.
  pub open_timers:     u64,
  /// Number of pump requests still pending at the end of the scenario.
  pub pending_pumps:   u64,
  /// Per-generation pong and tick counts in generation order.
  pub generations:     Vec<GenerationCounts>,
}

/// Verdict comparing the Node and browser reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Both reports pass every check and agree on artifact digest and generation counts.
  Pass,
  /// The Node report has `ok: false`.
  NodeNotOk,
  /// The browser report has `ok: false`.
  BrowserNotOk,
  /// At least one report has an empty artifact SHA-256 digest.
  EmptyArtifactDigest,
  /// The Node and browser reports name different artifact SHA-256 digests.
  ArtifactDigestMismatch,
  /// At least one report left open host timers (`openTimers != 0`).
  OpenTimersRemaining,
  /// At least one report left pending pumps (`pendingPumps != 0`).
  PendingPumpsRemaining,
  /// At least one report recorded zero generations.
  EmptyGenerations,
  /// The Node and browser reports disagree on generation IDs, pong counts, or tick counts.
  GenerationCountsMismatch,
}

/// `a` and `b` hold the same bytes.
pub fn same_bytes(a: &[u8], b: &[u8]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut i = 0;
  while i < a.len() {
    if a[i] != b[i] {
      return false;
    }
    i += 1;
  }
  true
}

/// `a` and `b` have the same length and equal `(generation, pongs, ticks)` at every index.
pub fn same_generations(a: &[GenerationCounts], b: &[GenerationCounts]) -> bool {
  if a.len() != b.len() {
    return false;
  }
  let mut i = 0;
  while i < a.len() {
    if a[i].generation != b[i].generation || a[i].pongs != b[i].pongs || a[i].ticks != b[i].ticks {
      return false;
    }
    i += 1;
  }
  true
}

/// Compares the Node and browser reports and returns `Verdict::Pass` only when both report
/// `ok: true`, name the same non-empty artifact SHA-256, leave zero open timers and zero pending
/// pumps, and record equal non-empty per-generation pong and tick counts.
pub fn check_reports(node: &RuntimeReport, browser: &RuntimeReport) -> Verdict {
  if !node.ok {
    return Verdict::NodeNotOk;
  }
  if !browser.ok {
    return Verdict::BrowserNotOk;
  }
  if node.artifact_sha256.is_empty() || browser.artifact_sha256.is_empty() {
    return Verdict::EmptyArtifactDigest;
  }
  if !same_bytes(&node.artifact_sha256, &browser.artifact_sha256) {
    return Verdict::ArtifactDigestMismatch;
  }
  if node.open_timers != 0 || browser.open_timers != 0 {
    return Verdict::OpenTimersRemaining;
  }
  if node.pending_pumps != 0 || browser.pending_pumps != 0 {
    return Verdict::PendingPumpsRemaining;
  }
  if node.generations.is_empty() || browser.generations.is_empty() {
    return Verdict::EmptyGenerations;
  }
  if !same_generations(&node.generations, &browser.generations) {
    return Verdict::GenerationCountsMismatch;
  }
  Verdict::Pass
}
