// SPDX-License-Identifier: Apache-2.0

//! Decisions of the actor-kernel cargo-mutants workflow.

/// Facts the final job reads from the baseline result and the shard outcomes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Findings {
  pub baseline_ok:     bool,
  pub shard_failed:    bool,
  pub shard_missing:   bool,
  pub shard_unexpected: bool,
  pub no_mutants:      bool,
  pub unaccounted:     bool,
  pub timeout:         bool,
  pub missed:          bool,
}

/// Why the aggregated run fails, in the order the final job checks it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
  BaselineFailed,
  ShardFailed,
  MissingShard,
  UnexpectedShard,
  NoMutants,
  Unaccounted,
  Timeout,
  Missed,
}

/// The first fault of an aggregated cargo-mutants run, or `None` when every
/// shard finished cleanly and no mutant was missed or timed out.
#[must_use]
pub fn fault(f: Findings) -> Option<Fault> {
  if !f.baseline_ok {
    Some(Fault::BaselineFailed)
  } else if f.shard_failed {
    Some(Fault::ShardFailed)
  } else if f.shard_missing {
    Some(Fault::MissingShard)
  } else if f.shard_unexpected {
    Some(Fault::UnexpectedShard)
  } else if f.no_mutants {
    Some(Fault::NoMutants)
  } else if f.unaccounted {
    Some(Fault::Unaccounted)
  } else if f.timeout {
    Some(Fault::Timeout)
  } else if f.missed {
    Some(Fault::Missed)
  } else {
    None
  }
}
