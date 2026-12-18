// SPDX-License-Identifier: Apache-2.0
//! Decisions of the Lean proofs job about the number of Lean threads (#1336). The CLI in
//! `lean-layer1` reads the files; this crate decides.
#![no_std]

/// The CPU bandwidth limit of the job's cgroup, as `cpu.max` states it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quota {
  /// `max <period>`: no limit.
  Unlimited,
  /// `<quota> <period>`: `quota` microseconds of CPU time per `period` microseconds.
  Limited { quota: u64, period: u64 },
}

/// `LEAN_NUM_THREADS` for a cgroup quota: the whole CPUs it grants, at least one. `None` leaves
/// Lean's default (one thread per visible core) where nothing limits the job or the period is 0.
pub fn lean_threads(quota: Quota) -> Option<u64> {
  match quota {
    | Quota::Unlimited => None,
    | Quota::Limited { quota, period } => {
      if period == 0 {
        return None;
      }
      let whole = quota / period;
      if whole == 0 {
        Some(1)
      } else {
        Some(whole)
      }
    },
  }
}
