// SPDX-License-Identifier: Apache-2.0
//! Decisions of the Lean proofs job about the runner host's copy of Lean Layer 1 and about the
//! number of Lean threads (#1336). The CLI in `lean-layer1` reads the files; this crate decides.
#![no_std]

/// What the job found at `<store>/<key>`, checked in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Probe {
  /// `<store>/<key>` holds the `KEY` and `DIGEST` files the writer sealed it with.
  pub present:        bool,
  /// `KEY` equals the key the job derived from its own checkout.
  pub key_matches:    bool,
  /// The digest recomputed over the files equals `DIGEST`.
  pub digest_matches: bool,
}

/// Use the host copy, or fall back to the `actions/cache` path and say why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
  Use,
  Missing,
  KeyMismatch,
  DigestMismatch,
}

/// Uses the host copy only when it is present, sealed for this key and unchanged since the seal.
pub fn decide(probe: Probe) -> Decision {
  if !probe.present {
    return Decision::Missing;
  }
  if !probe.key_matches {
    return Decision::KeyMismatch;
  }
  if !probe.digest_matches {
    return Decision::DigestMismatch;
  }
  Decision::Use
}

impl Decision {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Decision::Use => "use",
      | Decision::Missing => "missing",
      | Decision::KeyMismatch => "key-mismatch",
      | Decision::DigestMismatch => "digest-mismatch",
    }
  }
}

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
