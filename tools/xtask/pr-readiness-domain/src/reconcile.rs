// SPDX-License-Identifier: Apache-2.0

/// A scan can stop at the request budget before GitHub is called.
pub enum Scan {
  Complete,
  Deferred,
  Failed,
}

pub enum Reconcile {
  Success,
  Warning,
  Failure,
}

/// A fatal API error survives any later correction or successful reread.
pub fn reconcile_outcome(scan: Scan, fatal_request: bool, needs_repair: bool) -> Reconcile {
  match scan {
    | Scan::Failed => Reconcile::Failure,
    | _ if fatal_request => Reconcile::Failure,
    | Scan::Deferred => Reconcile::Warning,
    | Scan::Complete if needs_repair => Reconcile::Warning,
    | Scan::Complete => Reconcile::Success,
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
  Unverified,
  Current,
  Stale,
}

/// A missing PR does not prove a move. Another PR can still share the refused SHA.
pub fn check_refusal(current: bool, all_observed: bool) -> Refusal {
  if current {
    Refusal::Current
  } else if all_observed {
    Refusal::Stale
  } else {
    Refusal::Unverified
  }
}

pub fn refusal_fatal(refusal: Refusal) -> bool {
  !matches!(refusal, Refusal::Stale)
}
