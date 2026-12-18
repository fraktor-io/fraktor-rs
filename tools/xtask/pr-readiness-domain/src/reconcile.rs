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
