// SPDX-License-Identifier: Apache-2.0

/// What one run knows about its PR readiness writes on one head SHA.
///
/// GitHub keeps the latest status it accepted, not the latest one the client sent. A write whose
/// response was lost can still land after a later acknowledged write on the same SHA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
  /// No write in this run. The next observation decides.
  Idle,
  /// Every write was acknowledged or observed, and none can still land.
  Settled,
  /// The latest write lost its response and may still land.
  InFlight,
  /// A write was acknowledged after a lost write, which may still land after it.
  Overtakable,
  /// A correction was rejected or not sent. No further write for this SHA in this run.
  Blocked,
}

/// Applies the outcome of one write. An acknowledgement never settles an earlier lost write.
pub fn posted(state: Delivery, acked: bool, correcting: bool) -> Delivery {
  match state {
    | Delivery::Blocked => Delivery::Blocked,
    | Delivery::InFlight | Delivery::Overtakable if acked => Delivery::Overtakable,
    | _ if acked => Delivery::Settled,
    | _ if correcting => Delivery::Blocked,
    | _ => Delivery::InFlight,
  }
}

/// A reread showed the lost write, so it can no longer land later.
pub fn observed(state: Delivery) -> Delivery {
  match state {
    | Delivery::InFlight => Delivery::Settled,
    | other => other,
  }
}

/// Writes stop for the rest of the run once a lost write may overtake an acknowledged one or a
/// correction failed.
pub fn may_send(state: Delivery) -> bool {
  matches!(state, Delivery::Idle | Delivery::Settled | Delivery::InFlight)
}

/// The run must not report success. Runs share no memory, so the next run starts from `Idle` and
/// repairs from what GitHub shows.
pub fn must_repair(state: Delivery) -> bool {
  matches!(state, Delivery::InFlight | Delivery::Overtakable | Delivery::Blocked)
}
