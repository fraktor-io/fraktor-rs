// SPDX-License-Identifier: Apache-2.0
#![no_std]

/// Facts for a single immutable version transition, in first-parent order.
#[derive(Clone, Copy)]
pub enum Evidence {
  Missing,
  Reserved,
  Complete,
  Conflict,
}
/// Read-only recommendation. Advance only past completed versions.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Decision {
  Tag,
  Publish,
  Advance,
  Reject,
}

/// An incomplete or stale snapshot cannot nominate a commit.
pub fn decide(current: bool, evidence: Evidence) -> Decision {
  if !current {
    return Decision::Reject;
  }
  match evidence {
    | Evidence::Missing => Decision::Tag,
    | Evidence::Reserved => Decision::Publish,
    | Evidence::Complete => Decision::Advance,
    | Evidence::Conflict => Decision::Reject,
  }
}

/// Registry and Git packages do not inherit the identity of a local namesake.
pub fn dependency_allowed(dev: bool, external: bool, local: bool, selected: bool) -> bool {
  dev || (external && !local) || (!external && local && selected)
}

/// Compare exact object IDs, never the event cursor or a tracking branch.
pub fn evidence(tagged: bool, matches: bool, release: bool, verified: bool) -> Evidence {
  match (tagged, matches, release, verified) {
    | (false, false, false, false) => Evidence::Missing,
    | (true, true, false, false) => Evidence::Reserved,
    | (true, true, true, true) => Evidence::Complete,
    | _ => Evidence::Conflict,
  }
}

/// Only stable, increasing versions can enter the release queue.
pub fn ordered(stable: bool, increasing: bool) -> bool {
  stable && increasing
}

/// Completion needs one final release and a matching manifest uploaded by Actions.
pub fn completed(
  final_release: bool,
  trusted_author: bool,
  unique_manifest: bool,
  correct_label: bool,
  uploaded_by_actions: bool,
) -> bool {
  final_release && trusted_author && unique_manifest && correct_label && uploaded_by_actions
}

/// Only publishable library members in crates/ participate in the plan.
pub fn eligible(under_crates: bool, library: bool, public: bool) -> bool {
  under_crates && library && public
}

/// Only the first outstanding bump can be nominated, regardless of the event cursor.
pub fn oldest(current: bool, entries: &[Evidence]) -> (Decision, usize) {
  if !current {
    return (Decision::Reject, 0);
  }
  for (index, entry) in entries.iter().enumerate() {
    let action = decide(current, *entry);
    if action != Decision::Advance {
      return (action, index);
    }
  }
  (Decision::Advance, entries.len())
}
/// Job cleanup and token expiry are independent hard limits.
pub fn within_window(now: u64, job: u64, token: u64, reserve: u64) -> bool {
  reserve > 0 && now < token && now < job.saturating_sub(reserve)
}
/// First unattempted crate. Unknown attempts may only be reconciled.
pub fn unsent(index: u64, count: u64, receipt: bool, started: bool) -> Option<u64> {
  if !receipt || index >= count {
    return None;
  }
  let first = if started { index + 1 } else { index };
  if first < count {
    Some(first)
  } else {
    None
  }
}
/// Approval must be independently attributed and bound to this draft and manifest.
pub fn recoverable(authored: bool, admin: bool, independent: bool, bound: bool) -> bool {
  authored && admin && independent && bound
}
/// Stderr can be empty when a command fails.
pub fn succeeded(status: i64) -> bool {
  status == 0
}
/// A manual dispatch must not displace a pending first attempt.
pub fn preserve_pending(pending: bool, manual: bool) -> bool {
  pending && manual
}
/// Inherited local entries advance. Fixed and externally sourced entries stay unchanged.
pub fn advances(local: bool, inherits: bool) -> bool {
  local && inherits
}

/// Confirmation binds the registry object to this immutable upload.
pub fn confirmed(origin: bool, checksum: bool, available: bool) -> bool {
  origin && checksum && available
}
/// The grant is no longer current at its expiry instant.
pub fn fresh(issued: u64, now: u64, expires: u64) -> bool {
  issued <= now && now < expires
}

/// A reservation has no digest. Completion requires a prior reservation and a bound digest.
pub fn receipt_valid(prior_reservation: bool, completed: bool, digest_present: bool, bound: bool) -> bool {
  if completed {
    prior_reservation && digest_present && bound
  } else {
    !prior_reservation && !digest_present
  }
}

/// A query may reconcile only the artifact at the pinned manifest position.
pub fn intent_matches(count: bool, name: bool, version: bool, digest: bool) -> bool {
  count && name && version && digest
}
