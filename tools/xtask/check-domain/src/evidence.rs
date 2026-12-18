// SPDX-License-Identifier: Apache-2.0
use crate::{Attempt, CommitSha, EventKind, EvidenceVerdict, Notification, Phase, Status};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
  pub event: EventKind,
  pub attempt: Attempt,
  pub sha: CommitSha,
  pub id: u64,
}

/// Only a run on main writes the Rust cache: a push, or ci.yml's hourly run (#1217).
pub fn cache_write_allowed(event: EventKind, main: bool) -> bool {
  matches!(event, EventKind::Push | EventKind::Schedule) && main
}

pub fn evidence_verdict(tests: Status, lints: Status) -> EvidenceVerdict {
  match (tests, lints) {
    | (Status::Pass, Status::Pass) => EvidenceVerdict::Accept,
    | _ => EvidenceVerdict::Reject,
  }
}

pub fn bind(expected: Run, actual: Run, current_status: Status) -> Status {
  if expected.id != actual.id
    || expected.sha.0 != actual.sha.0
    || expected.sha.1 != actual.sha.1
    || expected.attempt.0 != actual.attempt.0
    || !matches!(
      (expected.event, actual.event),
      (EventKind::Push, EventKind::Push)
        | (EventKind::PullRequest, EventKind::PullRequest)
        | (EventKind::Dispatch, EventKind::Dispatch)
        | (EventKind::MergeGroup, EventKind::MergeGroup)
        | (EventKind::Schedule, EventKind::Schedule)
    )
  {
    Status::Stale
  } else {
    current_status
  }
}

pub fn advance(current_phase: Phase, msg: Notification) -> Phase {
  match (current_phase, msg) {
    | (Phase::Cancelled | Phase::Failed | Phase::Verified, _) => current_phase,
    | (_, Notification::Cancel) => Phase::Cancelled,
    | (Phase::Planned, Notification::Inventory) => Phase::InventoryVerified,
    | (Phase::InventoryVerified, Notification::Start) => Phase::Running,
    | (Phase::Running, Notification::Tests) => Phase::TestsComplete,
    | (Phase::Running, Notification::Lints) => Phase::LintsComplete,
    | (Phase::TestsComplete, Notification::Lints) | (Phase::LintsComplete, Notification::Tests) => {
      Phase::EvidenceCollected
    },
    | (Phase::EvidenceCollected, Notification::Verify) => Phase::Verified,
    | _ => Phase::Failed,
  }
}
