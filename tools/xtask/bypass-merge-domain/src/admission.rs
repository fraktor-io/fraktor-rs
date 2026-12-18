// SPDX-License-Identifier: Apache-2.0

/// State of the pull request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrState {
  Open,
  Merged,
  Closed,
}

/// Whether the head still equals the SHA pinned in the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Head {
  Pinned,
  Moved,
}

/// GitHub mergeability after the bounded re-reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mergeable {
  Yes,
  Conflicting,
  Unknown,
}

/// Review threads. `Incomplete` means the thread pages could not be read in full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threads {
  Resolved,
  Unresolved,
  Incomplete,
}

/// One required core check.
///
/// `Untrusted` is a check of the right name from the wrong app, workflow or event. `Stale` is a
/// check whose suite predates the last ready-for-review event, such as a Draft-era gate result.
/// Only `Success` is green.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Check {
  Success,
  Pending,
  Failed,
  Skipped,
  Missing,
  Untrusted,
  Stale,
}

/// A check that may be absent without blocking, such as the full Quint run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptionalCheck {
  Success,
  Skipped,
  Absent,
  Pending,
  Failed,
}

/// The `merge-hold` label. `Foreign` is a hold without the tool's marker, `Ours` carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
  None,
  Foreign,
  Ours,
}

/// The six core checks every admitted pull request needs green.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoreChecks {
  pub check_tests: Check,
  pub check_lints: Check,
  pub fast_gates: Check,
  pub lean_gate: Check,
  pub quint_gate: Check,
  pub readiness: Check,
}

/// Names one core check in a rejection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Core {
  CheckTests,
  CheckLints,
  FastGates,
  LeanGate,
  QuintGate,
  Readiness,
}

/// The facts of one pull request, read immediately before a decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrSnapshot {
  pub state: PrState,
  pub draft: bool,
  pub base_main: bool,
  pub same_repo: bool,
  pub head: Head,
  pub mergeable: Mergeable,
  pub threads: Threads,
  pub evidence_complete: bool,
  pub any_failed: bool,
  pub core: CoreChecks,
  pub quint_full: OptionalCheck,
  pub hold: Hold,
}

/// Which pull requests the request may bypass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
  pub labelled_ci_or_bug: bool,
  pub allow_non_ci: bool,
}

/// Why a pull request is not admitted. Each reason names a fact of the snapshot that holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
  NotOpen,
  Draft,
  WrongBase,
  Fork,
  HeadMoved,
  Conflict,
  MergeabilityUnknown,
  ThreadsUnresolved,
  EvidenceIncomplete,
  CheckFailed,
  CoreNotGreen(Core),
  QuintFullNotGreen,
  Held,
  NotEligible,
}

/// Admission verdict of one pull request. `AlreadyMerged` makes a rerun a no-op.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  Admit,
  AlreadyMerged,
  Reject(Rejection),
}

/// The first core check, in declaration order, that is not `Success`.
#[must_use]
pub fn first_not_green(checks: &CoreChecks) -> Option<Core> {
  match checks.check_tests {
    | Check::Success => {},
    | _ => return Some(Core::CheckTests),
  }
  match checks.check_lints {
    | Check::Success => {},
    | _ => return Some(Core::CheckLints),
  }
  match checks.fast_gates {
    | Check::Success => {},
    | _ => return Some(Core::FastGates),
  }
  match checks.lean_gate {
    | Check::Success => {},
    | _ => return Some(Core::LeanGate),
  }
  match checks.quint_gate {
    | Check::Success => {},
    | _ => return Some(Core::QuintGate),
  }
  match checks.readiness {
    | Check::Success => None,
    | _ => Some(Core::Readiness),
  }
}

/// Admits a pull request only when every fact allows a bypass merge. The first violated fact
/// names the rejection.
#[must_use]
pub fn judge(facts: &PrSnapshot, policy: &Policy) -> Verdict {
  match facts.state {
    | PrState::Open => {},
    | PrState::Merged => return Verdict::AlreadyMerged,
    | PrState::Closed => return Verdict::Reject(Rejection::NotOpen),
  }
  if facts.draft {
    return Verdict::Reject(Rejection::Draft);
  }
  if !facts.base_main {
    return Verdict::Reject(Rejection::WrongBase);
  }
  if !facts.same_repo {
    return Verdict::Reject(Rejection::Fork);
  }
  match facts.head {
    | Head::Pinned => {},
    | Head::Moved => return Verdict::Reject(Rejection::HeadMoved),
  }
  match facts.mergeable {
    | Mergeable::Yes => {},
    | Mergeable::Conflicting => return Verdict::Reject(Rejection::Conflict),
    | Mergeable::Unknown => return Verdict::Reject(Rejection::MergeabilityUnknown),
  }
  match facts.threads {
    | Threads::Resolved => {},
    | Threads::Unresolved => return Verdict::Reject(Rejection::ThreadsUnresolved),
    | Threads::Incomplete => return Verdict::Reject(Rejection::EvidenceIncomplete),
  }
  if !facts.evidence_complete {
    return Verdict::Reject(Rejection::EvidenceIncomplete);
  }
  if facts.any_failed {
    return Verdict::Reject(Rejection::CheckFailed);
  }
  if let Some(failing) = first_not_green(&facts.core) {
    return Verdict::Reject(Rejection::CoreNotGreen(failing));
  }
  match facts.quint_full {
    | OptionalCheck::Success | OptionalCheck::Skipped | OptionalCheck::Absent => {},
    | OptionalCheck::Pending | OptionalCheck::Failed => return Verdict::Reject(Rejection::QuintFullNotGreen),
  }
  match facts.hold {
    | Hold::None | Hold::Ours => {},
    | Hold::Foreign => return Verdict::Reject(Rejection::Held),
  }
  if policy.labelled_ci_or_bug || policy.allow_non_ci {
    Verdict::Admit
  } else {
    Verdict::Reject(Rejection::NotEligible)
  }
}
