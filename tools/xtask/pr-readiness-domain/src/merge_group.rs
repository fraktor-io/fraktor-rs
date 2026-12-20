// SPDX-License-Identifier: Apache-2.0
//! Decision for one `pr-readiness merge-group` run.

use crate::verdict::Verdict;

/// What a `pr-readiness merge-group` run does after parsing the event and reading the queued PR.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeGroupOutcome {
  /// The event does not name a valid merge queue PR on main: publish nothing.
  Refuse,
  /// The queued PR evidence could not be read: publish `error` and fail.
  PublishError,
  /// The queued PR evidence was read: publish its review verdict.
  Publish,
}

/// Decides whether a `merge-group` run publishes nothing, publishes `error`, or publishes the
/// review verdict. An event is valid only when both `merge_group.head_sha` and its `head_ref`
/// parse as a main merge queue entry; evidence is readable only when the GraphQL read yields a
/// complete row for that PR.
pub fn decide(event_valid: bool, evidence_read: bool) -> MergeGroupOutcome {
  if !event_valid {
    MergeGroupOutcome::Refuse
  } else if !evidence_read {
    MergeGroupOutcome::PublishError
  } else {
    MergeGroupOutcome::Publish
  }
}

/// How many times a `merge-group` run reads the queued PR's verdict. No later run writes the merge
/// group head, so the run must settle within these reads.
pub const MERGE_GROUP_READS: u32 = 4;

/// What a `merge-group` run does after one read of the queued PR's verdict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeGroupRead {
  /// The verdict is pending and reads remain: read the PR again.
  ReadAgain,
  /// The verdict is success or failure: publish it and exit successfully.
  Publish,
  /// The verdict is error, or still pending on the last read: publish `error` and fail.
  Fail,
}

/// Decides the next step after read number `read` (counted from 1) returned `observed`. A pending
/// verdict never reaches the group head, and an `error` verdict never exits successfully.
pub fn after_read(observed: Verdict, read: u32) -> MergeGroupRead {
  match observed {
    | Verdict::Pending => {
      if read < MERGE_GROUP_READS {
        MergeGroupRead::ReadAgain
      } else {
        MergeGroupRead::Fail
      }
    },
    | Verdict::Error => MergeGroupRead::Fail,
    | Verdict::Success | Verdict::Failure => MergeGroupRead::Publish,
  }
}
