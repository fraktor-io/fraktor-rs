// SPDX-License-Identifier: Apache-2.0
//! Decision for one `pr-readiness merge-group` run.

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
