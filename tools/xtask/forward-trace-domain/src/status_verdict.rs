// SPDX-License-Identifier: Apache-2.0
use crate::Status;

/// The decision on the `@status:` tags of one scenario.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatusVerdict {
  Accepted(Status),
  Missing,
  Several,
  /// `reverse-draft` belongs to `specs/requirements/`.
  ReverseDraft,
  Unknown,
}
