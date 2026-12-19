// SPDX-License-Identifier: Apache-2.0
/// The word after `@status:` on one scenario tag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatusWord {
  ForwardDraft,
  Reviewed,
  /// The opening status of `specs/requirements/`, which traces to Pekko, not to an upstream
  /// library.
  ReverseDraft,
  Other,
}
