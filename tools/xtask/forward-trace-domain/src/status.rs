// SPDX-License-Identifier: Apache-2.0
/// The status of an accepted scenario: `forward-draft` while its slice is open, `reviewed` after
/// the slice merges with every link green.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
  ForwardDraft,
  Reviewed,
}
