// SPDX-License-Identifier: Apache-2.0
/// The number of a notice. The first notice is 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoticeId(pub u32);

impl NoticeId {
  pub(super) const fn next(self) -> Self {
    Self(self.0.saturating_add(1))
  }
}
