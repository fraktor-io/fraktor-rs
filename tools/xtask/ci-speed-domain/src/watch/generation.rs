// SPDX-License-Identifier: Apache-2.0
/// Which baseline is in use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation(pub u32);

impl Generation {
  pub(super) const fn next(self) -> Self {
    Self(self.0.saturating_add(1))
  }
}
