// SPDX-License-Identifier: Apache-2.0
/// Runs of one metric counted since the watch began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunCount(pub u32);

impl RunCount {
  /// New runs a verdict needs since the last counted one. A look at the same records confirms
  /// nothing.
  pub const MIN_NEW: u32 = 12;

  /// Whether enough runs arrived since `earlier`. A total that went down counts as no new run.
  pub(super) const fn is_new_since(self, earlier: Self) -> bool {
    self.0 >= earlier.0 && self.0 - earlier.0 >= Self::MIN_NEW
  }
}
