// SPDX-License-Identifier: Apache-2.0
/// Whole-lockfile presence and epoch verdict for `docs/verification/spec-layout.lock`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockFileVerdict {
  /// Lockfile presence and epoch are valid.
  Ok,
  /// Base has the layout ratchet lockfile and the working tree deleted it.
  LockGone,
  /// Working tree lockfile downgraded the lock epoch below base.
  EpochDowngrade,
}
