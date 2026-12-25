// SPDX-License-Identifier: Apache-2.0
/// Owning-crate placement verdict for one crate spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwningCrateVerdict {
  /// Owning-crate placement conforms.
  Allowed,
  /// Spec lives in a bundle crate but its single positive replay targets another crate.
  BundleReplayTargetsOther,
  /// Spec lives in a bundle crate with a sibling kernel and no matching module under `bundle/src/`.
  BundleMissingSrcModule,
  /// Non-bundle `boundary`/`impl` spec has a single positive replay targeting another product
  /// crate.
  ReplayTargetsOtherCrate,
}
