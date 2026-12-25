// SPDX-License-Identifier: Apache-2.0
use crate::layout::OwningCrateVerdict;

/// Combined layout, naming, and owning-crate check result for one crate spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LayoutCheck {
  /// Whether the subdirectory under `specs/` matches the declared `spec-kind`.
  pub subdir_ok:    bool,
  /// Whether the filename suffix matches the declared `spec-kind`.
  pub suffix_ok:    bool,
  /// Owning-crate placement verdict.
  pub owning_crate: OwningCrateVerdict,
}
