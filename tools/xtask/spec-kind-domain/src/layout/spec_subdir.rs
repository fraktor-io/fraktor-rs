// SPDX-License-Identifier: Apache-2.0
/// Observed subdirectory directly under `<crate>/specs/`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpecSubdir {
  /// `specs/interface/`
  Interface,
  /// `specs/boundary/`
  Boundary,
  /// `specs/impl/`
  Impl,
  /// Flat (`specs/<file>`), nested (`specs/interface/nested/`), or any other subdirectory.
  Other,
}
