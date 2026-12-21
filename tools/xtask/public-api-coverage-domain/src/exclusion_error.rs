// SPDX-License-Identifier: Apache-2.0

/// Specific reason an exclusion kind was rejected for an API signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExclusionError {
  /// `baseline-gap` applied to an API not present in the pinned initial inventory snapshot.
  NotInBaseline,
  /// `reexport-facade` applied to a declaration other than `pub mod` or `pub use`.
  NotNamespaceOrReexport,
  /// `test-harness` applied to an API outside the testkit crates.
  NotTestkitApi,
}
