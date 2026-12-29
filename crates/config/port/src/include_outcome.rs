// SPDX-License-Identifier: Apache-2.0

//! What an include resolver finds.

use alloc::vec::Vec;

use crate::ConfigSource;

/// The answer of an [`IncludeResolver`](crate::IncludeResolver) that could look for the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncludeOutcome {
  /// The documents of the target. A later one overrides the ones before it.
  ///
  /// A name without an extension can stand for several documents, such as `name.json` and then `name.conf`.
  Found(Vec<ConfigSource>),
  /// There is no such document.
  Missing,
}
