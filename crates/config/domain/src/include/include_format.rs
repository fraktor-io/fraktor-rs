// SPDX-License-Identifier: Apache-2.0

//! File formats for an include target (`config` v1.4.9 `HOCON.md:1080-1101`).

/// A supported format of an included document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeFormat {
  /// JSON text in a `.json` file.
  Json,
  /// HOCON text in a `.conf` file.
  Conf,
}

impl IncludeFormat {
  /// Returns the format of an exact name or both formats of a basename in merge order.
  /// Only lowercase `.json` and `.conf` suffixes name a single file.
  #[must_use]
  pub fn probes(target: &[u8]) -> (Self, Option<Self>) {
    if Self::has_suffix(target, b".json") {
      (Self::Json, None)
    } else if Self::has_suffix(target, b".conf") {
      (Self::Conf, None)
    } else {
      (Self::Json, Some(Self::Conf))
    }
  }

  // Aeneas has no model for slice::ends_with.
  fn has_suffix(target: &[u8], suffix: &[u8]) -> bool {
    if target.len() < suffix.len() {
      return false;
    }
    let start = target.len() - suffix.len();
    let mut offset = 0;
    while offset < suffix.len() {
      if target[start + offset] != suffix[offset] {
        break;
      }
      offset += 1;
    }
    offset == suffix.len()
  }
}
