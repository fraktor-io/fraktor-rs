// SPDX-License-Identifier: Apache-2.0

//! Shared profile constructors exposed by the `fraktor-edge` bundle.

use fraktor_edge_domain::EdgeProfile;

/// Top-level entry point for `fraktor-edge` profiles.
#[derive(Debug, Clone, Copy, Default)]
pub struct EdgeBundle;

impl EdgeBundle {
  /// Returns the constrained MCU profile (RP2040 264 KiB SRAM defaults).
  #[must_use]
  pub const fn constrained_profile() -> EdgeProfile {
    EdgeProfile::constrained()
  }

  /// Returns the standard edge profile (RP2350 and Wasm edge defaults).
  #[must_use]
  pub const fn standard_profile() -> EdgeProfile {
    EdgeProfile::standard()
  }
}
