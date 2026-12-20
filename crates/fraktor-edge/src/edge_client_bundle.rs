// SPDX-License-Identifier: Apache-2.0

//! Client-side bundle constructors for `fraktor-edge`.

use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::EdgeClientBridge;

/// Entry point constructing [`EdgeClientBridge`] instances for edge devices.
#[derive(Debug, Clone, Copy, Default)]
pub struct EdgeClientBundle;

impl EdgeClientBundle {
  /// Constructs a client bridge configured with `profile`.
  #[must_use]
  pub const fn bridge(profile: EdgeProfile) -> EdgeClientBridge {
    EdgeClientBridge::new(profile)
  }

  /// Constructs a client bridge configured with [`EdgeProfile::constrained`].
  #[must_use]
  pub const fn constrained_bridge() -> EdgeClientBridge {
    EdgeClientBridge::new(EdgeProfile::constrained())
  }

  /// Constructs a client bridge configured with [`EdgeProfile::standard`].
  #[must_use]
  pub const fn standard_bridge() -> EdgeClientBridge {
    EdgeClientBridge::new(EdgeProfile::standard())
  }
}
