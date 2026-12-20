// SPDX-License-Identifier: Apache-2.0

//! Gateway-side bundle constructors for `fraktor-edge`.

use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::EdgeGatewayProxy;

/// Entry point constructing [`EdgeGatewayProxy`] instances for edge gateways.
#[derive(Debug, Clone, Copy, Default)]
pub struct EdgeGatewayBundle;

impl EdgeGatewayBundle {
  /// Constructs a gateway proxy configured with `profile`.
  #[must_use]
  pub const fn proxy(profile: EdgeProfile) -> EdgeGatewayProxy {
    EdgeGatewayProxy::new(profile)
  }

  /// Constructs a gateway proxy configured with [`EdgeProfile::constrained`].
  #[must_use]
  pub const fn constrained_proxy() -> EdgeGatewayProxy {
    EdgeGatewayProxy::new(EdgeProfile::constrained())
  }

  /// Constructs a gateway proxy configured with [`EdgeProfile::standard`].
  #[must_use]
  pub const fn standard_proxy() -> EdgeGatewayProxy {
    EdgeGatewayProxy::new(EdgeProfile::standard())
  }
}
