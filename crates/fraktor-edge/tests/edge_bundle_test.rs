// SPDX-License-Identifier: Apache-2.0

//! Bundle smoke tests for `fraktor-edge`.

use fraktor_edge::EdgeBundle;
use fraktor_edge_domain::EdgeProfile;

#[test]
fn edge_bundle_exposes_profiles() {
  assert_eq!(EdgeBundle::constrained_profile(), EdgeProfile::constrained());
  assert_eq!(EdgeBundle::standard_profile(), EdgeProfile::standard());
}

#[cfg(feature = "client")]
#[test]
fn edge_client_bundle_constructs_bridges() {
  use fraktor_edge::EdgeClientBundle;
  use fraktor_edge_domain::session::EdgeSessionState;

  let constrained = EdgeClientBundle::constrained_bridge();
  assert_eq!(constrained.state(), EdgeSessionState::Disconnected);
  assert_eq!(constrained.profile(), EdgeProfile::constrained());

  let standard = EdgeClientBundle::standard_bridge();
  assert_eq!(standard.profile(), EdgeProfile::standard());

  let custom = EdgeClientBundle::bridge(EdgeProfile::constrained());
  assert_eq!(custom.profile(), EdgeProfile::constrained());
}

#[cfg(feature = "gateway")]
#[test]
fn edge_gateway_bundle_constructs_proxies() {
  use fraktor_edge::EdgeGatewayBundle;
  use fraktor_edge_domain::session::EdgeSessionState;

  let constrained = EdgeGatewayBundle::constrained_proxy();
  assert_eq!(constrained.state(), EdgeSessionState::Disconnected);

  let standard = EdgeGatewayBundle::standard_proxy();
  assert_eq!(standard.state(), EdgeSessionState::Disconnected);

  let custom = EdgeGatewayBundle::proxy(EdgeProfile::constrained());
  assert_eq!(custom.state(), EdgeSessionState::Disconnected);
}
