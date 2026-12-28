// SPDX-License-Identifier: Apache-2.0

//! Configuration from which the edge entry points are created.

#[cfg(all(feature = "gateway", feature = "tokio"))]
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
#[cfg(all(feature = "gateway", feature = "tokio"))]
use fraktor_edge_adaptor_tokio::{hub::TokioEdgeHub, TokioEdgeGateway};
#[cfg(feature = "client")]
use fraktor_edge_kernel::EdgeClientBridge;
#[cfg(feature = "gateway")]
use fraktor_edge_kernel::EdgeGatewayProxy;
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
#[cfg(all(feature = "gateway", feature = "tokio"))]
use tokio::{net::TcpListener, runtime::Handle};

/// Resource profile and offline policy of an edge session.
///
/// Both ends of a session may use different profiles. The handshake settles on the smaller credit
/// capacity, while the frame size limit is not negotiated and must suit both ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeConfig {
  profile: EdgeProfile,
  offline_policy: EdgeOfflinePolicy,
}

impl EdgeConfig {
  /// Configuration for constrained MCUs such as RP2040, using [`EdgeProfile::constrained`].
  ///
  /// A full offline queue keeps its messages and drops new ones.
  #[must_use]
  pub const fn constrained() -> Self {
    Self { profile: EdgeProfile::constrained(), offline_policy: EdgeOfflinePolicy::DropNewest }
  }

  /// Configuration for RP2350, Wasm, and gateway hosts, using [`EdgeProfile::standard`].
  ///
  /// A full offline queue keeps its messages and drops new ones.
  #[must_use]
  pub const fn standard() -> Self {
    Self { profile: EdgeProfile::standard(), offline_policy: EdgeOfflinePolicy::DropNewest }
  }

  /// Replaces the offline policy.
  #[must_use]
  pub const fn with_offline_policy(mut self, offline_policy: EdgeOfflinePolicy) -> Self {
    self.offline_policy = offline_policy;
    self
  }

  /// Returns the resource profile.
  #[must_use]
  pub const fn profile(&self) -> EdgeProfile {
    self.profile
  }

  /// Returns the offline policy.
  #[must_use]
  pub const fn offline_policy(&self) -> EdgeOfflinePolicy {
    self.offline_policy
  }

  /// Creates the bridge that runs on an edge device.
  #[cfg(feature = "client")]
  #[must_use]
  pub const fn client_bridge(&self) -> EdgeClientBridge {
    EdgeClientBridge::new(self.profile, self.offline_policy)
  }

  /// Creates the proxy that stands for one edge device on a gateway.
  #[cfg(feature = "gateway")]
  #[must_use]
  pub const fn gateway_proxy(&self) -> EdgeGatewayProxy {
    EdgeGatewayProxy::new(self.profile, self.offline_policy)
  }

  /// Creates a single-device Tokio gateway actor description configured with this profile and
  /// offline policy.
  #[cfg(all(feature = "gateway", feature = "tokio"))]
  #[must_use]
  pub fn tokio_gateway(&self, listener: TcpListener, executor: Handle, receiver: ActorRef) -> TokioEdgeGateway {
    TokioEdgeGateway::new(listener, executor, self.profile, self.offline_policy, receiver)
  }

  /// Creates a multi-device Tokio gateway hub description configured with this profile and offline
  /// policy.
  #[cfg(all(feature = "gateway", feature = "tokio"))]
  #[must_use]
  pub fn tokio_gateway_hub(&self, executor: Handle, receiver: ActorRef) -> TokioEdgeHub {
    TokioEdgeHub::new(executor, self.profile, self.offline_policy, receiver)
  }
}
