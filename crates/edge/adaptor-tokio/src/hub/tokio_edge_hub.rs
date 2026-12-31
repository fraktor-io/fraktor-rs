// SPDX-License-Identifier: Apache-2.0

//! Description of the multi-device Tokio edge gateway hub actor.

use std::sync::{Arc, Mutex, PoisonError};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, Props};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use rustls::ServerConfig;
use tokio::{net::TcpListener, runtime::Handle};
use tokio_rustls::TlsAcceptor;

use super::{hub_actor::HubActor, EdgeDeviceId, EdgeDisconnectPolicy, EdgePeerInfo};
use crate::link::{AcceptMode, EdgeListener, ListenerLease};

/// Function that authenticates an accepted peer and maps it to an [`EdgeDeviceId`].
pub(crate) type EdgeAuthenticator = Arc<dyn Fn(&EdgePeerInfo) -> Option<EdgeDeviceId> + Send + Sync>;

/// One bound listener owned by a [`TokioEdgeHub`], with the layers it negotiates.
#[derive(Clone)]
struct HubListener {
  listener: EdgeListener,
  mode: AcceptMode,
}

/// Everything the hub actor needs to accept multiple concurrent edge devices across raw TCP, TLS,
/// and WebSocket listeners and host one standard [`ActorRef`] proxy actor per device.
///
/// Each authenticated device is assigned a child proxy actor inside the host actor system. Inbound
/// `EdgeMessage` frames from a device are forwarded to `receiver` with the device's proxy
/// [`ActorRef`] as sender, and cluster actors may send `tell` or `ask` messages directly to that
/// proxy [`ActorRef`] while respecting `fraktor-edge-domain` credit limits and bounded offline
/// buffering.
///
/// Stopping the hub actor stops its child proxy actors (dead-lettering any unsent queued messages and
/// resetting active connections) and closes all listeners. They are closed before a watcher gets
/// `Terminated`, so that the next hub can be bound to the same addresses at once. A restart keeps them.
#[derive(Clone)]
pub struct TokioEdgeHub {
  /// Empty once the hub actor has stopped, even while copies of its recipe live on.
  listeners: Arc<Mutex<Option<Vec<HubListener>>>>,
  pub(crate) executor: Handle,
  pub(crate) profile: EdgeProfile,
  pub(crate) offline_policy: EdgeOfflinePolicy,
  pub(crate) receiver: ActorRef,
  pub(crate) disconnect_policy: EdgeDisconnectPolicy,
  pub(crate) authenticator: EdgeAuthenticator,
  pub(crate) event_listener: Option<ActorRef>,
}

impl TokioEdgeHub {
  /// Creates a hub description with no listeners yet. Attach one or more listeners with
  /// [`Self::with_tcp_listener`], [`Self::with_tls_listener`], [`Self::with_websocket_listener`],
  /// and [`Self::with_secure_websocket_listener`] before calling [`Self::into_props`].
  ///
  /// By default, the hub uses [`EdgeDisconnectPolicy::KeepProxy`] and identifies each accepted
  /// connection by its remote socket address.
  #[must_use]
  pub fn new(executor: Handle, profile: EdgeProfile, offline_policy: EdgeOfflinePolicy, receiver: ActorRef) -> Self {
    let default_auth: EdgeAuthenticator = Arc::new(|peer| EdgeDeviceId::new(peer.peer_addr().to_string()));
    Self {
      listeners: Arc::new(Mutex::new(Some(Vec::new()))),
      executor,
      profile,
      offline_policy,
      receiver,
      disconnect_policy: EdgeDisconnectPolicy::KeepProxy,
      authenticator: default_auth,
      event_listener: None,
    }
  }

  /// Adds a raw TCP listener (for example, for closed-LAN embedded nodes).
  #[must_use]
  pub fn with_tcp_listener(self, listener: TcpListener) -> Self {
    self.with_listener(listener, AcceptMode::default())
  }

  /// Adds a TLS-terminated TCP listener configured with `rustls` [`ServerConfig`].
  #[must_use]
  pub fn with_tls_listener(self, listener: TcpListener, server_config: Arc<ServerConfig>) -> Self {
    self.with_listener(listener, AcceptMode::default().with_tls(TlsAcceptor::from(server_config)))
  }

  /// Adds a `ws://` listener. Use it only on a closed network, because nothing is encrypted.
  ///
  /// Frames travel as [`crate::TokioEdgeGateway::with_websocket`] describes.
  #[must_use]
  pub fn with_websocket_listener(self, listener: TcpListener) -> Self {
    self.with_listener(listener, AcceptMode::default().with_websocket())
  }

  /// Adds a `wss://` listener, which carries WebSocket over TLS configured with `rustls`
  /// [`ServerConfig`] (for example, for browser and edge-worker nodes).
  ///
  /// Frames travel as [`crate::TokioEdgeGateway::with_websocket`] describes.
  #[must_use]
  pub fn with_secure_websocket_listener(self, listener: TcpListener, server_config: Arc<ServerConfig>) -> Self {
    self.with_listener(listener, AcceptMode::default().with_tls(TlsAcceptor::from(server_config)).with_websocket())
  }

  /// Replaces the peer authenticator that validates connections and extracts [`EdgeDeviceId`].
  ///
  /// Connections for which `authenticator` returns `None` are rejected before attaching to any
  /// proxy actor.
  #[must_use]
  pub fn with_authenticator<F>(mut self, authenticator: F) -> Self
  where
    F: Fn(&EdgePeerInfo) -> Option<EdgeDeviceId> + Send + Sync + 'static,
  {
    self.authenticator = Arc::new(authenticator);
    self
  }

  /// Configures how each per-device proxy actor reacts when its edge connection ends.
  #[must_use]
  pub const fn with_disconnect_policy(mut self, policy: EdgeDisconnectPolicy) -> Self {
    self.disconnect_policy = policy;
    self
  }

  /// Registers an actor to receive [`super::EdgeDeviceEvent`] lifecycle notifications.
  #[must_use]
  pub fn with_event_listener(mut self, listener: ActorRef) -> Self {
    self.event_listener = Some(listener);
    self
  }

  /// Returns the [`Props`] recipe for the hub actor. Create one actor per recipe, because a second one
  /// would take the listeners over, and the end of either would close them.
  #[must_use]
  pub fn into_props(self) -> Props {
    Props::new(move || HubActor::new(self.clone()))
  }

  fn with_listener(self, listener: TcpListener, mode: AcceptMode) -> Self {
    if let Some(list) = self.listeners.lock().unwrap_or_else(PoisonError::into_inner).as_mut() {
      list.push(HubListener { listener: EdgeListener::new(listener), mode });
    }
    self
  }

  /// Lends every listener to a new task. Returns `None` once the hub actor has stopped.
  pub(crate) fn lend_listeners(&self) -> Option<Vec<(ListenerLease, AcceptMode)>> {
    let listeners = self.listeners.lock().unwrap_or_else(PoisonError::into_inner).clone()?;
    listeners.into_iter().map(|HubListener { listener, mode }| Some((listener.lend()?, mode))).collect()
  }

  pub(crate) fn close_listeners(&self) {
    let closed = self.listeners.lock().unwrap_or_else(PoisonError::into_inner).take();
    closed.into_iter().flatten().for_each(|entry| entry.listener.close());
  }
}
