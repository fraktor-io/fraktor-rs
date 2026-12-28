// SPDX-License-Identifier: Apache-2.0

//! Description of the gateway actor.

use std::sync::{Arc, Mutex, PoisonError};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, Props};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use rustls::ServerConfig;
use tokio::{net::TcpListener, runtime::Handle};
use tokio_rustls::TlsAcceptor;

use crate::{gateway_actor::GatewayActor, link::AcceptMode};

/// Everything the actor needs to stand for one edge device.
///
/// The actor uses one connection at a time. A new connection takes the place of the current one once
/// it greets the gateway with a valid handshake, so a device that has lost its connection can come
/// back before the loss is noticed. Messages that the old connection had yet to write are then lost.
///
/// A device that ends only its sending side still gets the messages that its connection has taken,
/// until it comes back over another one. Later messages wait for that one. WebSocket has no such
/// state: once the device has closed a WebSocket connection, messages that the connection has yet to
/// write are lost.
///
/// While the device is away, the actor queues messages as the offline policy says. Messages that it
/// cannot send or keep go to dead letters. A message that it has handed to a connection does not, even
/// if the connection ends before the device gets it.
///
/// The credit of the device bounds what the gateway holds, not the mailbox of the receiver. A
/// receiver that is slower than the device needs a bound of its own.
///
/// A connection that only stays silent is kept until the device comes back over another one.
///
/// A new connection has to greet the gateway within the connect timeout of the profile. If as many
/// connections wait as the profile allows, another one is closed. A device that comes back in that
/// time has to try again, for up to the connect timeout.
///
/// Without [`Self::with_tls`], the TCP connection is neither encrypted nor authenticated; use raw
/// TCP and `ws://` only on a closed network. Call [`Self::with_tls`] to terminate TLS with `rustls`
/// on the gateway, and [`Self::with_websocket`] to accept WebSocket devices.
///
/// Stopping the actor closes the listener, resets the connection, and sends the messages that wait to
/// dead letters. A restart does the same, but keeps the listener, so the device can connect again. A
/// connection whose device has ended its sending side is not reset by either: it still writes the
/// messages that it has taken, and then closes. If the device does not read them, that connection stays
/// until the actor system terminates.
///
/// The actor needs a mailbox without a bound. A connection wakes the actor once and then waits for
/// it, so it would stall if a full mailbox refused that message.
#[derive(Clone)]
pub struct TokioEdgeGateway {
  /// Empty once the actor has stopped, even while copies of its recipe live on.
  listener: Arc<Mutex<Option<Arc<TcpListener>>>>,
  pub(crate) mode: AcceptMode,
  pub(crate) executor: Handle,
  pub(crate) profile: EdgeProfile,
  pub(crate) offline_policy: EdgeOfflinePolicy,
  pub(crate) receiver: ActorRef,
}

impl TokioEdgeGateway {
  /// Describes a gateway that accepts the device on `listener` and hands its messages to
  /// `receiver`.
  ///
  /// The connection runs on `executor`, which must be the runtime that `listener` was bound on.
  #[must_use]
  pub fn new(
    listener: TcpListener,
    executor: Handle,
    profile: EdgeProfile,
    offline_policy: EdgeOfflinePolicy,
    receiver: ActorRef,
  ) -> Self {
    Self {
      listener: Arc::new(Mutex::new(Some(Arc::new(listener)))),
      mode: AcceptMode::default(),
      executor,
      profile,
      offline_policy,
      receiver,
    }
  }

  /// Enables TLS termination using the provided `rustls` [`ServerConfig`].
  ///
  /// Incoming connections complete the TLS handshake within the profile's connect timeout before
  /// exchanging `fraktor-edge` frames.
  #[must_use]
  pub fn with_tls(mut self, server_config: Arc<ServerConfig>) -> Self {
    self.mode = self.mode.with_tls(TlsAcceptor::from(server_config));
    self
  }

  /// Accepts WebSocket connections in place of raw frames: `ws://`, or `wss://` together with
  /// [`Self::with_tls`].
  ///
  /// The gateway sends each `fraktor-edge` frame as one binary message. A device may split its frames
  /// over binary messages as it likes, up to 4096 bytes or one frame of the profile per message,
  /// whichever is more. A text message resets the connection. The upgrade counts towards the connect
  /// timeout of the profile.
  ///
  /// The gateway serves every request path and offers no subprotocol.
  #[must_use]
  pub fn with_websocket(mut self) -> Self {
    self.mode = self.mode.with_websocket();
    self
  }

  /// Returns the recipe of the actor. Create one actor from it, because actors would compete for the
  /// same listener. An actor that is created after another one has stopped fails to start.
  #[must_use]
  pub fn into_props(self) -> Props {
    Props::new(move || GatewayActor::new(self.clone()))
  }

  pub(crate) fn listener(&self) -> Option<Arc<TcpListener>> {
    self.listener.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  pub(crate) fn release_listener(&self) {
    let listener = self.listener.lock().unwrap_or_else(PoisonError::into_inner).take();
    drop(listener);
  }
}
