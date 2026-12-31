// SPDX-License-Identifier: Apache-2.0

//! Right of one task to accept on the listener of an actor.

use std::{future::poll_fn, io, net::SocketAddr};

use tokio::net::TcpStream;

use super::EdgeListener;

/// Lets a task accept until the actor closes the listener or lends it again.
pub(crate) struct ListenerLease {
  listener: EdgeListener,
  number: u64,
  address: Option<SocketAddr>,
}

impl ListenerLease {
  pub(super) const fn new(listener: EdgeListener, number: u64, address: Option<SocketAddr>) -> Self {
    Self { listener, number, address }
  }

  /// Address of the listener, if the operating system told it.
  pub(super) const fn address(&self) -> Option<SocketAddr> {
    self.address
  }

  /// Waits for the next connection. Returns `None` once the lease has ended.
  pub(super) async fn accept(&self) -> Option<io::Result<TcpStream>> {
    poll_fn(|context| self.listener.poll_accept(self.number, context)).await
  }
}
