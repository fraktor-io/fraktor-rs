// SPDX-License-Identifier: Apache-2.0

//! Listener that its actor can close while a task accepts on it.

#[cfg(test)]
#[path = "edge_listener_test.rs"]
mod tests;

use std::{
  io,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  task::{Context, Poll},
};

use tokio::net::{TcpListener, TcpStream};

use super::ListenerLease;

struct Held {
  /// Empty once the actor has closed the listener.
  socket: Option<TcpListener>,
  /// Number of the lease that may accept.
  lease: u64,
}

/// Listener of an actor. The actor lends it to the task that accepts, and closes it itself.
///
/// The end of a task cannot close it in time. An abort only asks the runtime to drop the task, and a
/// runtime without a free worker does so long after the actor has terminated. So the task holds a
/// [`ListenerLease`] and never the socket. It locks the socket for one attempt that does not block,
/// which is all that [`Self::close`] ever waits for.
#[derive(Clone)]
pub(crate) struct EdgeListener(Arc<Mutex<Held>>);

impl EdgeListener {
  pub(crate) fn new(socket: TcpListener) -> Self {
    Self(Arc::new(Mutex::new(Held { socket: Some(socket), lease: 0 })))
  }

  /// Lends the listener to a task, and ends every earlier lease. Returns `None` once it is closed.
  ///
  /// The socket wakes only the task that has tried last. The task of an instance before a restart may
  /// still run for a moment, so without this end it could take that place from the new one.
  pub(crate) fn lend(&self) -> Option<ListenerLease> {
    let mut held = self.held();
    let address = held.socket.as_ref()?.local_addr().ok();
    held.lease = held.lease.wrapping_add(1);
    Some(ListenerLease::new(self.clone(), held.lease, address))
  }

  /// Closes the socket. Its address is free when this returns, whatever the task does.
  pub(crate) fn close(&self) {
    let socket = self.held().socket.take();
    drop(socket);
  }

  /// Tries to accept a connection. Brings `None` once the listener is closed or `lease` has ended.
  pub(super) fn poll_accept(&self, lease: u64, context: &mut Context<'_>) -> Poll<Option<io::Result<TcpStream>>> {
    let held = self.held();
    match &held.socket {
      | Some(socket) if held.lease == lease => {
        socket.poll_accept(context).map(|accepted| Some(accepted.map(|(stream, _)| stream)))
      },
      | _ => Poll::Ready(None),
    }
  }

  fn held(&self) -> MutexGuard<'_, Held> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner)
  }
}
