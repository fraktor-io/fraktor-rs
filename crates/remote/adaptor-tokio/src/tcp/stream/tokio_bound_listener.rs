// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The listener of a transport over `tokio::net` (`TcpListener.scala`, `ArteryTcpTransport.scala:244-300`).

use std::{
  future::Future,
  mem::replace,
  net::SocketAddr,
  pin::Pin,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, RemoteTcpListenerPort},
  RemoteFlightRecorderPort,
};
use tokio::{
  runtime::Handle,
  sync::watch::{channel, Receiver},
  task::{yield_now, JoinHandle},
  time::sleep,
};

use super::held_listener::HeldListener;
use crate::tcp::TokioTcpListener;

#[cfg(test)]
#[path = "tokio_bound_listener_test.rs"]
mod tests;

/// How long the listener rests after a failed `accept`, for example without a free file descriptor.
const REST: Duration = Duration::from_millis(100);

type Recorder = Arc<dyn RemoteFlightRecorderPort + Send + Sync>;

enum State {
  Bound(Box<HeldListener>),
  Listening(JoinHandle<()>),
  Unbound,
}

/// A bound listener whose connections go to a transport, from a task on the runtime of a [`Handle`].
pub struct TokioBoundListener {
  state: Mutex<State>,
  address: SocketAddr,
  recorder: Recorder,
  handle: Handle,
  /// Closed as soon as the address is free. Nothing is ever sent.
  release: Receiver<()>,
}

impl TokioBoundListener {
  /// Prepares `listener` for a transport. `recorder` hears of its end and of connections that fail.
  #[must_use]
  pub fn new(listener: TokioTcpListener, recorder: Recorder, handle: Handle) -> Self {
    let (address, (held, release)) = (listener.local_addr(), channel(()));
    let state = Mutex::new(State::Bound(Box::new(HeldListener::new(listener, held))));
    Self { state, address, recorder, handle, release }
  }

  fn take(&self) -> State {
    replace(&mut *self.state.lock().unwrap_or_else(PoisonError::into_inner), State::Unbound)
  }
}

impl Drop for TokioBoundListener {
  /// A task goes on without its handle, so it is aborted. The runtime drops it, and frees the address with it, but a
  /// drop cannot wait for that, because it may run on the only thread of the runtime. `unbind` tells when.
  fn drop(&mut self) {
    if let State::Listening(task) = self.take() {
      task.abort();
    }
  }
}

/// Hands out the connections until the task is aborted, which frees the address.
async fn serve(held: HeldListener, acceptor: Box<dyn ConnectionAcceptor>, recorder: Recorder) {
  loop {
    match held.listener.accept_incoming().await {
      | Ok(connection) => {
        acceptor.accepted(Box::new(connection));
        // An abort takes effect only where the task waits, and `accept` does not wait while peers queue. After an
        // `unbind` in `accepted` nobody gets another connection (`unregistering`, `TcpListener.scala:127-133`).
        yield_now().await;
      },
      | Err(error) => {
        recorder.transport_error(&held.listener.local_addr().to_string(), &error.to_string());
        sleep(REST).await;
      },
    }
  }
}

impl RemoteTcpListenerPort for TokioBoundListener {
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
    let held = match replace(&mut *state, State::Unbound) {
      | State::Bound(held) => held,
      | State::Listening(task) => {
        *state = State::Listening(task);
        return Ok(());
      },
      | State::Unbound => return Err("the listener is unbound".to_owned()),
    };
    let task = self.handle.spawn(serve(*held, acceptor, Arc::clone(&self.recorder)));
    // A runtime that has shut down drops the task at once, and the listener with it.
    if task.is_finished() {
      drop(state);
      let reason = "the runtime of the listener has shut down";
      self.recorder.transport_error(&self.address.to_string(), reason);
      return Err(reason.to_owned());
    }
    *state = State::Listening(task);
    Ok(())
  }

  /// Every call gives the same answer, once the socket is closed (`TcpStages.scala:93-103`).
  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let task = match self.take() {
      | State::Bound(held) => {
        held.close(&*self.recorder);
        None
      },
      | State::Listening(task) => {
        // Nobody has to poll the future for it.
        task.abort();
        Some(task)
      },
      | State::Unbound => None,
    };
    let (address, recorder, mut release) = (self.address, Arc::clone(&self.recorder), self.release.clone());
    Box::pin(async move {
      while release.changed().await.is_ok() {}
      if let Some(task) = task {
        // The first caller tells how the task has ended, as cancelled or with a panic.
        if let Err(error) = task.await {
          if error.is_panic() {
            recorder.transport_error(&address.to_string(), &error.to_string());
          }
        }
        recorder.transport_lifecycle("transport_stopped", "closed");
      }
    })
  }
}
