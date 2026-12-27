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
  pin::Pin,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, RemoteTcpListenerPort},
  RemoteFlightRecorderPort,
};
use tokio::{runtime::Handle, task::JoinHandle, time::sleep};

use crate::tcp::TokioTcpListener;

/// How long the listener rests after a failed `accept`, for example without a free file descriptor.
const REST: Duration = Duration::from_millis(100);

type Recorder = Arc<dyn RemoteFlightRecorderPort + Send + Sync>;

enum State {
  Bound(Box<TokioTcpListener>),
  Listening(JoinHandle<()>),
  Unbound,
}

/// A bound listener whose connections go to a transport, from a task on the runtime of a [`Handle`].
pub struct TokioBoundListener {
  state: Mutex<State>,
  recorder: Recorder,
  handle: Handle,
}

impl TokioBoundListener {
  /// Prepares `listener` for a transport. `recorder` hears of its end and of connections that fail.
  #[must_use]
  pub fn new(listener: TokioTcpListener, recorder: Recorder, handle: Handle) -> Self {
    Self { state: Mutex::new(State::Bound(Box::new(listener))), recorder, handle }
  }

  fn take(&self) -> State {
    replace(&mut *self.state.lock().unwrap_or_else(PoisonError::into_inner), State::Unbound)
  }
}

/// Hands out the connections until the task is aborted, which frees the address.
async fn serve(listener: TokioTcpListener, acceptor: Box<dyn ConnectionAcceptor>, recorder: Recorder) {
  loop {
    match listener.accept_incoming().await {
      | Ok(connection) => acceptor.accepted(Box::new(connection)),
      | Err(error) => {
        recorder.transport_error(&listener.local_addr().to_string(), &error.to_string());
        sleep(REST).await;
      },
    }
  }
}

impl RemoteTcpListenerPort for TokioBoundListener {
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) {
    let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
    *state = match replace(&mut *state, State::Unbound) {
      | State::Bound(listener) => {
        State::Listening(self.handle.spawn(serve(*listener, acceptor, Arc::clone(&self.recorder))))
      },
      | other => other,
    };
  }

  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let (state, recorder) = (self.take(), Arc::clone(&self.recorder));
    Box::pin(async move {
      match state {
        | State::Bound(listener) => listener.close(&*recorder),
        | State::Listening(task) => {
          task.abort();
          // It ends as cancelled, and has dropped its listener by then.
          drop(task.await);
          recorder.transport_lifecycle("transport_stopped", "closed");
        },
        | State::Unbound => {},
      }
    })
  }
}
