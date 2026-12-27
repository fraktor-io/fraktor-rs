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

//! The listener of a transport over `std::net` (`TcpListener.scala`, `ArteryTcpTransport.scala:244-300`).

use std::{
  future::{ready, Future},
  mem::replace,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
  thread::{self, Builder, JoinHandle},
  time::Duration,
};

use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, RemoteTcpListenerPort},
  RemoteFlightRecorderPort,
};

use crate::tcp::StdTcpListener;

#[cfg(test)]
#[path = "std_bound_listener_test.rs"]
mod tests;

/// How long the listener rests after a failed `accept`, for example without a free file descriptor.
const REST: Duration = Duration::from_millis(100);
/// How long the end of the listener waits for the connection that wakes its thread.
const WAKE_UP: Duration = Duration::from_secs(1);

type Recorder = Arc<dyn RemoteFlightRecorderPort + Send + Sync>;

enum State {
  Bound(StdTcpListener),
  Listening(JoinHandle<()>),
  Unbound,
}

/// A bound listener whose connections go to a transport, from a thread of its own.
pub struct StdBoundListener {
  state: Mutex<State>,
  address: SocketAddr,
  recorder: Recorder,
  is_closed: Arc<AtomicBool>,
}

impl StdBoundListener {
  /// Prepares `listener` for a transport. `recorder` hears of its end and of connections that fail.
  #[must_use]
  pub fn new(listener: StdTcpListener, recorder: Recorder) -> Self {
    let address = listener.local_addr();
    Self { state: Mutex::new(State::Bound(listener)), address, recorder, is_closed: Arc::new(AtomicBool::new(false)) }
  }

  fn take(&self) -> State {
    replace(&mut *self.state.lock().unwrap_or_else(PoisonError::into_inner), State::Unbound)
  }

  /// Accepts on the thread of `builder`. A thread that does not start drops the listener.
  fn listen_on(&self, builder: Builder, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
    let listener = match replace(&mut *state, State::Unbound) {
      | State::Bound(listener) => listener,
      | State::Listening(thread) => {
        *state = State::Listening(thread);
        return Ok(());
      },
      | State::Unbound => return Err("the listener is unbound".to_owned()),
    };
    let (is_closed, recorder) = (Arc::clone(&self.is_closed), Arc::clone(&self.recorder));
    match builder.spawn(move || serve(listener, &*acceptor, &is_closed, &recorder)) {
      | Ok(thread) => {
        *state = State::Listening(thread);
        Ok(())
      },
      | Err(error) => {
        drop(state);
        self.recorder.transport_error(&self.address.to_string(), &error.to_string());
        Err(format!("the thread of the listener does not start: {error}"))
      },
    }
  }

  /// `std` cannot interrupt an `accept`, so a connection of its own ends it.
  fn wake(&self) {
    let mut address = self.address;
    if address.ip().is_unspecified() {
      address.set_ip(if address.is_ipv4() { Ipv4Addr::LOCALHOST.into() } else { Ipv6Addr::LOCALHOST.into() });
    }
    // It is refused when the thread has ended, or when other connections wait. They end the `accept`, too.
    drop(TcpStream::connect_timeout(&address, WAKE_UP));
  }
}

impl Drop for StdBoundListener {
  /// Ends the thread, but does not wait for it, because the thread itself may drop the last reference.
  fn drop(&mut self) {
    if let State::Listening(_) = self.take() {
      self.is_closed.store(true, Ordering::Release);
      self.wake();
    }
  }
}

/// Hands out the connections until `is_closed`, and frees the address then.
fn serve(listener: StdTcpListener, acceptor: &dyn ConnectionAcceptor, is_closed: &AtomicBool, recorder: &Recorder) {
  loop {
    let accepted = listener.accept_incoming();
    if is_closed.load(Ordering::Acquire) {
      break;
    }
    match accepted {
      | Ok(connection) => acceptor.accepted(Box::new(connection)),
      | Err(error) => {
        recorder.transport_error(&listener.local_addr().to_string(), &error.to_string());
        thread::sleep(REST);
      },
    }
  }
  listener.close(&**recorder);
}

impl RemoteTcpListenerPort for StdBoundListener {
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    self.listen_on(Builder::new().name("fraktor-remote-tcp-in".to_owned()), acceptor)
  }

  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    self.is_closed.store(true, Ordering::Release);
    match self.take() {
      | State::Bound(listener) => listener.close(&*self.recorder),
      | State::Listening(thread) => {
        self.wake();
        // A thread that has panicked has dropped its listener.
        if thread.join().is_err() {
          self.recorder.transport_error(&self.address.to_string(), "the thread of the listener has panicked");
        }
      },
      | State::Unbound => {},
    }
    Box::pin(ready(()))
  }
}
