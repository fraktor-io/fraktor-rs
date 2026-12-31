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
  future::Future,
  mem::{forget, replace},
  net::SocketAddr,
  panic::{catch_unwind, AssertUnwindSafe},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError, Weak,
  },
  thread::{self, Builder, JoinHandle},
  time::Duration,
};

use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, RemoteTcpListenerPort},
  RemoteFlightRecorderPort,
};

use super::{address_release::AddressRelease, held_listener::HeldListener};
use crate::tcp::{listener_wait::ListenerWait, StdTcpListener};

#[cfg(test)]
#[path = "std_bound_listener_test.rs"]
mod tests;

/// How long the listener rests after a failed `accept`, for example without a free file descriptor.
const REST: Duration = Duration::from_millis(100);

const PANICKED: &str = "the thread of the listener has panicked";

type Recorder = Arc<dyn RemoteFlightRecorderPort + Send + Sync>;

enum State {
  Bound(Box<HeldListener>),
  Listening(JoinHandle<()>),
  /// The thread has been told to end, and may still hold the address (`unregistering`, `TcpListener.scala:127-133`).
  Unbinding(JoinHandle<()>),
  Unbound,
}

/// A bound listener whose connections go to a transport, from a thread of its own.
pub struct StdBoundListener {
  state: Mutex<State>,
  address: SocketAddr,
  recorder: Recorder,
  is_closed: Arc<AtomicBool>,
  /// Ends the wait of the thread for a connection. It is gone once the listener is.
  wait: Weak<ListenerWait>,
  release: AddressRelease,
}

impl StdBoundListener {
  /// Prepares `listener` for a transport. `recorder` hears of its end and of connections that fail.
  #[must_use]
  pub fn new(listener: StdTcpListener, recorder: Recorder) -> Self {
    let (address, wait, release) = (listener.local_addr(), listener.wait(), AddressRelease::new());
    let state = Mutex::new(State::Bound(Box::new(HeldListener::new(listener, release.clone()))));
    Self { state, address, recorder, is_closed: Arc::new(AtomicBool::new(false)), wait, release }
  }

  /// Accepts on the thread of `builder`, which needs no new descriptor. A thread that does not start drops the listener.
  fn listen_on(&self, builder: Builder, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
    let held = match replace(&mut *state, State::Unbound) {
      | State::Bound(held) => held,
      | State::Listening(thread) => {
        *state = State::Listening(thread);
        return Ok(());
      },
      | ended => {
        *state = ended;
        return Err("the listener is unbound".to_owned());
      },
    };
    let (is_closed, recorder) = (Arc::clone(&self.is_closed), Arc::clone(&self.recorder));
    let started = held
      .listener
      .stop_blocking()
      .and_then(|()| builder.spawn(move || serve(*held, &*acceptor, &is_closed, &recorder)));
    match started {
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

  /// Tells `thread` to end, whatever it waits for (`SelectionHandler.scala:293-297`). That takes no file descriptor, no
  /// buffer and no connection, so it cannot fail (#3832).
  fn stop(&self, thread: &JoinHandle<()>) {
    self.is_closed.store(true, Ordering::Release);
    if let Some(wait) = self.wait.upgrade() {
      wait.end();
    }
    thread.thread().unpark();
  }
}

impl Drop for StdBoundListener {
  /// Frees the address before it returns (#3868).
  ///
  /// The acceptor may be the caller, for example with the last reference to its transport. Its thread cannot wait for
  /// itself, and frees the address when the acceptor comes back.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    let (State::Listening(thread) | State::Unbinding(thread)) = replace(state, State::Unbound) else { return };
    self.stop(&thread);
    if thread.thread().id() != thread::current().id() && thread.join().is_err() {
      self.recorder.transport_error(&self.address.to_string(), PANICKED);
    }
  }
}

/// Hands out the connections until `is_closed` or a panic, and frees the address then.
fn serve(held: HeldListener, acceptor: &dyn ConnectionAcceptor, is_closed: &AtomicBool, recorder: &Recorder) {
  let accepts = AssertUnwindSafe(|| accept_all(&held.listener, acceptor, is_closed, recorder));
  // Who waits for the address finds the error reported already.
  if let Err(payload) = catch_unwind(accepts) {
    recorder.transport_error(&held.listener.local_addr().to_string(), PANICKED);
    // The payload is a value of the acceptor, so its drop may panic too, and the payload of that panic as well.
    if let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
      forget(second);
    }
  }
  held.close(&**recorder);
}

/// Accepts what waits, and then waits for more (`TcpListener.scala:99-107`, `:135-149`).
fn accept_all(
  listener: &StdTcpListener,
  acceptor: &dyn ConnectionAcceptor,
  is_closed: &AtomicBool,
  recorder: &Recorder,
) {
  // The flag is set before the thread is woken, so a wake-up that the acceptor has used up is not missed.
  while !is_closed.load(Ordering::Acquire) {
    let served = match listener.poll_incoming() {
      | Ok(Some(connection)) => {
        acceptor.accepted(Box::new(connection));
        Ok(())
      },
      | Ok(None) => listener.wait_incoming(),
      | Err(error) => Err(error),
    };
    if let Err(error) = served {
      recorder.transport_error(&listener.local_addr().to_string(), &error.to_string());
      // The connection that was not accepted still waits, so a wait for one would end at once.
      thread::park_timeout(REST);
    }
  }
}

impl RemoteTcpListenerPort for StdBoundListener {
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    self.listen_on(Builder::new().name("fraktor-remote-tcp-in".to_owned()), acceptor)
  }

  /// Every call gives the same answer, once the socket is closed (`TcpStages.scala:93-103`). None waits for it.
  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
    match replace(&mut *state, State::Unbound) {
      | State::Bound(held) => {
        drop(state);
        held.close(&*self.recorder);
      },
      | State::Listening(thread) | State::Unbinding(thread) => {
        self.stop(&thread);
        *state = State::Unbinding(thread);
      },
      | State::Unbound => {},
    }
    Box::pin(self.release.clone())
  }
}
