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

//! A transport that records what the provider asks of it.

use std::{
  future::{poll_fn, ready, Future},
  mem,
  pin::Pin,
  slice,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex, MutexGuard, OnceLock, PoisonError,
  },
  task::{Poll, Waker},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem},
  dispatch::SystemMessage,
  message::Message,
  Done,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::remote_provider::{
  transport::{RemoteTransport, RemoteTransportError},
  RemoteActorRef,
};

use crate::support::TestTime;

/// The uid that the transport drew.
pub(crate) const UID: i64 = 4711;

#[derive(Default)]
struct Shutdown {
  asked: usize,
  /// How it ends: well, or as a failure.
  outcome: Option<bool>,
  waker: Option<Waker>,
}

/// Listens at one address, and takes every message unless it is told to fail.
pub(crate) struct TestTransport {
  system: WeakActorSystem,
  address: Address,
  binds: bool,
  listening: OnceLock<Address>,
  /// How often the provider asked for the addresses.
  asked: AtomicUsize,
  fails: AtomicBool,
  /// The messages that it took, as `<sender> -> <recipient>: <message>`.
  sent: Mutex<Vec<String>>,
  shutdown: Arc<Mutex<Shutdown>>,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
  value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TestTransport {
  pub(crate) fn new(system: WeakActorSystem, address: Address, binds: bool) -> Self {
    Self {
      system,
      address,
      binds,
      listening: OnceLock::new(),
      asked: AtomicUsize::new(0),
      fails: AtomicBool::new(false),
      sent: Mutex::default(),
      shutdown: Arc::default(),
    }
  }

  pub(crate) fn listens(&self) -> bool {
    self.listening.get().is_some()
  }

  pub(crate) fn asked(&self) -> usize {
    self.asked.load(Ordering::SeqCst)
  }

  pub(crate) fn fail_sends(&self, fails: bool) {
    self.fails.store(fails, Ordering::SeqCst);
  }

  /// Takes the messages that were sent since the last call.
  pub(crate) fn take_sent(&self) -> Vec<String> {
    mem::take(&mut *lock(&self.sent))
  }

  pub(crate) fn shutdowns(&self) -> usize {
    lock(&self.shutdown).asked
  }

  /// Whether the shutdown is over.
  pub(crate) fn is_flushed(&self) -> bool {
    lock(&self.shutdown).outcome.is_some()
  }

  pub(crate) fn end_shutdown(&self, works: bool) {
    let waker = {
      let mut shutdown = lock(&self.shutdown);
      shutdown.outcome = Some(works);
      shutdown.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Has another thread use the system. It waits for ever when the caller of the transport holds a lock.
  fn assert_no_lock_is_held(&self) {
    let (done, waits) = mpsc::channel();
    let (system, address) = (self.system.clone(), self.address.clone());
    thread::spawn(move || {
      let path = ActorPath::from_string(&format!("fraktor://{}/user/nobody", address.system())).expect("a path");
      drop(system.resolve_actor_ref(&path));
      done.send(()).expect("the caller waits");
    });
    waits.recv_timeout(TestTime::dilated(Duration::from_secs(10))).expect("the provider calls with no lock held");
  }

  fn take(&self, line: String) -> Result<(), RemoteTransportError> {
    self.assert_no_lock_is_held();
    if self.fails.load(Ordering::SeqCst) {
      return Err(RemoteTransportError::new("the wire is cut".to_owned()));
    }
    lock(&self.sent).push(line);
    Ok(())
  }
}

impl RemoteTransport for TestTransport {
  fn start(&self) -> Result<(), RemoteTransportError> {
    if !self.binds {
      return Err(RemoteTransportError::new("the port is in use".to_owned()));
    }
    self.listening.get_or_init(|| self.address.clone());
    Ok(())
  }

  fn addresses(&self) -> &[Address] {
    self.asked.fetch_add(1, Ordering::SeqCst);
    self.assert_no_lock_is_held();
    self.listening.get().map_or(&[], slice::from_ref)
  }

  fn default_address(&self) -> Option<&Address> {
    self.listening.get()
  }

  fn local_address_for_remote(&self, _remote: &Address) -> Result<Address, RemoteTransportError> {
    self.assert_no_lock_is_held();
    Ok(self.address.clone())
  }

  fn send(
    &self,
    message: &Message,
    sender: Option<&ActorRef>,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    assert_eq!(recipient.local_address_to_use(), &self.address);
    let sender = sender.map_or_else(|| "-".to_owned(), |sender| sender.path().to_string_without_address());
    let text = message.downcast_ref::<String>().cloned().unwrap_or_else(|| message.display_text());
    self.take(format!("{sender} -> {}: {text}", recipient.reference().path()))
  }

  fn send_system_message(
    &self,
    message: &SystemMessage,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    let kind = match message {
      | SystemMessage::Watch { .. } => "Watch",
      | SystemMessage::Unwatch { .. } => "Unwatch",
      | SystemMessage::Terminate => "Terminate",
      | other => panic!("nobody sends {other:?} here"),
    };
    self.take(format!("system -> {}: {kind}", recipient.reference().path()))
  }

  fn quarantine(&self, address: &Address, uid: Option<i64>, reason: &str) {
    lock(&self.sent).push(format!("quarantine {} {uid:?}: {reason}", address.system()));
  }

  fn system_uid(&self) -> i64 {
    UID
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>> {
    lock(&self.shutdown).asked += 1;
    if !self.listens() {
      return Box::pin(ready(Ok(Done)));
    }
    let shutdown = Arc::clone(&self.shutdown);
    Box::pin(poll_fn(move |context| {
      let mut shutdown = lock(&shutdown);
      match shutdown.outcome {
        | Some(true) => Poll::Ready(Ok(Done)),
        | Some(false) => Poll::Ready(Err(RemoteTransportError::new("the port is stuck".to_owned()))),
        | None => {
          shutdown.waker = Some(context.waker().clone());
          Poll::Pending
        },
      }
    }))
  }
}
