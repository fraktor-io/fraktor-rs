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

//! A test actor that records what it receives (`TestProbe` / `testActor`).

use std::{
  any::{type_name, Any},
  collections::VecDeque,
  fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Condvar, Mutex,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    Terminated,
  },
  message::Message,
};

use super::TestTime;

static PROBE_COUNTER: AtomicUsize = AtomicUsize::new(0);

type Inbox = Arc<(Mutex<VecDeque<(Option<ActorRef>, Message)>>, Condvar)>;

/// A function reference that queues each message with its sender, for `expectMsg`-style checks.
pub(crate) struct ActorProbe {
  reference: ActorRef,
  inbox: Inbox,
  system: WeakActorSystem,
  last_sender: Option<ActorRef>,
}

impl ActorProbe {
  pub(crate) fn new(system: &mut ActorSystem) -> Self {
    let inbox: Inbox = Arc::new((Mutex::new(VecDeque::new()), Condvar::new()));
    let queue = inbox.clone();
    let name = format!("testProbe-{}", PROBE_COUNTER.fetch_add(1, Ordering::Relaxed));
    let reference = system.function_ref(&name, move |sender, message| {
      let (lock, signal) = &*queue;
      lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back((sender.cloned(), message));
      signal.notify_all();
    });
    Self { reference, inbox, system: system.downgrade(), last_sender: None }
  }

  pub(crate) fn reference(&self) -> ActorRef {
    self.reference.clone()
  }

  /// The sender of the last message taken (`lastSender`).
  pub(crate) fn last_sender(&self) -> ActorRef {
    self.last_sender.clone().expect("a message with a sender was received")
  }

  /// Returns whether the last message taken came from `noSender`.
  pub(crate) const fn last_had_no_sender(&self) -> bool {
    self.last_sender.is_none()
  }

  pub(crate) fn receive(&mut self, within: Duration) -> Option<Message> {
    self.receive_until(Instant::now() + TestTime::dilated(within))
  }

  fn receive_until(&mut self, deadline: Instant) -> Option<Message> {
    let (lock, signal) = &*self.inbox;
    loop {
      if let Some((sender, message)) = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front() {
        self.last_sender = sender;
        return Some(message);
      }
      self.system.run_until_idle();
      let now = Instant::now();
      if now >= deadline {
        return None;
      }
      let queue = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if queue.is_empty() {
        let wait = (deadline - now).min(Duration::from_millis(1));
        drop(signal.wait_timeout(queue, wait).unwrap_or_else(|poisoned| poisoned.into_inner()));
      }
    }
  }

  pub(crate) fn expect_msg<T: Any + PartialEq + fmt::Debug>(&mut self, expected: T) {
    let message = self.receive(Duration::from_secs(3)).unwrap_or_else(|| panic!("timeout waiting for {expected:?}"));
    let actual = message.downcast_ref::<T>();
    assert_eq!(actual, Some(&expected), "expected {expected:?}, got {}", message.payload_type_name());
  }

  pub(crate) fn expect_msg_type<T: Any + Clone>(&mut self) -> T {
    let message = self.receive(Duration::from_secs(3)).expect("timeout waiting for a message");
    message
      .downcast_ref::<T>()
      .cloned()
      .unwrap_or_else(|| panic!("expected {}, got {}", type_name::<T>(), message.payload_type_name()))
  }

  pub(crate) fn expect_message(&mut self) -> Message {
    self.receive(Duration::from_secs(3)).expect("timeout waiting for a message")
  }

  pub(crate) fn expect_no_message(&mut self, within: Duration) {
    if let Some(message) = self.receive_until(Instant::now() + within) {
      panic!("expected no message, got {}", message.payload_type_name());
    }
  }

  pub(crate) fn watch(&self, target: &ActorRef) {
    self.system.watch(&self.reference, target);
  }

  pub(crate) fn unwatch(&self, target: &ActorRef) {
    self.system.unwatch(&self.reference, target);
  }

  pub(crate) fn expect_terminated(&mut self, target: &ActorRef) {
    let message = self.receive(Duration::from_secs(3)).expect("timeout waiting for Terminated");
    let notice = message
      .downcast_ref::<Terminated>()
      .unwrap_or_else(|| panic!("expected Terminated, got {}", message.payload_type_name()));
    assert_eq!(notice.target(), target, "Terminated of another actor");
  }
}
