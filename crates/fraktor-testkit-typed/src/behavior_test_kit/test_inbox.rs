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

//! An inbox that collects the messages sent to its reference.

use std::{
  any::{type_name, Any},
  fmt::Debug,
  marker::PhantomData,
  sync::{
    atomic::{AtomicI32, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::actor_path::{ActorPath, RootActorPath};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::actor_ref::ActorRef;

use crate::behavior_test_kit::{
  adapt_piped::AdaptPiped, adapt_registered::AdaptRegistered, inbox_ref::InboxRef, message_queue::MessageQueue,
  piped_run_envelope::PipedRunEnvelope,
};

/// The uid the next inbox or test kit takes. Zero names no incarnation.
static NEXT_UID: AtomicI32 = AtomicI32::new(1);

/// Returns a uid that no other inbox or test kit of this process has.
///
/// Pekko draws a random uid; a counter keeps them apart for certain.
pub(crate) fn next_uid() -> i32 {
  loop {
    let uid = NEXT_UID.fetch_add(1, Ordering::Relaxed);
    if uid != 0 {
      return uid;
    }
  }
}

/// Collects the messages sent to [`actor_ref`](Self::actor_ref), for a test to
/// take out in order.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.TestInbox`.
pub struct TestInbox<T> {
  actor_ref: ActorRef<T>,
  queue: MessageQueue,
  _message: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> TestInbox<T> {
  /// Creates an inbox named `inbox`.
  pub fn new() -> Self {
    Self::named("inbox")
  }

  /// Creates an inbox whose reference has the path
  /// `pekko.actor.typed.inbox://anonymous/<name>`.
  ///
  /// Mirrors `TestInbox(name)`.
  pub fn named(name: &str) -> Self {
    let root = RootActorPath::new(Address::new("pekko.actor.typed.inbox", "anonymous"));
    Self::at(root.with_child(name), next_uid())
  }

  /// Creates an inbox whose reference names the actor at `path` with `uid`.
  pub(crate) fn at(path: ActorPath, uid: i32) -> Self {
    Self::over(path, uid, MessageQueue::default())
  }

  /// Creates an inbox whose reference names the actor at `path` with `uid`,
  /// and that reads the messages of `queue`.
  pub(crate) fn over(path: ActorPath, uid: i32, queue: MessageQueue) -> Self {
    let actor_ref = ActorRef::new(Arc::new(InboxRef::new(path, uid, queue.clone())));
    Self { actor_ref, queue, _message: PhantomData }
  }

  /// Creates an inbox that reads the messages of `queue`, which `actor_ref`
  /// sends to.
  pub(crate) fn of_ref(actor_ref: ActorRef<T>, queue: MessageQueue) -> Self {
    Self { actor_ref, queue, _message: PhantomData }
  }

  /// Returns the reference whose messages this inbox collects.
  ///
  /// Mirrors `TestInbox.ref`.
  pub fn actor_ref(&self) -> &ActorRef<T> {
    &self.actor_ref
  }

  /// Takes the oldest message out of the inbox.
  ///
  /// # Panics
  ///
  /// Panics when the inbox is empty.
  pub fn receive_message(&self) -> T {
    match self.poll() {
      | Some(message) => message,
      | None => panic!("polling on an empty inbox: {}", self.actor_ref.path()),
    }
  }

  /// Takes the oldest message out of the inbox and asserts that it is
  /// `expected`.
  ///
  /// # Panics
  ///
  /// Panics when the inbox is empty or the message is another one.
  pub fn expect_message(&self, expected: T) -> &Self
  where
    T: PartialEq + Debug,
  {
    match self.poll() {
      | Some(message) => assert!(message == expected, "expected: {expected:?} but received {message:?}"),
      | None => panic!("expected message: {expected:?} but no messages were received"),
    }
    self
  }

  /// Takes every message out of the inbox, oldest first.
  pub fn receive_all(&self) -> Vec<T> {
    self.queue.take_all().into_iter().map(Self::unbox).collect()
  }

  /// Returns whether the inbox holds a message.
  pub fn has_messages(&self) -> bool {
    !self.queue.is_empty()
  }

  /// Returns a handle to the underlying erased queue.
  pub(crate) fn queue(&self) -> MessageQueue {
    self.queue.clone()
  }

  /// Takes the oldest raw erased item out of the inbox.
  ///
  /// # Panics
  ///
  /// Panics when the inbox is empty.
  pub(crate) fn receive_raw(&self) -> Box<dyn Any + Send> {
    match self.queue.pop() {
      | Some(item) => item,
      | None => panic!("polling on an empty inbox: {}", self.actor_ref.path()),
    }
  }

  fn poll(&self) -> Option<T> {
    self.queue.pop().map(Self::unbox)
  }

  fn unbox(message: Box<dyn Any + Send>) -> T {
    match message.downcast::<T>() {
      | Ok(message) => *message,
      // Pekko's inbox holds the `AdaptWithRegisteredMessageAdapter` a message
      // adapter sends to `self`, which only running the actor turns into a `T`.
      | Err(message) if message.is::<AdaptRegistered>() => panic!(
        "an inbox of {} holds a message for a registered message adapter; run it with `BehaviorTestKit::run_one`",
        type_name::<T>()
      ),
      // Pekko's inbox holds the `AdaptMessage` of `pipeToSelf`, which only
      // running the actor adapts.
      | Err(message) if message.is::<AdaptPiped>() || message.is::<PipedRunEnvelope>() => {
        panic!("an inbox of {} holds a result piped to self; run it with `BehaviorTestKit::run_one`", type_name::<T>())
      },
      | Err(_) => panic!("an inbox of {} holds a message of another type", type_name::<T>()),
    }
  }
}

impl<T: Send + 'static> Default for TestInbox<T> {
  fn default() -> Self {
    Self::new()
  }
}
