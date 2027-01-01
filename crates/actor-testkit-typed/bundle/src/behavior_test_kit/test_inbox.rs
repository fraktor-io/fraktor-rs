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

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  drop_one_by_one::DropOneByOne,
  UserValue,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;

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
    match self.poll().into_inner() {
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
    // Both messages belong to the inbox until the call returns.
    let expected = UserValue::new(expected);
    let received = self.poll();
    match received.as_ref() {
      | Some(message) => assert!(*message == *expected, "expected: {:?} but received {message:?}", *expected),
      | None => panic!("expected message: {:?} but no messages were received", *expected),
    }
    self
  }

  /// Takes every message out of the inbox, oldest first.
  ///
  /// # Panics
  ///
  /// Panics when the inbox holds a message of another type.
  pub fn receive_all(&self) -> Vec<T> {
    // The messages belong to the inbox until the call returns.
    let mut received = DropOneByOne(Vec::new());
    for message in self.queue.take_all() {
      received.push(Self::unbox(message));
    }
    received.into_inner()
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
    match self.queue.pop().into_inner() {
      | Some(item) => item,
      | None => panic!("polling on an empty inbox: {}", self.actor_ref.path()),
    }
  }

  fn poll(&self) -> DropOneByOne<Option<T>> {
    DropOneByOne(self.queue.pop().into_inner().map(Self::unbox))
  }

  fn unbox(message: Box<dyn Any + Send>) -> T {
    match message.downcast::<T>() {
      | Ok(message) => *message,
      | Err(other) => {
        let refusal = Self::refusal(other.as_ref());
        // The drop of the message may panic, too, and must not meet the panic
        // below.
        drop(UserValue::new(other));
        panic!("{refusal}")
      },
    }
  }

  /// Tells why `other` is no message of this inbox.
  fn refusal(other: &(dyn Any + Send)) -> String {
    let expected = type_name::<T>();
    if other.is::<AdaptRegistered>() {
      // Pekko's inbox holds the `AdaptWithRegisteredMessageAdapter` a message
      // adapter sends to `self`, which only running the actor turns into a `T`.
      return format!(
        "an inbox of {expected} holds a message for a registered message adapter; run it with `BehaviorTestKit::run_one`"
      );
    }
    if other.is::<AdaptPiped>() || other.is::<PipedRunEnvelope>() {
      // Pekko's inbox holds the `AdaptMessage` of `pipeToSelf`, which only
      // running the actor adapts.
      return format!("an inbox of {expected} holds a result piped to self; run it with `BehaviorTestKit::run_one`");
    }
    format!("an inbox of {expected} holds a message of another type")
  }
}

impl<T: Send + 'static> Default for TestInbox<T> {
  fn default() -> Self {
    Self::new()
  }
}
