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

//! A reference to a child of the kernel whose message type is erased.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::actor_path::ActorPath, actor::actor_ref::ActorRef as ClassicActorRef, message::Message,
};
use spin::Once;

use crate::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// The reference a context gives back for a child it spawned, before the
/// caller restores the child's message type.
///
/// A message of the erased type goes through `carry`, which the child's
/// [`ChildBehavior`](crate::context::ChildBehavior) made knowing the child's
/// message type: it puts the message in the envelope of that type, so the
/// child's adapter receives one kind of envelope whichever reference sent it.
///
/// The path is read from the kernel's reference the first time it is asked
/// for: `spawn` hands a child out as a reference of its own message type
/// without ever asking this one for it.
pub(crate) struct ErasedClassicRef {
  target: ClassicActorRef,
  path: Once<ActorPath>,
  carry: fn(ErasedMessage) -> Message,
  spawned: bool,
}

impl ErasedClassicRef {
  /// Wraps `target`, sending a message of the erased type as `carry` makes it.
  pub(crate) fn new(target: ClassicActorRef, carry: fn(ErasedMessage) -> Message) -> Self {
    Self { target, path: Once::new(), carry, spawned: false }
  }

  /// Wraps `target`, a child the context spawned for a behavior, sending a
  /// message of the erased type as `carry` makes it, which the child's
  /// [`ChildBehavior`](crate::context::ChildBehavior) made.
  pub(crate) fn spawned(target: ClassicActorRef, carry: fn(ErasedMessage) -> Message) -> Self {
    Self { spawned: true, ..Self::new(target, carry) }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for ErasedClassicRef {
  fn tell(&self, message: Box<dyn Any + Send>) {
    self.tell_boxed(ErasedMessage::new(message));
  }

  fn envelope(&self, message: Box<dyn Any + Send>) -> Option<Message> {
    self.envelope_boxed(ErasedMessage::new(message))
  }

  fn envelope_boxed(&self, message: ErasedMessage) -> Option<Message> {
    Some((self.carry)(message))
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    Some(message.into_message())
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    self.target.tell((self.carry)(message), self.target.no_sender());
  }

  fn tell_any(&self, message: ErasedMessage) {
    message.deliver(&self.target);
  }

  fn path(&self) -> &ActorPath {
    self.path.call_once(|| self.target.path())
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }

  fn spawned_classic_child(&self) -> Option<ClassicActorRef> {
    self.spawned.then(|| self.target.clone())
  }
}
