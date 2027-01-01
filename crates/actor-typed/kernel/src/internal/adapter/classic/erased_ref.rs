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
/// A message of the erased type is sent through `tell`, which the child's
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
  tell: fn(ErasedMessage, &ClassicActorRef),
  spawned: bool,
}

impl ErasedClassicRef {
  /// Wraps `target`, sending a message of the erased type through `tell`.
  pub(crate) fn new(target: ClassicActorRef, tell: fn(ErasedMessage, &ClassicActorRef)) -> Self {
    Self { target, path: Once::new(), tell, spawned: false }
  }

  /// Wraps `target`, a child the context spawned for a behavior, sending a
  /// message of the erased type through `tell`, which the child's
  /// [`ChildBehavior`](crate::context::ChildBehavior) made.
  pub(crate) fn spawned(target: ClassicActorRef, tell: fn(ErasedMessage, &ClassicActorRef)) -> Self {
    Self { spawned: true, ..Self::new(target, tell) }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for ErasedClassicRef {
  fn tell(&self, message: Box<dyn Any + Send>) {
    self.tell_boxed(ErasedMessage::new(message));
  }

  fn tell_made_from(&self, message: Box<dyn Any + Send>, event: Message) {
    self.tell_boxed(ErasedMessage::new(message).made_from(event));
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    (self.tell)(message, &self.target);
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
