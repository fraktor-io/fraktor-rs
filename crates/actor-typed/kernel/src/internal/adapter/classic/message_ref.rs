// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed reference that sends plain messages to an actor of the kernel.

use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::{
  actor::actor_path::ActorPath, actor::actor_ref::ActorRef as ClassicActorRef, message::Message,
};

use crate::internal::actor_ref::ActorRefImpl;

/// The typed reference that a classic reference becomes through
/// `to_typed`.
///
/// Mirrors `ActorRefAdapter.tell` (`ActorRefAdapter.scala:35-38`), which
/// sends the message as it is with `classicRef ! msg`, from no sender. A
/// classic actor reads the message by its type, and a typed actor started
/// through the adapter takes it as one of its own messages.
pub(crate) struct ClassicMessageRef<T> {
  target: ClassicActorRef,
  _message: PhantomData<fn(T)>,
}

impl<T> ClassicMessageRef<T> {
  /// Wraps `target`.
  pub(crate) const fn new(target: ClassicActorRef) -> Self {
    Self { target, _message: PhantomData }
  }
}

impl<T: Send + Sync + 'static> ActorRefImpl<T> for ClassicMessageRef<T> {
  fn tell(&self, message: T) {
    self.target.tell(message, self.target.no_sender());
  }

  fn tell_made_from(&self, message: T, event: Message) {
    self.target.tell(Message::new(message).made_from(Some(event)), self.target.no_sender());
  }

  fn path(&self) -> &ActorPath {
    self.target.path_ref()
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }
}
