// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed view of a reference whose messages are erased.

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{
  actor::actor_path::ActorPath, actor::actor_ref::ActorRef as ClassicActorRef, message::Message,
};

use crate::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// Delivers each `U` boxed to a reference that takes any message.
///
/// The context returns a spawned child as a reference of boxed messages;
/// `spawn` hands it out as a reference of the child's own message type.
pub(crate) struct AnyActorRef<U> {
  target: Arc<dyn ActorRefImpl<Box<dyn Any + Send>>>,
  _message: PhantomData<fn(U)>,
}

impl<U> AnyActorRef<U> {
  pub(crate) fn new(target: Arc<dyn ActorRefImpl<Box<dyn Any + Send>>>) -> Self {
    Self { target, _message: PhantomData }
  }
}

impl<U: Send + 'static> ActorRefImpl<U> for AnyActorRef<U> {
  fn tell(&self, message: U) {
    self.target.tell_boxed(ErasedMessage::new(message));
  }

  fn envelope(&self, message: U) -> Option<Message> {
    self.target.envelope_boxed(ErasedMessage::new(message))
  }

  fn envelope_boxed(&self, message: ErasedMessage) -> Option<Message> {
    self.target.envelope_boxed(message)
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.target.envelope_any(message)
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    self.target.tell_boxed(message);
  }

  fn tell_any(&self, message: ErasedMessage) {
    self.target.tell_any(message);
  }

  fn path(&self) -> &ActorPath {
    self.target.path()
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.target.classic_ref()
  }
}
