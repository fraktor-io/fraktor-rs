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

//! A reference that accepts no message.

use alloc::sync::Arc;
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  message::Message,
};

use crate::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// Names the actor of another reference without accepting its messages.
pub(crate) struct NothingRef<T> {
  target: Arc<dyn ActorRefImpl<T>>,
}

impl<T> NothingRef<T> {
  pub(crate) fn new(target: Arc<dyn ActorRefImpl<T>>) -> Self {
    Self { target }
  }
}

impl<T> ActorRefImpl<Infallible> for NothingRef<T> {
  fn tell(&self, message: Infallible) {
    match message {}
  }

  fn tell_any(&self, message: ErasedMessage) {
    self.target.tell_any(message);
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.target.envelope_any(message)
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
