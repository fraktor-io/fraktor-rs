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

//! A typed reference to an actor of the kernel.

use alloc::boxed::Box;
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{actor::actor_path::ActorPath, actor::actor_ref::ActorRef as ClassicActorRef};

use crate::internal::{actor_ref::ActorRefImpl, adapter::carried::CarriedMessage};

/// The typed reference to an actor that runs in a kernel system.
///
/// Mirrors `ActorRefAdapter`. A message is sent in a [`CarriedMessage`]
/// without a sender, which the kernel spells as its dead letters, as a typed
/// `tell` sends with `Actor.noSender`.
pub(crate) struct ClassicRef<T> {
  target: ClassicActorRef,
  no_sender: ClassicActorRef,
  path: ActorPath,
  _message: PhantomData<fn(T)>,
}

impl<T> ClassicRef<T> {
  /// Wraps `target`, sending without a sender through `no_sender`.
  pub(crate) fn new(target: ClassicActorRef, no_sender: ClassicActorRef) -> Self {
    let path = target.path();
    Self { target, no_sender, path, _message: PhantomData }
  }
}

impl<T: Send + 'static> ActorRefImpl<T> for ClassicRef<T> {
  fn tell(&self, message: T) {
    self.target.tell(CarriedMessage::new(message).into_message(), self.no_sender.clone());
  }

  fn tell_any(&self, message: Box<dyn Any + Send>) {
    self.target.tell(CarriedMessage::new(message).into_message(), self.no_sender.clone());
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }
}
