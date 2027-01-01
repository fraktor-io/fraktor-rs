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

//! The reference of a test inbox.

use std::{
  any::{Any, TypeId},
  marker::PhantomData,
};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_kernel::internal::actor_ref::{ActorRefImpl, ErasedMessage};

use crate::behavior_test_kit::message_queue::MessageQueue;

/// Queues each message it is told for the inbox that owns it.
///
/// Mirrors the `FunctionRef` that Pekko's `TestInboxImpl` hands out.
pub(crate) struct InboxRef<T> {
  path: ActorPath,
  uid: i32,
  queue: MessageQueue,
  _message: PhantomData<fn(T)>,
}

impl<T> InboxRef<T> {
  pub(crate) fn new(path: ActorPath, uid: i32, queue: MessageQueue) -> Self {
    Self { path, uid, queue, _message: PhantomData }
  }
}

impl<T: Send + 'static> ActorRefImpl<T> for InboxRef<T> {
  fn tell(&self, message: T) {
    self.queue.push(Box::new(message));
  }

  fn tell_any(&self, message: ErasedMessage) {
    let (message, _) = message.into_parts();
    if TypeId::of::<T>() == TypeId::of::<Box<dyn Any + Send>>() {
      self.queue.push(Box::new(message));
    } else {
      self.queue.push(message);
    }
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
