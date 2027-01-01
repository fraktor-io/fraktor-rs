// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shared `ActorRefImpl` for `ActorContext::message_adapter`.

use std::any::Any;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_kernel::internal::actor_ref::{ActorRefImpl, ErasedMessage};

use crate::behavior_test_kit::{adapt_registered::AdaptRegistered, message_queue::MessageQueue};

/// Queues incoming erased messages as [`AdaptRegistered`] envelopes on the
/// owning actor's self inbox so that `BehaviorTestKit::run_one` adapts them
/// inside the actor's execution turn.
pub(crate) struct RegisteredAdapterRef {
  path: ActorPath,
  uid: i32,
  queue: MessageQueue,
}

impl RegisteredAdapterRef {
  /// Creates a `RegisteredAdapterRef` at `path` with `uid` pushing to `queue`.
  pub(crate) fn new(path: ActorPath, uid: i32, queue: MessageQueue) -> Self {
    Self { path, uid, queue }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for RegisteredAdapterRef {
  fn tell(&self, message: Box<dyn Any + Send>) {
    let message_type = (*message).type_id();
    self.queue.push(Box::new(AdaptRegistered::new(message_type, message)));
  }

  /// Queues a message of any type. Pekko's reference takes `Any`, and the actor looks for the adapter when it
  /// takes the message (`ActorContextImpl.scala:326-328`).
  fn tell_any(&self, message: ErasedMessage) {
    let (message, _) = message.into_parts();
    self.tell(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
