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

//! The reference of an inbox whose messages are boxed.

use std::any::Any;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_kernel::internal::actor_ref::{ActorRefImpl, ErasedMessage};

use crate::behavior_test_kit::message_queue::MessageQueue;

/// A reference that queues each boxed message it is sent as it is.
///
/// The stubbed context returns it for a spawned child, whose message type it
/// does not know.
pub(crate) struct AnyInboxRef {
  path: ActorPath,
  uid: i32,
  queue: MessageQueue,
}

impl AnyInboxRef {
  pub(crate) fn new(path: ActorPath, uid: i32, queue: MessageQueue) -> Self {
    Self { path, uid, queue }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for AnyInboxRef {
  fn tell(&self, message: Box<dyn Any + Send>) {
    self.queue.push(message);
  }

  fn tell_any(&self, message: ErasedMessage) {
    let (message, _) = message.into_parts();
    self.queue.push(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
