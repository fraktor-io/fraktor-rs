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

//! The queue of the messages sent to an inbox.

use std::{
  any::Any,
  collections::VecDeque,
  mem,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// The messages that wait. The ones that nobody takes go one by one, each with its own panic.
type Messages = DropOneByOne<VecDeque<Box<dyn Any + Send>>>;

/// The messages sent to one inbox, oldest first, with their type erased.
///
/// The queue of a spawned child is made before the test names the child's
/// message type, so the queue holds boxed messages and the typed inbox
/// unboxes them.
#[derive(Clone, Default)]
pub(crate) struct MessageQueue {
  messages: Arc<Mutex<Messages>>,
}

impl MessageQueue {
  pub(crate) fn push(&self, message: Box<dyn Any + Send>) {
    self.lock().push_back(message);
  }

  /// Returns a function that pushes to this queue while the queue lives,
  /// and drops the message once the queue is gone, so that what the
  /// function's owner keeps does not keep the queue alive.
  pub(crate) fn weak_pusher(&self) -> impl Fn(Box<dyn Any + Send>) + Send + Sync + 'static {
    let messages = Arc::downgrade(&self.messages);
    move |message| {
      if let Some(messages) = messages.upgrade() {
        messages.lock().unwrap_or_else(PoisonError::into_inner).push_back(message);
      }
    }
  }

  pub(crate) fn pop(&self) -> DropOneByOne<Option<Box<dyn Any + Send>>> {
    DropOneByOne(self.lock().pop_front())
  }

  pub(crate) fn take_all(&self) -> Messages {
    mem::take(&mut *self.lock())
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.lock().is_empty()
  }

  fn lock(&self) -> MutexGuard<'_, Messages> {
    self.messages.lock().unwrap_or_else(PoisonError::into_inner)
  }
}
