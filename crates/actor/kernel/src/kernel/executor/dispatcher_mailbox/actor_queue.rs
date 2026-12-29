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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How the queue of one actor is made.

use alloc::boxed::Box;

use fraktor_actor_port::{execution_context_id, execution_host, sync::LockFactory};

use super::{super::executor_value::SharedTables, boxed_queue};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxKind, PushTimeout},
  },
  dispatch::{
    calling_thread::{CallingThreadQueue, ContextKeyFn},
    message_queue::{CustomQueue, MessageQueue, MessageQueueFactory},
  },
  sync::Arc,
};

/// Makes a queue that knows no actor.
type KernelQueue = Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>;

impl SharedTables {
  /// Returns what makes the queue of a mailbox of `kind`, which is no
  /// [custom](Self::custom_queue) one.
  pub(super) fn kernel_queue(
    &self,
    kind: MailboxKind,
    bounded_capacity: usize,
    push_timeout: PushTimeout,
    calling_thread: bool,
  ) -> KernelQueue {
    let (control, locks) = (Arc::clone(&self.control_messages), Arc::clone(&self.locks));
    let build = move || Self::new_queue(&kind, bounded_capacity, push_timeout, &control, &*locks);
    if !calling_thread {
      return Box::new(build);
    }
    let (build, locks, context_key) = (Arc::new(build), Arc::clone(&self.locks), self.context_key());
    Box::new(move || {
      let next = Arc::clone(&build);
      Self::calling_thread_queue(build(), Box::new(move || next()), Arc::clone(&context_key), &*locks)
    })
  }

  /// Returns the queue that `factory`, a mailbox type of the user's, makes once the actor
  /// has its reference. The factory gets the actor and the system
  /// (`Dispatcher.scala:123-124`). On the calling-thread dispatcher it does so for the
  /// queue of each thread that sends (`CallingThreadDispatcher.scala:355-359`).
  pub(super) fn custom_queue(&self, factory: Arc<dyn MessageQueueFactory>, calling_thread: bool) -> CustomQueue {
    let (system, locks) = (self.weak_system(), Arc::clone(&self.locks));
    let create = move |owner: &ActorRef| factory.create_queue(Some(owner), Some(&system), &*locks);
    if !calling_thread {
      return CustomQueue::new(Box::new(create), None);
    }
    let (create, locks, context_key) = (Arc::new(create), Arc::clone(&self.locks), self.context_key());
    let key = Arc::clone(&context_key);
    let make = move |owner: &ActorRef| {
      let (next, for_owner) = (Arc::clone(&create), owner.clone());
      Self::calling_thread_queue(create(owner), Box::new(move || next(&for_owner)), Arc::clone(&key), &*locks)
    };
    CustomQueue::new(Box::new(make), Some(context_key))
  }

  /// Makes the queue of an actor on the calling-thread dispatcher: `first` for the
  /// calling thread, and one from `next` for each other thread that sends.
  fn calling_thread_queue(
    first: Arc<dyn MessageQueue>,
    next: KernelQueue,
    context_key: ContextKeyFn,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let is_live = Box::new(|context| execution_host().is_context_live(context));
    boxed_queue(CallingThreadQueue::with_initial(first, next, context_key, is_live, locks))
  }

  /// Returns what names the calling context of a sender.
  fn context_key(&self) -> ContextKeyFn {
    let boundary = Arc::clone(&self.boundary);
    Arc::from(Box::new(move || {
      execution_context_id()
        .or_else(|| boundary.reentry_context_id())
        .filter(|context| *context != usize::MAX)
        .unwrap_or(0)
    }) as Box<dyn Fn() -> usize + Send + Sync>)
  }
}
