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

//! The time that the streams get to end (`scheduleShutdownStreamsTimeout`, `ArteryTransport.scala:712-714`).

use alloc::boxed::Box;
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Cancellable, FnSchedulerTask, Scheduler, TaskExecutor},
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::LockCell;

#[derive(Default)]
struct Slot {
  has_passed: bool,
  waker: Option<Waker>,
}

/// Ready once the time has passed.
pub(crate) struct ShutdownDeadline {
  slot: Arc<LockCell<Slot>>,
  task: Option<Arc<dyn Cancellable>>,
}

impl ShutdownDeadline {
  /// The deadline after `delay`. A scheduler that has closed makes it pass at once (`ArteryTransport.scala:689-695`).
  pub(crate) fn after(delay: Duration, scheduler: &dyn Scheduler, executor: Arc<dyn TaskExecutor>) -> Self {
    let slot = Arc::new(LockCell::new(SpinLockFactory.new_lock(), Slot::default()));
    let passing = Arc::clone(&slot);
    let pass = move || {
      let waker = passing.with(|slot| {
        slot.has_passed = true;
        slot.waker.take()
      });
      if let Some(waker) = waker {
        waker.wake();
      }
    };
    let task = scheduler.schedule_once(delay, Arc::new(FnSchedulerTask::new(pass)), executor).ok();
    if task.is_none() {
      slot.with(|slot| slot.has_passed = true);
    }
    Self { slot, task }
  }

  /// Waits for `work`, but not beyond the deadline.
  pub(crate) async fn limit(self, work: impl Future<Output = ()> + Send) {
    Limited { deadline: self, work: Box::pin(work) }.await;
  }
}

impl Drop for ShutdownDeadline {
  fn drop(&mut self) {
    if let Some(task) = self.task.take() {
      task.cancel();
    }
  }
}

struct Limited<'a> {
  deadline: ShutdownDeadline,
  work: Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
}

impl Future for Limited<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    if self.work.as_mut().poll(context).is_ready() {
      return Poll::Ready(());
    }
    let waker = context.waker().clone();
    let (has_passed, unused) = self
      .deadline
      .slot
      .with(|slot| (slot.has_passed, if slot.has_passed { Some(waker) } else { slot.waker.replace(waker) }));
    drop(unused);
    if has_passed {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}
