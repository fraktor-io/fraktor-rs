// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A piped future that a `BehaviorTestKit` can release.

use std::{
  any::Any,
  future::Future,
  mem,
  pin::Pin,
  sync::{Mutex, PoisonError},
  task::{Context, Poll},
};

use fraktor_actor_typed_kernel::context::PipedAdaptation;

type PipedFuture = Pin<Box<dyn Future<Output = PipedAdaptation<Box<dyn Any + Send>>> + Send>>;

enum PipeSlot {
  Waiting(PipedFuture),
  /// A poll has the future, and lets it go at its end when it was released
  /// meanwhile.
  Polling,
  Released,
}

/// Holds the future of a `pipe_to_self` call, so that the test kit can drop it
/// while its waker is still held. The kernel's `DetachedFuture` polls it.
pub(crate) struct StubbedPipe {
  slot: Mutex<PipeSlot>,
}

impl StubbedPipe {
  pub(crate) fn new(future: PipedFuture) -> Self {
    Self { slot: Mutex::new(PipeSlot::Waiting(future)) }
  }

  fn replace(&self, next: PipeSlot) -> PipeSlot {
    mem::replace(&mut *self.slot.lock().unwrap_or_else(PoisonError::into_inner), next)
  }

  /// Polls the future outside the lock. A released one stays pending.
  pub(crate) fn poll(&self, context: &mut Context<'_>) -> Poll<PipedAdaptation<Box<dyn Any + Send>>> {
    let PipeSlot::Waiting(mut future) = self.replace(PipeSlot::Polling) else {
      drop(self.replace(PipeSlot::Released));
      return Poll::Pending;
    };
    let polled = future.as_mut().poll(context);
    let next = if polled.is_ready() { PipeSlot::Released } else { PipeSlot::Waiting(future) };
    if matches!(self.replace(next), PipeSlot::Released) {
      drop(self.replace(PipeSlot::Released));
    }
    polled
  }

  /// Drops the future, unless a poll has it.
  pub(crate) fn release(&self) {
    drop(self.replace(PipeSlot::Released));
  }
}
