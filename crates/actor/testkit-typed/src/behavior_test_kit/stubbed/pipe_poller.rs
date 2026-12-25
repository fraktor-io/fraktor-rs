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

//! Synchronous inbox-driven poller for `BehaviorTestKit::pipe_to_self`.

use std::{
  any::Any,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex, PoisonError},
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel_domain::pattern::detached::{PollEnd, RunPhase};
use fraktor_actor_typed::context::PipedAdaptation;

use crate::behavior_test_kit::piped_run_envelope::ReadySlot;

type PipedFuture = Pin<Box<dyn Future<Output = PipedAdaptation<Box<dyn Any + Send>>> + Send>>;
type ScheduleRun = Box<dyn Fn(Arc<StubbedPipePoller>) + Send + Sync>;

/// Polls a piped future inside `BehaviorTestKit`, queueing each subsequent
/// poll into the stubbed actor's self inbox so `BehaviorTestKit::run_one`
/// drives it deterministically.
pub(crate) struct StubbedPipePoller {
  phase: Mutex<RunPhase>,
  future: Mutex<Option<PipedFuture>>,
  ready: ReadySlot,
  schedule: ScheduleRun,
}

impl StubbedPipePoller {
  pub(crate) fn new(future: PipedFuture, ready: ReadySlot, schedule: ScheduleRun) -> Arc<Self> {
    Arc::new(Self { phase: Mutex::new(RunPhase::Scheduled), future: Mutex::new(Some(future)), ready, schedule })
  }

  /// Polls the future at most once if a run was handed over.
  pub(crate) fn run(self: &Arc<Self>) {
    let polls = {
      let mut phase = self.phase.lock().unwrap_or_else(PoisonError::into_inner);
      let (next, polls) = phase.on_poll_begins();
      *phase = next;
      polls
    };
    if !polls {
      return;
    }
    let Some(mut future) = self.future.lock().unwrap_or_else(PoisonError::into_inner).take() else {
      return;
    };
    let waker = Waker::from(Arc::clone(self));
    let mut context = Context::from_waker(&waker);
    match future.as_mut().poll(&mut context) {
      | Poll::Ready(adapt) => {
        *self.phase.lock().unwrap_or_else(PoisonError::into_inner) = RunPhase::Ended;
        drop(future);
        let previous = self.ready.lock().unwrap_or_else(PoisonError::into_inner).replace(adapt);
        drop(previous);
      },
      | Poll::Pending => {
        let previous = self.future.lock().unwrap_or_else(PoisonError::into_inner).replace(future);
        debug_assert!(previous.is_none(), "only one poll runs at a time");
        let end = {
          let mut phase = self.phase.lock().unwrap_or_else(PoisonError::into_inner);
          let (next, end) = phase.on_poll_pends();
          *phase = next;
          end
        };
        match end {
          | PollEnd::Again => (self.schedule)(Arc::clone(self)),
          | PollEnd::Wait => {},
          | PollEnd::Release => self.drop_future(),
        }
      },
    }
  }

  /// Releases the future when the stubbed context or a queued run is dropped.
  pub(crate) fn release(&self) {
    let releases = {
      let mut phase = self.phase.lock().unwrap_or_else(PoisonError::into_inner);
      let (next, releases) = phase.on_release();
      *phase = next;
      releases
    };
    if releases {
      self.drop_future();
    }
  }

  fn drop_future(&self) {
    let future = self.future.lock().unwrap_or_else(PoisonError::into_inner).take();
    drop(future);
  }
}

impl Wake for StubbedPipePoller {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    let schedules = {
      let mut phase = self.phase.lock().unwrap_or_else(PoisonError::into_inner);
      let (next, schedules) = phase.on_wake();
      *phase = next;
      schedules
    };
    if schedules {
      (self.schedule)(Arc::clone(self));
    }
  }
}
