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

//! What every handle of one async callback shares (`ConcurrentAsyncCallback`,
//! `GraphStage.scala:1462-1530`).

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use fraktor_stream_kernel_domain::async_slots::{AsyncCallbackPhase, AsyncInvokeDecision};

use super::{AsyncCallbackLifecycle, CallbackState, FeedbackPromise, StopLeftovers, TrackedFeedback};
use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  stage::{AsyncBinding, InputAction, StageContext},
  sync::{Arc, LockCell, Weak},
};

pub(crate) type CallbackHandler<T> = Box<dyn FnMut(&mut StageContext<'_>, T) -> Result<(), StreamError> + Send>;

type Pending<T> = (T, TrackedFeedback);

/// The phase, the early events, the waiting feedbacks and the handler of one async callback.
pub(crate) struct CallbackShared<T> {
  state: LockCell<CallbackState<T>>,
  handler: LockCell<Option<CallbackHandler<T>>>,
}

impl<T: Send + 'static> CallbackShared<T> {
  pub(crate) fn new(handler: CallbackHandler<T>) -> Self {
    Self { state: LockCell::new(CallbackState::new()), handler: LockCell::new(Some(handler)) }
  }

  pub(crate) fn detached() -> StreamError {
    StreamError::from_error(StreamDetachedError)
  }

  pub(crate) fn phase(&self) -> AsyncCallbackPhase {
    self.state.with(|state| state.phase)
  }

  pub(crate) fn queued_before_start(&self) -> usize {
    self.state.with(|state| state.before_start.len())
  }

  /// Queues, dispatches or rejects `event` (`invokeWithPromise`). Every event of this callback
  /// enters the interpreter's queue under the callback's lock, so the events keep their order
  /// even when `onStart` flushes the ones that came early.
  pub(crate) fn enqueue(self: &Arc<Self>, event: T, promise: Option<FeedbackPromise>) {
    let mut item = Some((event, promise));
    let mut woken = None;
    let rejected: Option<Pending<T>> = self.state.with(|state| match state.phase.on_invoke() {
      | AsyncInvokeDecision::Queue => {
        if let Some((event, promise)) = item.take() {
          let tracked = state.track(promise);
          state.before_start.push_back((event, tracked));
        }
        None
      },
      | AsyncInvokeDecision::Dispatch => {
        let target = state.binding.as_ref().and_then(|binding| binding.queue().upgrade().map(|q| (q, binding.stage())));
        match (target, item.take()) {
          | (Some((queue, stage)), Some((event, promise))) => {
            let tracked = state.track(promise);
            queue.push(stage, self.action(event, tracked));
            woken = Some(queue);
            None
          },
          | (_, rest) => rest.map(|(event, promise)| (event, promise.map(|promise| (0, promise)))),
        }
      },
      | AsyncInvokeDecision::Reject => item.take().map(|(event, promise)| (event, promise.map(|promise| (0, promise)))),
    });
    if let Some(queue) = woken {
      queue.wake();
    }
    if let Some((event, promise)) = rejected {
      drop(event);
      if let Some((_, promise)) = promise {
        promise.complete(Err(Self::detached()));
      }
    }
  }

  /// Dispatches `event` as a cross-island `BoundaryEvent` mailbox message when the target stage
  /// is running inside an `ActorGraphInterpreter`, queueing before start or dropping after stop.
  pub(crate) fn enqueue_boundary(self: &Arc<Self>, event: T) {
    let mut item = Some(event);
    let mut dispatch = None;
    let rejected: Option<T> = self.state.with(|state| match state.phase.on_invoke() {
      | AsyncInvokeDecision::Queue => {
        if let Some(event) = item.take() {
          state.before_start.push_back((event, None));
        }
        None
      },
      | AsyncInvokeDecision::Dispatch => {
        let target = state.binding.as_ref().and_then(|binding| binding.queue().upgrade().map(|q| (q, binding.stage())));
        match (target, item.take()) {
          | (Some((queue, stage)), Some(event)) => {
            dispatch = Some((queue, stage, self.action(event, None)));
            None
          },
          | (_, rest) => rest,
        }
      },
      | AsyncInvokeDecision::Reject => item.take(),
    });
    if let Some((queue, stage, action)) = dispatch {
      queue.dispatch_boundary(stage, action);
    }
    drop(rejected);
  }

  /// Returns whether the stage stopped, so that a new feedback fails at once (`addToWaiting`).
  pub(crate) fn is_stopped(&self) -> bool {
    self.phase() == AsyncCallbackPhase::Stopped
  }

  fn action(self: &Arc<Self>, event: T, promise: TrackedFeedback) -> InputAction {
    let shared = Arc::downgrade(self);
    Box::new(move |cx| Self::run_weak(&shared, cx, event, promise))
  }

  fn run_weak(
    shared: &Weak<Self>,
    cx: &mut StageContext<'_>,
    event: T,
    promise: TrackedFeedback,
  ) -> Result<(), StreamError> {
    match shared.upgrade() {
      | Some(shared) => shared.run(cx, event, promise),
      | None => {
        drop(event);
        if let Some((_, promise)) = promise {
          promise.complete(Err(Self::detached()));
        }
        Ok(())
      },
    }
  }

  /// Hands the events that came before the start to the interpreter, in order (`onStart`).
  fn start_on(self: &Arc<Self>, binding: &AsyncBinding) {
    let mut woken = None;
    let orphaned: Vec<Pending<T>> = self.state.with(|state| {
      state.phase = state.phase.on_start();
      if state.phase != AsyncCallbackPhase::Running {
        return Vec::new();
      }
      state.binding = Some(binding.clone());
      let early = mem::take(&mut state.before_start);
      match binding.queue().upgrade() {
        | Some(queue) => {
          let queued = !early.is_empty();
          for (event, promise) in early {
            queue.push(binding.stage(), self.action(event, promise));
          }
          woken = queued.then_some(queue);
          Vec::new()
        },
        | None => early.into_iter().collect(),
      }
    });
    if let Some(queue) = woken {
      queue.wake();
    }
    for (event, promise) in orphaned {
      drop(event);
      if let Some((_, promise)) = promise {
        promise.complete(Err(Self::detached()));
      }
    }
  }

  /// Closes the intake of the callback: later events are rejected (`onStop`). Returns the
  /// feedbacks still waiting and everything the callback held, so that the stage drops and
  /// notifies them outside every lock, after it closed all its callbacks.
  pub(crate) fn close_intake(&self) -> StopLeftovers {
    let (early, waiting, binding) = self.state.with(|state| {
      state.phase = state.phase.on_stop();
      (mem::take(&mut state.before_start), mem::take(&mut state.in_progress), state.binding.take())
    });
    let handler = self.handler.with(Option::take);
    StopLeftovers::new(waiting.into_values().collect(), Box::new((early, handler, binding)))
  }

  /// Runs the handler on `event` in the stage (`runAsyncInput`): the feedback succeeds when the
  /// handler returns, and fails with its error, which also fails the stage. A panic of the handler
  /// is such an error on a host that catches panics (`case NonFatal(ex)`,
  /// `GraphInterpreter.scala:597-603`): the handler is put back and the feedback fails with the
  /// panic. A host that cannot unwind (`no_std`) aborts on the panic instead.
  fn run(&self, cx: &mut StageContext<'_>, event: T, promise: TrackedFeedback) -> Result<(), StreamError> {
    let handler = if self.phase().runs_handler() { self.handler.with(Option::take) } else { None };
    let Some(mut handler) = handler else {
      drop(event);
      return Ok(());
    };
    let result = StreamError::catching(|| handler(cx, event)).and_then(|outcome| outcome);
    let stale =
      if self.phase().runs_handler() { self.handler.with(|slot| slot.replace(handler)) } else { Some(handler) };
    drop(stale);
    if let Some((key, promise)) = promise {
      let tracked = self.state.with(|state| state.forget(key));
      drop(tracked);
      promise.complete(result.clone());
    }
    result
  }
}

impl<T: Send + 'static> AsyncCallbackLifecycle for Arc<CallbackShared<T>> {
  fn start(&self, binding: &AsyncBinding) {
    self.start_on(binding);
  }

  fn close(&self) -> StopLeftovers {
    self.close_intake()
  }
}
