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

//! A handle that re-enters a stage from the outside (`AsyncCallback`, `GraphStage.scala:1433-1530`).

use core::task::Waker;

use fraktor_stream_domain::async_slots::AsyncCallbackPhase;

use super::{AsyncFeedback, CallbackShared, CallbackWaker, FeedbackPromise};
use crate::kernel::{
  buffer::release,
  stage::{AsyncInput, WakeGate},
  sync::{Arc, Weak},
};

/// Runs a handler in its stage, safely from any thread (`getAsyncCallback(handler)`).
///
/// A stage creates its callbacks with [`StageLogic::async_callback`](crate::kernel::stage::StageLogic::async_callback)
/// or [`StageContext::async_callback`](crate::kernel::stage::StageContext::async_callback). An event invoked
/// before the stage starts waits, in order, until the interpreter starts the stage; after the
/// stage stops, an event is dropped and [`invoke_with_feedback`](Self::invoke_with_feedback) fails
/// with [`StreamDetachedError`](crate::kernel::error::StreamDetachedError). The owner of the
/// interpreter runs the delivered events with
/// [`GraphInterpreter::run_async_inputs`](crate::kernel::interpreter::GraphInterpreter::run_async_inputs).
///
/// The handle holds the callback weakly: a handle kept by a long-lived registry, or captured by
/// the stage's own handler, does not keep the stage alive.
pub struct AsyncCallback<T> {
  shared: Weak<CallbackShared<T>>,
}

impl<T> Clone for AsyncCallback<T> {
  fn clone(&self) -> Self {
    Self { shared: self.shared.clone() }
  }
}

impl<T: Send + 'static> AsyncCallback<T> {
  pub(crate) fn new(shared: &Arc<CallbackShared<T>>) -> Self {
    Self { shared: Arc::downgrade(shared) }
  }

  /// Sends `event` to the stage (`invoke`).
  pub fn invoke(&self, event: T) {
    if let Some(shared) = self.shared.upgrade() {
      shared.enqueue(event, None, AsyncInput::callback);
    } else {
      release(event);
    }
  }

  /// Sends `event` as a cross-island `BoundaryEvent` via the hosting actor's mailbox protocol
  /// (`ActorGraphInterpreter.scala:179-203,551-557`).
  pub(crate) fn invoke_boundary(&self, event: T) {
    if let Some(shared) = self.shared.upgrade() {
      shared.enqueue(event, None, AsyncInput::boundary);
    } else {
      release(event);
    }
  }

  /// Sends `event` to the stage and returns the feedback that completes once the handler ran
  /// (`invokeWithFeedback`).
  pub fn invoke_with_feedback(&self, event: T) -> AsyncFeedback {
    let Some(shared) = self.shared.upgrade().filter(|shared| !shared.is_stopped()) else {
      release(event);
      return FeedbackPromise::failed(CallbackShared::<T>::detached());
    };
    let promise = FeedbackPromise::new();
    let feedback = promise.feedback();
    shared.enqueue(event, Some(promise), AsyncInput::callback);
    feedback
  }

  /// Returns the phase of the callback; a callback whose stage is gone is stopped.
  #[must_use]
  pub fn phase(&self) -> AsyncCallbackPhase {
    self.shared.upgrade().map_or(AsyncCallbackPhase::Stopped, |shared| shared.phase())
  }

  /// Returns the number of events waiting for the stage to start.
  #[must_use]
  pub fn queued_before_start(&self) -> usize {
    self.shared.upgrade().map_or(0, |shared| shared.queued_before_start())
  }
}

impl<T: Clone + Send + Sync + 'static> AsyncCallback<T> {
  /// Returns a waker that invokes this callback with `event` (`future.onComplete(cb.invoke)`), and
  /// the gate that keeps it to one queued input until the stage polls the future again.
  pub(crate) fn waker(&self, event: T) -> (Waker, WakeGate) {
    let gate = WakeGate::new();
    (Waker::from(Arc::new(CallbackWaker::new(self.clone(), event, gate.clone()))), gate)
  }
}
