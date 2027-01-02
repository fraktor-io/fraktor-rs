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

//! Reusable stage blueprint for `Source.queue(bufferSize)` (`BoundedSourceQueue.scala:29-183`).

#[cfg(test)]
#[path = "bounded_queue_stage_test.rs"]
mod tests;

use alloc::{boxed::Box, vec};
use core::{marker::PhantomData, mem};

use super::{
  bounded_source_queue::{BoundedQueueCore, BoundedState},
  BoundedSourceQueue, QueueOfferResult,
};
use crate::kernel::{
  buffer::ElementBuffer,
  error::{NoMoreElementsNeededError, StreamDetachedError, StreamError},
  operators::SourceStage,
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const OUT: OutletId = OutletId::new(0);

enum RunAction<T> {
  Push(T, bool),
  Complete,
  Fail(StreamError, ElementBuffer<T>),
  Idle,
}

/// Reusable bounded source queue stage (`BoundedSourceQueueStage`).
pub struct BoundedQueueStage<T> {
  buffer_size: usize,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for BoundedQueueStage<T> {
  fn clone(&self) -> Self {
    Self { buffer_size: self.buffer_size, _element: PhantomData }
  }
}

impl<T> BoundedQueueStage<T> {
  /// Creates a bounded source queue stage with `buffer_size` capacity.
  ///
  /// # Panics
  ///
  /// Panics if `buffer_size == 0` (`BoundedSourceQueue.scala:43`).
  #[must_use]
  pub fn new(buffer_size: usize) -> Self {
    assert!(buffer_size > 0, "bufferSize must be greater than 0");
    Self { buffer_size, _element: PhantomData }
  }
}

fn run_bounded_stage<T: Send + 'static>(
  core: &Arc<LockCell<BoundedQueueCore<T>>>,
  cx: &mut StageContext<'_>,
) -> Result<(), StreamError> {
  let available = cx.is_available_out(OUT);
  let action = core.with(|inner| {
    if let BoundedState::Done(QueueOfferResult::Failure(err)) = &inner.state {
      return RunAction::Fail(err.clone(), mem::take(&mut inner.buffer));
    }
    let closed = matches!(inner.state, BoundedState::Done(QueueOfferResult::QueueClosed));
    if available {
      if let Some(elem) = inner.buffer.pop_front() {
        return RunAction::Push(elem, closed && inner.buffer.is_empty());
      }
      if closed {
        return RunAction::Complete;
      }
      inner.state = BoundedState::NeedsActivation;
    } else if closed && inner.buffer.is_empty() {
      return RunAction::Complete;
    }
    RunAction::Idle
  });
  match action {
    | RunAction::Push(elem, complete_after) => {
      cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
      if complete_after {
        cx.complete_stage();
      }
    },
    | RunAction::Complete => cx.complete_stage(),
    | RunAction::Fail(err, discarded) => {
      drop(discarded);
      cx.fail_stage(err);
    },
    | RunAction::Idle => {},
  }
  Ok(())
}

struct BoundedOutHandler<T>(Arc<LockCell<BoundedQueueCore<T>>>);

impl<T: Send + 'static> OutHandler for BoundedOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    run_bounded_stage(&self.0, cx)
  }

  /// Later offers answer with `cause`, whatever its kind (`BoundedSourceQueue.scala:64-67`). No cause is
  /// `NoMoreElementsNeeded` (`GraphStage.scala:768`).
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let told = cause.clone().unwrap_or_else(|| StreamError::from_error(NoMoreElementsNeededError));
    let discarded = self.0.with(|inner| {
      if !matches!(inner.state, BoundedState::Done(_)) {
        inner.state = BoundedState::Done(QueueOfferResult::Failure(told));
      }
      mem::take(&mut inner.buffer)
    });
    drop(discarded);
    cx.cancel_stage(cause);
    Ok(())
  }
}

impl<T: Send + 'static> SourceStage for BoundedQueueStage<T> {
  type Mat = BoundedSourceQueue<T>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let core = Arc::new(LockCell::new(BoundedQueueCore::<T>::new(self.buffer_size)));
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("boundedSourceQueue");
    logic.set_attributes(cx.inherited());
    let (act_core, stop_core) = (core.clone(), core.clone());
    let activation = logic.async_callback(move |stage_cx, ()| run_bounded_stage(&act_core, stage_cx));
    core.with(|inner| inner.activation = Some(activation));
    logic.set_out_handler(0, Box::new(BoundedOutHandler(core.clone())));
    logic.set_post_stop_fallible(move || {
      let discarded = stop_core.with(|inner| {
        if !matches!(inner.state, BoundedState::Done(_)) {
          inner.state =
            BoundedState::Done(QueueOfferResult::Failure(StreamError::no_stack_trace(StreamDetachedError::default())));
        }
        mem::take(&mut inner.buffer)
      });
      drop(discarded);
      Ok(())
    });
    Ok((logic, BoundedSourceQueue::new(core)))
  }
}
