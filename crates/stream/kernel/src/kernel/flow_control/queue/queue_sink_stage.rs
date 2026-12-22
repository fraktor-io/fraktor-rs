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

//! Reusable stage blueprint for `Sink.queue(maxConcurrentPulls)` (`QueueSink`, `Sinks.scala:288-383`).

use alloc::{boxed::Box, collections::VecDeque, format, vec, vec::Vec};
use core::marker::PhantomData;

use super::{
  pull_future::PullPromise,
  sink_queue_with_cancel::{InboxPull, SinkQueueInput},
  SinkQueueWithCancel,
};
use crate::kernel::{
  attributes::InputBufferAttribute,
  error::{AbruptStageTerminationError, StreamError},
  operators::{SharedCore, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const LABEL: &str = "queueSink";
const DEFAULT_MAX_BUFFER: u32 = 16;

/// Reusable sink stage whose materialized [`SinkQueueWithCancel`] pulls elements on demand (`QueueSink`).
pub struct QueueSinkStage<T> {
  max_concurrent_pulls: usize,
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for QueueSinkStage<T> {
  fn clone(&self) -> Self {
    Self { max_concurrent_pulls: self.max_concurrent_pulls, _element: PhantomData }
  }
}

impl<T> QueueSinkStage<T> {
  /// Creates a `QueueSinkStage` that lets `max_concurrent_pulls` pulls wait at once.
  ///
  /// The buffer holds up to the inherited `InputBuffer` maximum (default 16) elements.
  ///
  /// # Panics
  ///
  /// Panics if `max_concurrent_pulls == 0` (`Sinks.scala:291`).
  #[must_use]
  pub fn new(max_concurrent_pulls: usize) -> Self {
    assert!(max_concurrent_pulls > 0, "Max concurrent pulls must be greater than 0");
    Self { max_concurrent_pulls, _element: PhantomData }
  }
}

struct QueueSinkState<T> {
  buffer: VecDeque<Result<Option<T>, StreamError>>,
  current_requests: VecDeque<PullPromise<T>>,
  max_buffer: usize,
  max_concurrent_pulls: usize,
}

impl<T: Send + 'static> QueueSinkState<T> {
  fn handle_pull(&mut self, mut inbox: InboxPull<T>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(promise) = inbox.take() else {
      return Ok(());
    };
    if self.current_requests.len() == self.max_concurrent_pulls {
      promise.complete(Err(StreamError::from_message(format!(
        "IllegalStateException: Too many concurrent pulls. Specified maximum is {}. You have to wait for one \
         previous future to be resolved to send another request",
        self.max_concurrent_pulls
      ))));
    } else if self.buffer.is_empty() {
      self.current_requests.push_back(promise);
    } else {
      if self.buffer.len() == self.max_buffer && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      self.send_downstream(&promise, cx);
    }
    Ok(())
  }

  fn send_downstream(&mut self, promise: &PullPromise<T>, cx: &mut StageContext<'_>) {
    match self.buffer.pop_front() {
      | Some(Ok(Some(elem))) => promise.complete(Ok(Some(elem))),
      | Some(Ok(None)) => {
        promise.complete(Ok(None));
        cx.complete_stage();
      },
      | Some(Err(error)) => {
        promise.complete(Err(error.clone()));
        cx.fail_stage(error);
      },
      | None => {},
    }
  }

  fn enqueue_terminal(&mut self, terminal: Result<Option<T>, StreamError>) {
    self.buffer.push_back(terminal);
    while !self.current_requests.is_empty() && !self.buffer.is_empty() {
      if let (Some(promise), Some(head)) = (self.current_requests.pop_front(), self.buffer.pop_front()) {
        promise.complete(head);
      }
    }
  }
}

struct QueueSinkInHandler<T>(SharedCore<QueueSinkState<T>>);

impl<T: Send + 'static> InHandler for QueueSinkInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    self.0.run(|state| {
      state.buffer.push_back(Ok(Some(elem)));
      if let Some(promise) = state.current_requests.pop_front() {
        if let Some(head) = state.buffer.pop_front() {
          promise.complete(head);
        }
      }
      if state.buffer.len() < state.max_buffer {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      Ok(())
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|state| {
      state.enqueue_terminal(Ok(None));
      for promise in state.current_requests.drain(..) {
        promise.complete(Ok(None));
      }
      if state.buffer.is_empty() {
        cx.complete_stage();
      }
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|state| {
      state.enqueue_terminal(Err(error.clone()));
      for promise in state.current_requests.drain(..) {
        promise.complete(Err(error.clone()));
      }
      if state.buffer.is_empty() {
        cx.fail_stage(error);
      }
      Ok(())
    })
  }
}

impl<T: Send + 'static> SinkStage for QueueSinkStage<T> {
  type Mat = SinkQueueWithCancel<T>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let inherited = cx.inherited();
    let max_buffer = inherited.get::<InputBufferAttribute>().map_or(DEFAULT_MAX_BUFFER, InputBufferAttribute::max);
    let state = SharedCore::new(
      QueueSinkState::<T> {
        buffer: VecDeque::new(),
        current_requests: VecDeque::new(),
        max_buffer: usize::try_from(max_buffer).unwrap_or(usize::MAX),
        max_concurrent_pulls: self.max_concurrent_pulls,
      },
      LABEL,
    );
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(inherited.effective_cancellation_strategy());
    logic.set_pre_start(|stage_cx| {
      stage_cx.set_keep_going(true);
      stage_cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let cb_state = state.clone();
    let callback = logic.async_callback(move |stage_cx, input: SinkQueueInput<T>| match input {
      | SinkQueueInput::Pull(inbox) => cb_state.run(|inner| inner.handle_pull(inbox, stage_cx)),
      | SinkQueueInput::Cancel => {
        stage_cx.complete_stage();
        Ok(())
      },
    });
    let stop_state = state.clone();
    logic.set_post_stop_fallible(move || {
      stop_state.run(|inner| {
        for promise in inner.current_requests.drain(..) {
          promise.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(LABEL))));
        }
        Ok(())
      })
    });
    logic.set_in_handler(0, Box::new(QueueSinkInHandler(state)));
    Ok((logic, SinkQueueWithCancel::new(callback)))
  }
}
