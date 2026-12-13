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

//! `Sink.onComplete` (`Sink.scala`, `FlowOnCompleteSpec`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{completion_callback::CompletionCallback, SinkStage};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};

/// Consumes every element and calls a callback once with the stream's terminal signal.
///
/// An abrupt stop (for example materializer shutdown) reports an `AbruptTerminationError`.
pub struct OnCompleteSink<T> {
  callback: CompletionCallback,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> OnCompleteSink<T> {
  /// Creates a `Sink.onComplete(callback)`.
  #[must_use]
  pub fn new(callback: impl FnOnce(Result<(), StreamError>) + Send + 'static) -> Self {
    Self { callback: CompletionCallback::new(callback), _element: PhantomData }
  }
}

struct DrainingInHandler<T> {
  callback: CompletionCallback,
  on_element: Option<Box<dyn FnMut(T) + Send>>,
  decider: SupervisionDecider,
}

impl<T: Send + 'static> InHandler for DrainingInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    if let Some(f) = self.on_element.as_mut() {
      // `Sink.foreach` runs `f` through a supervised `map` (`Sink.scala`): `Resume`/`Restart`
      // drop the element and keep consuming, `Stop` fails the sink. A panicking decider fails the
      // sink with its own panic, reported to the callback as the cause.
      if let Err(error) = StreamError::catching(|| f(elem)) {
        let decider = &self.decider;
        let failure = match StreamError::catching(|| decider.resolve_outcome(&error)) {
          | Ok(SupervisionOutcome::FailStage) => Some(error),
          | Ok(SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull) => None,
          | Err(decider_panic) => Some(decider_panic),
        };
        if let Some(failure) = failure {
          cx.fail_stage(failure.clone());
          self.callback.complete(Err(failure));
          return Ok(());
        }
      }
    }
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    self.callback.complete(Ok(()));
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error.clone());
    self.callback.complete(Err(error));
    Ok(())
  }
}

/// Builds a sink logic that pulls on start, feeds `on_element` under the inherited supervision
/// strategy and cancellation strategy, and reports completion once.
pub(crate) fn draining_logic<T: Send + 'static>(
  in_conn: usize,
  label: &str,
  inherited: &Attributes,
  callback: CompletionCallback,
  on_element: Option<Box<dyn FnMut(T) + Send>>,
) -> StageLogic {
  let decider = inherited.supervision_decider();
  let mut logic = StageLogic::new(vec![in_conn], Vec::new());
  logic.set_label(label);
  logic.set_supervision_decider(decider.clone());
  logic.set_cancellation_strategy(inherited.effective_cancellation_strategy());
  logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let on_stop = callback.clone();
  logic.set_post_stop(move || on_stop.abort());
  logic.set_in_handler(0, Box::new(DrainingInHandler { callback, on_element, decider }));
  logic
}

impl<T: Send + 'static> SinkStage for OnCompleteSink<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, inherited: &Attributes) -> StageLogic {
    draining_logic::<T>(in_conn, "onCompleteSink", inherited, self.callback, None)
  }
}
