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

//! Reusable `Sink.onComplete` (`Sink.scala:560-592`, `FlowOnCompleteSpec`).

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::supervision::SupervisionOutcome;

use super::completion_callback::CompletionCallback;
use crate::kernel::operators::SinkStage;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type OnCompleteFn = Arc<dyn Fn(Result<(), StreamError>) + Send + Sync>;

/// Consumes every element and calls a shared callback once per materialization with the stream's
/// terminal signal.
///
/// An abrupt stop (for example materializer shutdown) reports an
/// [`AbruptStageTerminationError`](crate::kernel::error::AbruptStageTerminationError).
pub struct OnCompleteSink<T> {
  callback: OnCompleteFn,
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for OnCompleteSink<T> {
  fn clone(&self) -> Self {
    Self { callback: self.callback.clone(), _element: PhantomData }
  }
}

impl<T: Send + 'static> OnCompleteSink<T> {
  /// Creates a reusable `Sink.onComplete(callback)`.
  #[must_use]
  pub fn new(callback: impl Fn(Result<(), StreamError>) + Send + Sync + 'static) -> Self {
    let callback: OnCompleteFn = Arc::from(Box::new(callback) as Box<dyn Fn(Result<(), StreamError>) + Send + Sync>);
    Self { callback, _element: PhantomData }
  }
}

struct DrainingInHandler<T> {
  callback: CompletionCallback,
  on_element: Option<Arc<dyn Fn(T) + Send + Sync>>,
  decider: SupervisionDecider,
}

impl<T: Send + 'static> InHandler for DrainingInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    if let Some(f) = self.on_element.as_ref() {
      // `ForeachSink` supervises `f` as the `map` of `Sink.foreach` does (`Ops.scala:72-82`): `Resume`/`Restart`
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
  on_element: Option<Arc<dyn Fn(T) + Send + Sync>>,
) -> StageLogic {
  let decider = inherited.supervision_decider();
  let mut logic = StageLogic::new(vec![in_conn], Vec::new());
  logic.set_label(label);
  logic.set_supervision_decider(decider.clone());
  logic.set_attributes(inherited);
  logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let on_stop = callback.clone();
  let stage = String::from(label);
  logic.set_post_stop(move || on_stop.abort(&stage));
  logic.set_in_handler(0, Box::new(DrainingInHandler { callback, on_element, decider }));
  logic
}

impl<T: Send + 'static> SinkStage for OnCompleteSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let cb = self.callback.clone();
    let per_run = CompletionCallback::new(move |outcome| cb(outcome));
    Ok((draining_logic::<T>(in_conn, "onCompleteSink", cx.inherited(), per_run, None), NotUsed))
  }
}
