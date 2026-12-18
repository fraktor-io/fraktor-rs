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

//! Reusable stage blueprint for `Flow.watchTermination` (`TerminationWatcher`,
//! `GraphStages.scala:134-180`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::WatchTerminationFuture;
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "terminationWatcher";

/// A pass-through flow whose materialized [`WatchTerminationFuture`] resolves when the stream
/// terminates (`Flow.watchTermination`).
///
/// Upstream completion and a normal downstream cancellation (`NoMoreElementsNeeded`,
/// `StageWasCompleted`) resolve it to `Ok(())`; an upstream failure or any other cancellation
/// cause resolves it to that error; a stop without a terminal signal resolves it to
/// [`AbruptStageTerminationError`].
pub struct WatchTerminationFlow<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for WatchTerminationFlow<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for WatchTerminationFlow<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> WatchTerminationFlow<T> {
  /// Creates a reusable `Flow.watchTermination` blueprint; every materialization gets a fresh future.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct WatchHandler<T> {
  finish: WatchTerminationFuture,
  _element: PhantomData<fn() -> T>,
}

impl<T> WatchHandler<T> {
  const fn new(finish: WatchTerminationFuture) -> Self {
    Self { finish, _element: PhantomData }
  }
}

impl<T: Send + 'static> InHandler for WatchHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.finish.complete(Ok(()));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.finish.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> OutHandler for WatchHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let outcome = match &cause {
      | Some(error) if !StageContext::cancel_cause_kind(Some(error)).is_normal_cancellation() => Err(error.clone()),
      | _ => Ok(()),
    };
    self.finish.complete(outcome);
    cx.cancel_stage(cause);
    Ok(())
  }
}

impl<T: Send + 'static> TypedFlowStage for WatchTerminationFlow<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for WatchTerminationFlow<T> {
  type Mat = WatchTerminationFuture;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let finish = WatchTerminationFuture::new();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(WatchHandler::<T>::new(finish.clone())));
    logic.set_out_handler(0, Box::new(WatchHandler::<T>::new(finish.clone())));
    let stop_finish = finish.clone();
    logic.set_post_stop(move || {
      stop_finish.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(LABEL))));
    });
    Ok((logic, finish))
  }
}
