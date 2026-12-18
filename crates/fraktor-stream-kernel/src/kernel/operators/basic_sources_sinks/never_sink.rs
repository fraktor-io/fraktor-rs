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

//! Reusable `Sink.never` (`GraphStages.scala:494-510`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::{sink::SinkCompletion, SinkStage},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

/// A sink that never pulls upstream and completes or fails only when upstream terminates.
pub struct NeverSink<T> {
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for NeverSink<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for NeverSink<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> NeverSink<T> {
  /// Creates a reusable `Sink.never`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct NeverInHandler {
  completion: SinkCompletion,
}

impl InHandler for NeverInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let error = StreamError::from_message("never sink received unexpected push");
    self.completion.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.completion.complete(Ok(()));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.completion.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static> SinkStage for NeverSink<T> {
  type Mat = SinkCompletion;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let completion = SinkCompletion::new();
    let stop_completion = completion.clone();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("neverSink");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_post_stop(move || {
      stop_completion.complete(Err(StreamError::from_error(AbruptStageTerminationError::new("neverSink"))));
    });
    logic.set_in_handler(0, Box::new(NeverInHandler { completion: completion.clone() }));
    Ok((logic, completion))
  }
}
