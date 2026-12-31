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

//! The stage of the callback of `Sink.onComplete` (`Sink.scala:562-597`), which runs in front of `Sink.ignore`.

use alloc::{boxed::Box, vec};
use core::{error::Error, marker::PhantomData};

use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::{FlowStage, TypedFlowStage},
  shape::InletId,
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const LABEL: &str = "onCompleteStage";

type BoxedCallback = Box<dyn Fn(Result<(), StreamError>) -> Result<(), StreamError> + Send + Sync>;
type Callback = Arc<dyn Fn(Result<(), StreamError>) -> Result<(), StreamError> + Send + Sync>;

/// Drops every element, and calls a function with the end of the stream before it ends itself.
pub(crate) struct OnCompleteStage<T> {
  callback: Callback,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static> OnCompleteStage<T> {
  /// An `Err` of `callback` counts as an exception that it throws, and so does a panic.
  pub(crate) fn new<E: Error + Send + Sync + 'static>(
    callback: impl Fn(Result<(), StreamError>) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedCallback =
      Box::new(move |end| StreamError::catching(|| callback(end))?.map_err(StreamError::from_error));
    Self { callback: Arc::from(boxed), _element: PhantomData }
  }
}

struct OnCompleteHandler {
  callback: Callback,
  /// Set once the callback has returned, so `post_stop` calls again a callback that has failed.
  completion_signalled: bool,
}

impl InOutHandler for OnCompleteHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    (self.callback)(Err(error.clone()))?;
    self.completion_signalled = true;
    cx.fail_stage(error);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.callback)(Ok(()))?;
    self.completion_signalled = true;
    cx.complete_stage();
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    if self.completion_signalled {
      return Ok(());
    }
    (self.callback)(Err(StreamError::from_error(AbruptStageTerminationError::new(LABEL))))
  }
}

impl<T: Send + 'static> TypedFlowStage for OnCompleteStage<T> {
  type In = T;
  type Out = NotUsed;
}

impl<T: Send + 'static> FlowStage for OnCompleteStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_attributes(cx.inherited());
    logic
      .set_in_out_handler(Box::new(OnCompleteHandler { callback: self.callback.clone(), completion_signalled: false }));
    Ok((logic, NotUsed))
  }
}
