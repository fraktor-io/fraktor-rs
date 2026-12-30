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

//! The sink that collects every element (`impl/Sinks.scala:230-274`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{marker::PhantomData, mem};

use super::SinkValue;
use crate::kernel::{
  error::StreamError,
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);

/// Asks for every element, adds each one to a `That`, and materializes it once the upstream completes.
///
/// An empty `That` is the builder of upstream (`cbf.newBuilder`, `Sinks.scala:245`).
///
/// The value fails with the error of the upstream, or when the stage stops before the stream has ended.
pub(crate) struct SeqStage<T, That> {
  _collects: PhantomData<fn(T) -> That>,
}

impl<T, That> SeqStage<T, That> {
  pub(crate) const fn new() -> Self {
    Self { _collects: PhantomData }
  }
}

struct SeqInHandler<T, That> {
  collected: That,
  result: SinkValue<That>,
  _element: PhantomData<fn(T)>,
}

impl<T: Send + 'static, That: Default + Extend<T> + Send + 'static> InHandler for SeqInHandler<T, That> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.collected.extend(Some(cx.grab::<T>(IN)?));
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.complete(Ok(mem::take(&mut self.collected)));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.result.complete(Err(error.clone()));
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Send + 'static, That: Default + Extend<T> + Send + 'static> SinkStage for SeqStage<T, That> {
  type Mat = SinkValue<That>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = SinkValue::new();
    let stop_result = result.clone();
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("seqSink");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|stage_cx| stage_cx.pull(IN).map_err(StreamError::from_protocol));
    logic.set_post_stop(move || stop_result.abort("seqSink"));
    let handler = SeqInHandler { collected: That::default(), result: result.clone(), _element: PhantomData::<fn(T)> };
    logic.set_in_handler(0, Box::new(handler));
    Ok((logic, result))
  }
}
