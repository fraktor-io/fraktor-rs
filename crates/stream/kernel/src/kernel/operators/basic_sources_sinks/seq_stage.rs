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
use core::{any::Any, marker::PhantomData, mem};

use super::SinkValue;
use crate::kernel::{
  error::{OneByOne, StreamError},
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

/// Drops a collection that nobody gets.
///
/// The elements of a `Vec` go one by one. Any other `That` hides its elements and is one value of the user.
fn release<T: 'static, That: 'static>(mut collected: That) {
  if let Some(elements) = (&mut collected as &mut dyn Any).downcast_mut::<Vec<T>>() {
    OneByOne::release(mem::take(elements));
  }
  StreamError::run_cleanup(move || collected);
}

struct SeqInHandler<T: 'static, That: 'static> {
  /// Taken when the upstream completes.
  collected: Option<That>,
  /// Taken when the stage is over.
  result: Option<SinkValue<That>>,
  _element: PhantomData<fn(T)>,
}

impl<T: 'static, That: 'static> SeqInHandler<T, That> {
  fn complete(&self, result: Result<That, StreamError>) {
    if let Some(value) = &self.result {
      value.complete(result);
    }
  }
}

impl<T: 'static, That: 'static> Drop for SeqInHandler<T, That> {
  /// Nobody gets the collection of a stream that has not completed, and nobody has read the one that drops with
  /// the last handle of the result. A failure that nobody has read goes after the collection.
  fn drop(&mut self) {
    if let Some(collected) = self.collected.take() {
      release::<T, That>(collected);
    }
    if let Some(Ok(collected)) = self.result.take().and_then(SinkValue::into_sole) {
      release::<T, That>(collected);
    }
  }
}

impl<T: Send + 'static, That: Default + Extend<T> + Send + 'static> InHandler for SeqInHandler<T, That> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    if let Some(collected) = &mut self.collected {
      collected.extend(Some(element));
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(collected) = self.collected.take() {
      self.complete(Ok(collected));
    }
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.complete(Err(error.clone()));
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
    let handler =
      SeqInHandler { collected: Some(That::default()), result: Some(result.clone()), _element: PhantomData::<fn(T)> };
    logic.set_in_handler(0, Box::new(handler));
    Ok((logic, result))
  }
}
