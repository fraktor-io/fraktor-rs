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

//! `mapError` operator (`Ops.scala:327-352`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::{FlowStage, PullUpstreamOutHandler};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
};

type MapErrorFn = Box<dyn FnMut(&StreamError) -> Option<StreamError> + Send>;

/// Replaces a matching upstream failure with another failure; unmatched failures pass through.
///
/// A panic inside `f` fails the stream with that panic (`FlowMapErrorSpec`).
pub struct MapErrorStage<T> {
  f: MapErrorFn,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> MapErrorStage<T> {
  /// Creates a `mapError` operator (`Flow.mapError`).
  #[must_use]
  pub fn new(f: impl FnMut(&StreamError) -> Option<StreamError> + Send + 'static) -> Self {
    Self { f: Box::new(f), attributes: Attributes::none(), _element: PhantomData }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct MapErrorInHandler<T> {
  f: MapErrorFn,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for MapErrorInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let f = &mut self.f;
    match StreamError::catching(|| f(&error)) {
      | Ok(Some(mapped)) => cx.fail_stage(mapped),
      | Ok(None) => cx.fail_stage(error),
      | Err(panic) => cx.fail_stage(panic),
    }
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for MapErrorStage<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("mapError");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(MapErrorInHandler::<T> { f: self.f, _element: PhantomData }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    logic
  }
}
