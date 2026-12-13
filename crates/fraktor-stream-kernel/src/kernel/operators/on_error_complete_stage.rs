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

//! `onErrorComplete` operator (`Flow.scala:973-998`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::{FlowStage, PullUpstreamOutHandler};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
};

type ErrorPredicate = Box<dyn FnMut(&StreamError) -> bool + Send>;

/// Completes the stream normally on a matching upstream failure; other failures propagate.
pub struct OnErrorCompleteStage<T> {
  predicate: ErrorPredicate,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> OnErrorCompleteStage<T> {
  /// Completes on every failure (`Flow.onErrorComplete()`).
  #[must_use]
  pub fn all() -> Self {
    Self::matching(|_| true)
  }

  /// Completes on failures accepted by `predicate` (`Flow.onErrorComplete(pf)`).
  #[must_use]
  pub fn matching(predicate: impl FnMut(&StreamError) -> bool + Send + 'static) -> Self {
    Self { predicate: Box::new(predicate), attributes: Attributes::none(), _element: PhantomData }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct OnErrorCompleteInHandler<T> {
  predicate: ErrorPredicate,
  _element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for OnErrorCompleteInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let predicate = &mut self.predicate;
    match StreamError::catching(|| predicate(&error)) {
      | Ok(true) => cx.complete_stage(),
      | Ok(false) => cx.fail_stage(error),
      | Err(panic) => cx.fail_stage(panic),
    }
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for OnErrorCompleteStage<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("onErrorComplete");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic
      .set_in_handler(0, Box::new(OnErrorCompleteInHandler::<T> { predicate: self.predicate, _element: PhantomData }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    logic
  }
}
