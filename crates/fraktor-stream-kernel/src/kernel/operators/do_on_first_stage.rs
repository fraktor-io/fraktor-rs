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

//! `doOnFirst` operator (`DoOnFirst.scala:33-77`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_kernel_domain::{lifecycle::FirstElementGate, supervision::SupervisionOutcome};

use super::{FlowStage, PullUpstreamOutHandler};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type BoxedFirstFn<T> = Box<dyn Fn(&T) -> Result<(), StreamError> + Send + Sync>;
type FirstFn<T> = Arc<dyn Fn(&T) -> Result<(), StreamError> + Send + Sync>;

/// Runs a procedure for the first element only; its failure goes through the decider.
///
/// `Resume` drops the element and stops trying, `Restart` drops it and retries on the next one.
pub struct DoOnFirstStage<T> {
  f: FirstFn<T>,
  attributes: Attributes,
}

impl<T> Clone for DoOnFirstStage<T> {
  fn clone(&self) -> Self {
    Self { f: self.f.clone(), attributes: self.attributes.clone() }
  }
}

impl<T: Send + 'static> DoOnFirstStage<T> {
  /// Creates a reusable `doOnFirst(f)` operator; a panic in `f` is supervised.
  #[must_use]
  pub fn new(f: impl Fn(&T) + Send + Sync + 'static) -> Self {
    let boxed: BoxedFirstFn<T> = Box::new(move |elem| StreamError::catching(|| f(elem)));
    Self { f: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Creates a reusable `doOnFirst` operator whose `Err` is supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E>(f: impl Fn(&T) -> Result<(), E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    let boxed: BoxedFirstFn<T> = Box::new(move |elem: &T| match StreamError::catching(|| f(elem)) {
      | Ok(Ok(())) => Ok(()),
      | Ok(Err(error)) => Err(StreamError::from_error(error)),
      | Err(panic) => Err(panic),
    });
    Self { f: Arc::from(boxed), attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct DoOnFirstInHandler<T> {
  f: FirstFn<T>,
  gate: FirstElementGate,
  decider: SupervisionDecider,
}

impl<T: Send + 'static> InHandler for DoOnFirstInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    let (next, fire) = self.gate.observe();
    self.gate = next;
    if fire {
      if let Err(error) = (self.f)(&elem) {
        return match self.decider.resolve_outcome(&error) {
          | SupervisionOutcome::FailStage => {
            cx.fail_stage(error);
            Ok(())
          },
          | SupervisionOutcome::DropAndPull => cx.pull(InletId::new(0)).map_err(StreamError::from_protocol),
          | SupervisionOutcome::ResetAndPull => {
            self.gate = self.gate.rearm();
            cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
          },
        };
      }
    }
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> FlowStage for DoOnFirstStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let decider = effective.supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("doOnFirst");
    logic.set_supervision_decider(decider.clone());
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(DoOnFirstInHandler { f: self.f.clone(), gate: FirstElementGate::new(), decider }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
