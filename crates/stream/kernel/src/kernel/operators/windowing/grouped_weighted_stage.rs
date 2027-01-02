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

//! `groupedWeighted` operator (`Ops.scala:798-850`).

use alloc::{boxed::Box, format, string::String, vec, vec::Vec};
use core::fmt;

use fraktor_actor_kernel::kernel::UserValue;
use fraktor_stream_domain::buffering::{GroupStep, GroupWeight};

use crate::kernel::{
  buffer::ElementBuffer,
  error::StreamError,
  io::IllegalArgumentError,
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type CostFn<T> = Arc<dyn Fn(&T) -> i64 + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Collects elements until their weights add up to at least `min_weight`, then emits them as one
/// group; the rest is emitted when upstream completes.
///
/// A negative weight and a panic in the cost function fail the stage, and the open group is lost. The
/// supervision strategy has no say in either.
pub struct GroupedWeightedStage<T> {
  empty: GroupWeight,
  cost: CostFn<T>,
  describe: fn(&T) -> String,
}

impl<T> Clone for GroupedWeightedStage<T> {
  fn clone(&self) -> Self {
    Self { empty: self.empty, cost: self.cost.clone(), describe: self.describe }
  }
}

impl<T: Send + 'static> GroupedWeightedStage<T> {
  /// Creates a reusable `groupedWeighted(minWeight)(cost)` operator.
  ///
  /// `cost` must not return a negative weight: the stage then fails with an [`IllegalArgumentError`] that
  /// names the weight and the element. Use [`try_with_describe`](Self::try_with_describe) for an element
  /// without [`fmt::Display`].
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`] unless `min_weight` is positive (`require(minWeight > 0)`).
  pub fn try_new(
    min_weight: i64,
    cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
  ) -> Result<Self, IllegalArgumentError>
  where
    T: fmt::Display,
  {
    Self::try_with_describe(min_weight, cost, |elem| format!("{elem}"))
  }

  /// Like [`try_new`](Self::try_new), naming an element with a negative weight by `describe`.
  ///
  /// # Errors
  ///
  /// Returns an [`IllegalArgumentError`] unless `min_weight` is positive (`require(minWeight > 0)`).
  pub fn try_with_describe(
    min_weight: i64,
    cost: impl Fn(&T) -> i64 + Send + Sync + 'static,
    describe: fn(&T) -> String,
  ) -> Result<Self, IllegalArgumentError> {
    // A panic in the drop of what the function owns must not take the place of the refusal.
    let cost = UserValue::new(cost);
    let empty = GroupWeight::new(min_weight)
      .ok_or_else(|| IllegalArgumentError::requirement_failed("minWeight must be greater than 0"))?;
    let shared = Arc::from(Box::new(cost.into_inner()) as Box<dyn Fn(&T) -> i64 + Send + Sync>);
    Ok(Self { empty, cost: shared, describe })
  }
}

struct GroupedWeightedInHandler<T> {
  stage: GroupedWeightedStage<T>,
  weight: GroupWeight,
  group: ElementBuffer<T>,
}

impl<T: Send + 'static> InHandler for GroupedWeightedInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let cost = match StreamError::catching(|| (self.stage.cost)(&elem)) {
      | Ok(cost) => cost,
      | Err(error) => {
        cx.fail_stage(error);
        return Ok(());
      },
    };
    let (weight, step) = self.weight.add(cost);
    self.weight = weight;
    match step {
      | GroupStep::Refuse => {
        let elem = (self.stage.describe)(&elem);
        let message = format!("Negative weight [{cost}] for element [{elem}] is not allowed");
        cx.fail_stage(StreamError::from_error(IllegalArgumentError::new(message)));
        Ok(())
      },
      | GroupStep::Keep => {
        self.group.push_back(elem);
        cx.pull(IN).map_err(StreamError::from_protocol)
      },
      | GroupStep::Emit => {
        self.group.push_back(elem);
        cx.push(OUT, self.group.take_all()).map_err(StreamError::from_protocol)
      },
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.group.is_empty() {
      cx.emit(OUT, self.group.take_all()).map_err(StreamError::from_protocol)?;
    }
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for GroupedWeightedStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("groupedWeighted");
    logic.set_attributes(cx.inherited());
    let handler = GroupedWeightedInHandler { stage: self.clone(), weight: self.empty, group: ElementBuffer::new() };
    logic.set_in_handler(0, Box::new(handler));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for GroupedWeightedStage<T> {
  type In = T;
  type Out = Vec<T>;
}
