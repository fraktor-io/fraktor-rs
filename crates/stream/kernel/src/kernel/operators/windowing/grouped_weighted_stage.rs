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

//! `groupedWeighted` operator (`Ops.scala:798-854`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type CostFn<T> = Arc<dyn Fn(&T) -> u64 + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Collects elements until their weights add up to at least `min_weight`, then emits them as one
/// group; the rest is emitted when upstream completes.
///
/// Weights are unsigned, so Pekko's negative-weight failure cannot occur. A panic in the cost
/// function fails the stage.
pub struct GroupedWeightedStage<T> {
  min_weight: u64,
  cost: CostFn<T>,
}

impl<T> Clone for GroupedWeightedStage<T> {
  fn clone(&self) -> Self {
    Self { min_weight: self.min_weight, cost: self.cost.clone() }
  }
}

impl<T: Send + 'static> GroupedWeightedStage<T> {
  /// Creates a reusable `groupedWeighted(minWeight)(cost)` operator.
  ///
  /// # Panics
  ///
  /// Panics when `min_weight` is zero (`require(minWeight > 0)`).
  #[must_use]
  pub fn new(min_weight: u64, cost: impl Fn(&T) -> u64 + Send + Sync + 'static) -> Self {
    assert!(min_weight > 0, "minWeight must be greater than 0");
    Self { min_weight, cost: Arc::from(Box::new(cost) as Box<dyn Fn(&T) -> u64 + Send + Sync>) }
  }
}

struct GroupedWeightedInHandler<T> {
  min_weight: u64,
  cost: CostFn<T>,
  group: Vec<T>,
  weight: u64,
}

impl<T: Send + 'static> InHandler for GroupedWeightedInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let cost = match StreamError::catching(|| (self.cost)(&elem)) {
      | Ok(cost) => cost,
      | Err(error) => {
        cx.fail_stage(error);
        return Ok(());
      },
    };
    self.group.push(elem);
    self.weight = self.weight.saturating_add(cost);
    if self.weight >= self.min_weight {
      self.weight = 0;
      cx.push(OUT, mem::take(&mut self.group)).map_err(StreamError::from_protocol)
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.group.is_empty() {
      cx.emit(OUT, mem::take(&mut self.group)).map_err(StreamError::from_protocol)?;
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
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let handler =
      GroupedWeightedInHandler { min_weight: self.min_weight, cost: self.cost.clone(), group: Vec::new(), weight: 0 };
    logic.set_in_handler(0, Box::new(handler));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
