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

//! `groupedAdjacentByWeighted` operator (`GroupedAdjacentByWeighted.scala:35-191`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_stream_domain::supervision::SupervisionOutcome;

use crate::kernel::{
  buffer::{release, release_each, ElementBuffer},
  error::StreamError,
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type KeyFn<T, K> = Arc<dyn Fn(&T) -> K + Send + Sync>;
type CostFn<T> = Arc<dyn Fn(&T) -> u64 + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Groups adjacent elements with equal keys while their weights stay within `max_weight`.
///
/// A key change or a weight overflow emits the current group. An element at least `max_weight`
/// heavy arriving with no open group is emitted alone. A panic in the key or cost function goes
/// through the supervision decider: `Resume` skips the element, `Restart` also drops the open
/// group. The supervision strategy comes from the inherited attributes.
pub struct GroupedAdjacentByWeightedStage<T, K> {
  key: KeyFn<T, K>,
  max_weight: u64,
  cost: CostFn<T>,
}

impl<T, K> Clone for GroupedAdjacentByWeightedStage<T, K> {
  fn clone(&self) -> Self {
    Self { key: self.key.clone(), max_weight: self.max_weight, cost: self.cost.clone() }
  }
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentByWeightedStage<T, K> {
  /// Creates a reusable `groupedAdjacentByWeighted(key, maxWeight)(cost)` operator.
  ///
  /// # Panics
  ///
  /// Panics when `max_weight` is zero (`require(maxWeight > 0)`).
  #[must_use]
  pub fn new(
    key: impl Fn(&T) -> K + Send + Sync + 'static,
    max_weight: u64,
    cost: impl Fn(&T) -> u64 + Send + Sync + 'static,
  ) -> Self {
    assert!(max_weight > 0, "maxWeight must be greater than 0");
    Self {
      key: Arc::from(Box::new(key) as Box<dyn Fn(&T) -> K + Send + Sync>),
      max_weight,
      cost: Arc::from(Box::new(cost) as Box<dyn Fn(&T) -> u64 + Send + Sync>),
    }
  }
}

struct GroupedAdjacentInHandler<T, K> {
  stage: GroupedAdjacentByWeightedStage<T, K>,
  decider: SupervisionDecider,
  group: ElementBuffer<T>,
  weight: u64,
  current: Option<K>,
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentInHandler<T, K> {
  fn supervise(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    match self.decider.resolve_outcome(&error) {
      | SupervisionOutcome::FailStage => {
        cx.fail_stage(error);
        return Ok(());
      },
      | SupervisionOutcome::DropAndPull => {},
      | SupervisionOutcome::ResetAndPull => release_each(self.reset()),
    }
    release(error);
    pull_if_needed(cx)
  }

  fn reset(&mut self) -> Vec<T> {
    self.weight = 0;
    release(self.current.take());
    self.group.take_all()
  }

  fn starts_new_group(&self, key: &K, cost: u64) -> bool {
    match &self.current {
      | Some(current) => current != key || self.weight.saturating_add(cost) > self.stage.max_weight,
      | None => cost > self.stage.max_weight,
    }
  }
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> InHandler for GroupedAdjacentInHandler<T, K> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let cost = match StreamError::catching(|| (self.stage.cost)(&elem)) {
      | Ok(cost) => cost,
      | Err(error) => {
        release(elem);
        return self.supervise(cx, error);
      },
    };
    let key = match StreamError::catching(|| (self.stage.key)(&elem)) {
      | Ok(key) => key,
      | Err(error) => {
        release(elem);
        return self.supervise(cx, error);
      },
    };
    if cost >= self.stage.max_weight && self.group.is_empty() {
      release(key);
      return cx.push(OUT, vec![elem]).map_err(StreamError::from_protocol);
    }
    if self.starts_new_group(&key, cost) {
      if !self.group.is_empty() {
        let group = self.reset();
        cx.emit(OUT, group).map_err(StreamError::from_protocol)?;
      }
      if cost > self.stage.max_weight {
        release(key);
        cx.emit(OUT, vec![elem]).map_err(StreamError::from_protocol)?;
        return pull_if_needed(cx);
      }
    }
    self.group.push_back(elem);
    self.weight = self.weight.saturating_add(cost);
    release(self.current.replace(key));
    pull_if_needed(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let group = self.reset();
    if !group.is_empty() {
      cx.emit(OUT, group).map_err(StreamError::from_protocol)?;
    }
    cx.complete_stage();
    Ok(())
  }
}

/// Pulls only when nothing waits for the outlet, so at most one finished group is held back.
fn pull_if_needed(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  if cx.is_available_out(OUT) && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
    cx.pull(IN).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}

struct GroupedAdjacentOutHandler;

impl OutHandler for GroupedAdjacentOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pull_if_needed(cx)
  }
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> FlowStage for GroupedAdjacentByWeightedStage<T, K> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited();
    let decider = effective.supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("groupedAdjacentByWeighted");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(effective);
    let handler =
      GroupedAdjacentInHandler { stage: self.clone(), decider, group: ElementBuffer::new(), weight: 0, current: None };
    logic.set_in_handler(0, Box::new(handler));
    logic.set_out_handler(0, Box::new(GroupedAdjacentOutHandler));
    Ok((logic, NotUsed))
  }
}
