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
use core::error::Error;

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};

use crate::kernel::{
  buffer::{release, release_each, ElementBuffer},
  error::StreamError,
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};

type KeyFn<T, K> = dyn Fn(&T) -> Result<K, StreamError> + Send + Sync;
type CostFn<T> = dyn Fn(&T) -> Result<u64, StreamError> + Send + Sync;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Groups adjacent elements with equal keys while their weights stay within `max_weight`.
///
/// A key change or a weight overflow emits the current group. An element at least `max_weight`
/// heavy arriving with no open group is emitted alone. A failure of the key or cost function, a
/// panic or an `Err` of [`try_new`](Self::try_new), goes through the supervision decider: `Resume`
/// skips the element, `Restart` also drops the open group, and `Stop` fails the stage with that
/// failure. The supervision strategy comes from the inherited attributes.
///
/// A panic of the comparison of two keys fails the stage without the decider, as it is outside both
/// `try` blocks of Pekko (`GroupedAdjacentByWeighted.scala:61-109`, `GraphInterpreter.scala:509-512`).
pub struct GroupedAdjacentByWeightedStage<T, K> {
  key: UserValue<Arc<KeyFn<T, K>>>,
  max_weight: u64,
  cost: UserValue<Arc<CostFn<T>>>,
}

impl<T, K> Clone for GroupedAdjacentByWeightedStage<T, K> {
  fn clone(&self) -> Self {
    Self { key: UserValue::new(self.key.clone()), max_weight: self.max_weight, cost: UserValue::new(self.cost.clone()) }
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
    Self::from_functions(Box::new(move |elem| Ok(key(elem))), max_weight, Box::new(move |elem| Ok(cost(elem))))
  }

  /// Like [`new`](Self::new); an `Err` of `key` or `cost` is supervised like a thrown exception on
  /// every host.
  ///
  /// The decider gets the error itself, and so does the downstream when the decider stops the stage.
  ///
  /// # Panics
  ///
  /// Panics when `max_weight` is zero (`require(maxWeight > 0)`).
  #[must_use]
  pub fn try_new<E>(
    key: impl Fn(&T) -> Result<K, E> + Send + Sync + 'static,
    max_weight: u64,
    cost: impl Fn(&T) -> Result<u64, E> + Send + Sync + 'static,
  ) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::from_functions(
      Box::new(move |elem| key(elem).map_err(StreamError::from_error)),
      max_weight,
      Box::new(move |elem| cost(elem).map_err(StreamError::from_error)),
    )
  }

  fn from_functions(key: Box<KeyFn<T, K>>, max_weight: u64, cost: Box<CostFn<T>>) -> Self {
    // The refusal unwinds through both functions, and what they own may panic when it is dropped.
    let (key, cost) = (UserValue::new(Arc::from(key)), UserValue::new(Arc::from(cost)));
    assert!(max_weight > 0, "maxWeight must be greater than 0");
    Self { key, max_weight, cost }
  }
}

struct GroupedAdjacentInHandler<T, K> {
  stage: GroupedAdjacentByWeightedStage<T, K>,
  decider: UserValue<SupervisionDecider>,
  group: ElementBuffer<T>,
  weight: u64,
  current: DropOneByOne<Option<K>>,
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentInHandler<T, K> {
  fn supervise(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    match self.decider.rule(error)? {
      | SupervisionRuling::Fail(error) => {
        cx.fail_stage(error);
        return Ok(());
      },
      | SupervisionRuling::Resume => {},
      | SupervisionRuling::Restart => release_each(self.reset()),
    }
    pull_if_needed(cx)
  }

  fn reset(&mut self) -> Vec<T> {
    self.weight = 0;
    self.current.clear();
    self.group.take_all()
  }

  fn starts_new_group(&self, key: &K, cost: u64) -> bool {
    match &*self.current {
      | Some(current) => key != current || self.weight.saturating_add(cost) > self.stage.max_weight,
      | None => cost > self.stage.max_weight,
    }
  }
}

impl<T: Send + 'static, K: PartialEq + Send + 'static> InHandler for GroupedAdjacentInHandler<T, K> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    // Each way out of here drops the element and the key apart, and no panic unwinds through them.
    let elem = UserValue::new(cx.grab::<T>(IN)?);
    let cost = match StreamError::catching(|| (self.stage.cost)(&elem)).unwrap_or_else(Err) {
      | Ok(cost) => cost,
      | Err(error) => {
        drop(elem);
        return self.supervise(cx, error);
      },
    };
    let key = match StreamError::catching(|| (self.stage.key)(&elem)).unwrap_or_else(Err) {
      | Ok(key) => UserValue::new(key),
      | Err(error) => {
        drop(elem);
        return self.supervise(cx, error);
      },
    };
    if cost >= self.stage.max_weight && self.group.is_empty() {
      drop(key);
      return cx.push(OUT, vec![elem.into_inner()]).map_err(StreamError::from_protocol);
    }
    if StreamError::catching(|| self.starts_new_group(&key, cost))? {
      if !self.group.is_empty() {
        let group = self.reset();
        cx.emit(OUT, group).map_err(StreamError::from_protocol)?;
      }
      if cost > self.stage.max_weight {
        drop(key);
        cx.emit(OUT, vec![elem.into_inner()]).map_err(StreamError::from_protocol)?;
        return pull_if_needed(cx);
      }
    }
    self.group.push_back(elem.into_inner());
    self.weight = self.weight.saturating_add(cost);
    release(self.current.replace(key.into_inner()));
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
    let handler = GroupedAdjacentInHandler {
      stage: self.clone(),
      decider: UserValue::new(decider),
      group: ElementBuffer::new(),
      weight: 0,
      current: DropOneByOne(None),
    };
    logic.set_in_handler(0, Box::new(handler));
    logic.set_out_handler(0, Box::new(GroupedAdjacentOutHandler));
    Ok((logic, NotUsed))
  }
}
