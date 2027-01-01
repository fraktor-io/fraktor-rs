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

//! `limitWeighted` operator (`Ops.scala:855-886`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_domain::{operators::LimitBudget, supervision::SupervisionOutcome};

use crate::kernel::{
  buffer::release,
  error::{StreamError, StreamLimitReachedError},
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};

type CostFn<T> = dyn Fn(&T) -> Result<i64, StreamError> + Send + Sync;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Passes elements on while their costs fit into a limit, then fails with [`StreamLimitReachedError`].
///
/// The first element that does not fit is not emitted. The supervision strategy decides about a failure of
/// the cost function, but not about the limit. `Supervision.Restart` gives the whole limit back.
pub struct LimitWeightedStage<T> {
  max: i64,
  cost: Arc<CostFn<T>>,
}

impl<T> Clone for LimitWeightedStage<T> {
  fn clone(&self) -> Self {
    Self { max: self.max, cost: self.cost.clone() }
  }
}

impl<T: Send + 'static> LimitWeightedStage<T> {
  /// Creates a reusable `limitWeighted(max)(cost)` operator; a panic of `cost` is supervised.
  ///
  /// With a negative `max` the first element fails the stream unless its cost is negative enough.
  #[must_use]
  pub fn new(max: i64, cost: impl Fn(&T) -> i64 + Send + Sync + 'static) -> Self {
    Self::from_cost(max, Box::new(move |element| Ok(cost(element))))
  }

  /// Like [`new`](Self::new); an `Err` of `cost` is supervised like a thrown exception on every host.
  #[must_use]
  pub fn try_new<E>(max: i64, cost: impl Fn(&T) -> Result<i64, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::from_cost(max, Box::new(move |element| cost(element).map_err(StreamError::from_error)))
  }

  fn from_cost(max: i64, cost: Box<CostFn<T>>) -> Self {
    Self { max, cost: Arc::from(cost) }
  }
}

struct LimitWeightedHandler<T> {
  budget: LimitBudget,
  cost: Arc<CostFn<T>>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<T: Send + 'static> InOutHandler for LimitWeightedHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    let cost = if self.catches_panics {
      StreamError::catching(|| (self.cost)(&element)).unwrap_or_else(Err)
    } else {
      (self.cost)(&element)
    };
    match cost {
      | Ok(cost) if self.budget.spend(cost) => return cx.push(OUT, element).map_err(StreamError::from_protocol),
      | Ok(_) => {
        release(element);
        cx.fail_stage(StreamError::from_error(StreamLimitReachedError::new(self.budget.max())));
      },
      | Err(error) => {
        release(element);
        let (directive, error) = self.decider.judge(error)?;
        self.budget.after_failure(SupervisionOutcome::resolve(directive));
        if let SupervisionRuling::Fail(error) = SupervisionRuling::of(directive, error) {
          cx.fail_stage(error);
        } else if !cx.has_been_pulled(IN) {
          return cx.pull(IN).map_err(StreamError::from_protocol);
        }
      },
    }
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for LimitWeightedStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for LimitWeightedStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("limitWeighted");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    let catches_panics = !decider.is_stopping();
    logic.set_silent_stop_on_push(!catches_panics);
    logic.set_in_out_handler(Box::new(LimitWeightedHandler {
      budget: LimitBudget::new(self.max),
      cost: self.cost.clone(),
      decider,
      catches_panics,
    }));
    Ok((logic, NotUsed))
  }
}
