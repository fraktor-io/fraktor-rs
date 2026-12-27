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

//! `batch` / `batchWeighted` / `conflate` / `conflateWithSeed` operator (`Ops.scala:1057-1217`,
//! `Flow.scala:2428-2525`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_kernel_domain::{
  buffering::{BatchBudget, BatchStep},
  supervision::SupervisionOutcome,
};

use super::{FlowStage, SharedCore};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type BoxedCostFn<In> = Box<dyn Fn(&In) -> Result<i64, StreamError> + Send + Sync>;
type BoxedSeedFn<In, Out> = Box<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync>;
type BoxedAggregateFn<In, Out> = Box<dyn Fn(&mut Out, In) -> Result<(), StreamError> + Send + Sync>;
type CostFn<In> = Arc<dyn Fn(&In) -> Result<i64, StreamError> + Send + Sync>;
type SeedFn<In, Out> = Arc<dyn Fn(In) -> Result<Out, StreamError> + Send + Sync>;
type AggregateFn<In, Out> = Arc<dyn Fn(&mut Out, In) -> Result<(), StreamError> + Send + Sync>;

fn supervised<R, E>(result: Result<Result<R, E>, StreamError>) -> Result<R, StreamError>
where
  E: Error + Send + Sync + 'static,
{
  match result {
    | Ok(Ok(value)) => Ok(value),
    | Ok(Err(error)) => Err(StreamError::from_error(error)),
    | Err(panic) => Err(panic),
  }
}

/// Aggregates elements while downstream is slower, up to a total weight of `max`.
///
/// `aggregate` updates the batch in place. With `Resume`, validate before mutating.
/// A failed update costs no weight but retains any partial changes. `Restart` drops
/// the batch and any pending element and restores the full budget.
pub struct BatchStage<In, Out> {
  max: i64,
  cost_fn: CostFn<In>,
  seed: SeedFn<In, Out>,
  aggregate: AggregateFn<In, Out>,
  attributes: Attributes,
}

impl<In, Out> Clone for BatchStage<In, Out> {
  fn clone(&self) -> Self {
    Self {
      max: self.max,
      cost_fn: self.cost_fn.clone(),
      seed: self.seed.clone(),
      aggregate: self.aggregate.clone(),
      attributes: self.attributes.clone(),
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> BatchStage<In, Out> {
  /// `batch(max, seed)(aggregate)`: every element weighs one.
  #[must_use]
  pub fn new(
    max: i64,
    seed: impl Fn(In) -> Out + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) + Send + Sync + 'static,
  ) -> Self {
    Self::weighted(max, |_: &In| 1, seed, aggregate)
  }

  /// `batchWeighted(max, costFn, seed)(aggregate)`.
  #[must_use]
  pub fn weighted(
    max: i64,
    cost_fn: impl Fn(&In) -> i64 + Send + Sync + 'static,
    seed: impl Fn(In) -> Out + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) + Send + Sync + 'static,
  ) -> Self {
    let cost_fn: BoxedCostFn<In> = Box::new(move |elem| StreamError::catching(|| cost_fn(elem)));
    let seed: BoxedSeedFn<In, Out> = Box::new(move |elem| StreamError::catching(|| seed(elem)));
    let aggregate: BoxedAggregateFn<In, Out> =
      Box::new(move |agg, elem| StreamError::catching(|| aggregate(agg, elem)));
    Self {
      max,
      cost_fn: Arc::from(cost_fn),
      seed: Arc::from(seed),
      aggregate: Arc::from(aggregate),
      attributes: Attributes::none(),
    }
  }

  /// `conflateWithSeed(seed)(aggregate)`: `batch` with `max = 1` and zero weight, so it never
  /// backpressures (`Flow.scala:2428`).
  #[must_use]
  pub fn conflate_with_seed(
    seed: impl Fn(In) -> Out + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) + Send + Sync + 'static,
  ) -> Self {
    Self::weighted(1, |_: &In| 0, seed, aggregate)
  }

  /// `try_batch`: an `Err` of `seed` or `aggregate` is supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E>(
    max: i64,
    seed: impl Fn(In) -> Result<Out, E> + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::try_weighted(max, |_: &In| Ok::<i64, E>(1), seed, aggregate)
  }

  /// `try_batch_weighted`: an `Err` of `cost_fn`, `seed`, or `aggregate` is supervised like a
  /// thrown exception.
  #[must_use]
  pub fn try_weighted<E>(
    max: i64,
    cost_fn: impl Fn(&In) -> Result<i64, E> + Send + Sync + 'static,
    seed: impl Fn(In) -> Result<Out, E> + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    let cost_fn: BoxedCostFn<In> = Box::new(move |elem| supervised(StreamError::catching(|| cost_fn(elem))));
    let seed: BoxedSeedFn<In, Out> = Box::new(move |elem| supervised(StreamError::catching(|| seed(elem))));
    let aggregate: BoxedAggregateFn<In, Out> =
      Box::new(move |agg, elem| supervised(StreamError::catching(|| aggregate(agg, elem))));
    Self {
      max,
      cost_fn: Arc::from(cost_fn),
      seed: Arc::from(seed),
      aggregate: Arc::from(aggregate),
      attributes: Attributes::none(),
    }
  }

  /// `try_conflate_with_seed`: an `Err` of `seed` or `aggregate` is supervised like a thrown
  /// exception.
  #[must_use]
  pub fn try_conflate_with_seed<E>(
    seed: impl Fn(In) -> Result<Out, E> + Send + Sync + 'static,
    aggregate: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::try_weighted(1, |_: &In| Ok::<i64, E>(0), seed, aggregate)
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<T: Send + 'static> BatchStage<T, T> {
  /// `conflate(aggregate)`: `conflateWithSeed` with the identity seed (`Flow.scala:2458`).
  #[must_use]
  pub fn conflate(aggregate: impl Fn(&mut T, T) + Send + Sync + 'static) -> Self {
    Self::conflate_with_seed(|elem| elem, aggregate)
  }

  /// `try_conflate`: an `Err` of `aggregate` is supervised like a thrown exception.
  #[must_use]
  pub fn try_conflate<E>(aggregate: impl Fn(&mut T, T) -> Result<(), E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::try_conflate_with_seed(|elem| Ok(elem), aggregate)
  }
}

/// Whether a supervised failure stopped the stage.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FlushOutcome {
  Continue,
  Stopped,
}

struct BatchCore<In, Out> {
  cost_fn: CostFn<In>,
  seed: SeedFn<In, Out>,
  aggregate: AggregateFn<In, Out>,
  decider: SupervisionDecider,
  budget: BatchBudget,
  agg: Option<Out>,
  pending: Option<In>,
}

impl<In: Send + 'static, Out: Send + 'static> BatchCore<In, Out> {
  fn restart_state(&mut self) {
    self.agg = None;
    self.pending = None;
    self.budget = self.budget.restart();
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<In>(IN)?;
    let cost = match (self.cost_fn)(&elem) {
      | Ok(cost) => cost,
      | Err(error) => {
        match self.decider.resolve_outcome(&error) {
          | SupervisionOutcome::FailStage => {
            cx.fail_stage(error);
            return Ok(());
          },
          | SupervisionOutcome::DropAndPull => {},
          | SupervisionOutcome::ResetAndPull => self.restart_state(),
        }
        return cx.pull(IN).map_err(StreamError::from_protocol);
      },
    };
    let (next, step) = self.budget.try_consume(cost);
    let outcome = match step {
      | BatchStep::Seed => (self.seed)(elem).map(|agg| {
        self.agg = Some(agg);
        self.budget = next;
      }),
      | BatchStep::DeferToPending => {
        self.pending = Some(elem);
        self.budget = next;
        Ok(())
      },
      | BatchStep::Aggregate => match self.agg.as_mut() {
        | Some(agg) => (self.aggregate)(agg, elem).map(|()| {
          self.budget = next;
        }),
        | None => Err(StreamError::from_message("batch aggregate is missing")),
      },
    };
    if let Err(error) = outcome {
      match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          return Ok(());
        },
        | SupervisionOutcome::DropAndPull => {},
        | SupervisionOutcome::ResetAndPull => self.restart_state(),
      }
    }
    if cx.is_available_out(OUT) && self.flush(cx)? == FlushOutcome::Stopped {
      return Ok(());
    }
    if self.pending.is_none() && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Emits the aggregate and seeds the next one with the pending element (`Ops.scala:1079-1105`).
  fn flush(&mut self, cx: &mut StageContext<'_>) -> Result<FlushOutcome, StreamError> {
    if let Some(agg) = self.agg.take() {
      cx.push(OUT, agg).map_err(StreamError::from_protocol)?;
      self.budget = self.budget.flush_and_reseed(None);
    }
    let Some(pending) = self.pending.take() else {
      return Ok(FlushOutcome::Continue);
    };
    let reseeded = (self.cost_fn)(&pending).and_then(|cost| (self.seed)(pending).map(|agg| (cost, agg)));
    match reseeded {
      | Ok((cost, agg)) => {
        self.agg = Some(agg);
        self.budget = self.budget.flush_and_reseed(Some(cost));
      },
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          return Ok(FlushOutcome::Stopped);
        },
        | SupervisionOutcome::DropAndPull => {},
        | SupervisionOutcome::ResetAndPull => self.restart_state(),
      },
    }
    Ok(FlushOutcome::Continue)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) {
    if self.agg.is_none() {
      cx.complete_stage();
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(agg) = self.agg.take() else {
      if cx.is_closed_in(IN) {
        cx.complete_stage();
      } else if !cx.has_been_pulled(IN) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      return Ok(());
    };
    if !cx.is_closed_in(IN) {
      self.agg = Some(agg);
      if self.flush(cx)? == FlushOutcome::Continue && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      }
      return Ok(());
    }
    cx.push(OUT, agg).map_err(StreamError::from_protocol)?;
    self.budget = self.budget.flush_and_reseed(None);
    let Some(pending) = self.pending.take() else {
      cx.complete_stage();
      return Ok(());
    };
    match (self.seed)(pending) {
      | Ok(agg) => self.agg = Some(agg),
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          return Ok(());
        },
        | SupervisionOutcome::DropAndPull => {},
        | SupervisionOutcome::ResetAndPull => self.restart_state(),
      },
    }
    if self.agg.is_none() {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct BatchInHandler<In, Out> {
  core: SharedCore<BatchCore<In, Out>>,
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for BatchInHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_push(cx))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.on_upstream_finish(cx);
      Ok(())
    })
  }
}

struct BatchOutHandler<In, Out> {
  core: SharedCore<BatchCore<In, Out>>,
}

impl<In: Send + 'static, Out: Send + 'static> OutHandler for BatchOutHandler<In, Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_pull(cx))
  }
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for BatchStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let decider = effective.supervision_decider();
    let core = SharedCore::new(
      BatchCore {
        cost_fn: self.cost_fn.clone(),
        seed: self.seed.clone(),
        aggregate: self.aggregate.clone(),
        decider: decider.clone(),
        budget: BatchBudget::new(self.max),
        agg: None,
        pending: None,
      },
      "batch",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("batch");
    logic.set_supervision_decider(decider);
    logic.set_attributes(&effective);
    logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(BatchInHandler { core: core.clone() }));
    logic.set_out_handler(0, Box::new(BatchOutHandler { core }));
    Ok((logic, NotUsed))
  }
}
