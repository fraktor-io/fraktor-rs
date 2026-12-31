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

//! `aggregateWithBoundary` without its timer (`AggregateWithBoundary.scala:30-182`).

use alloc::{boxed::Box, vec};

use fraktor_stream_domain::supervision::SupervisionDirective;

use crate::kernel::{
  buffer::release,
  error::StreamError,
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type AllocateFn<Agg> = Arc<dyn Fn() -> Result<Agg, StreamError> + Send + Sync>;
type AggregateFn<In, Agg> = Arc<dyn Fn(Agg, In) -> Result<(Agg, bool), StreamError> + Send + Sync>;
type HarvestFn<Agg, Out> = Arc<dyn Fn(Agg) -> Result<Out, StreamError> + Send + Sync>;

/// Folds elements into an aggregate and emits the harvested aggregate whenever `aggregate`
/// reports a boundary, and once more for a non-empty aggregate when upstream completes.
pub struct AggregateWithBoundaryStage<In, Agg, Out> {
  allocate: AllocateFn<Agg>,
  aggregate: AggregateFn<In, Agg>,
  harvest: HarvestFn<Agg, Out>,
}

impl<In, Agg, Out> AggregateWithBoundaryStage<In, Agg, Out> {
  /// Creates the stage: `allocate` starts an aggregate, `aggregate` folds an element into it and
  /// returns whether it is complete, and `harvest` turns it into the emitted element.
  #[must_use]
  pub fn new(
    allocate: impl Fn() -> Result<Agg, StreamError> + Send + Sync + 'static,
    aggregate: impl Fn(Agg, In) -> Result<(Agg, bool), StreamError> + Send + Sync + 'static,
    harvest: impl Fn(Agg) -> Result<Out, StreamError> + Send + Sync + 'static,
  ) -> Self {
    Self { allocate: Arc::new(allocate), aggregate: Arc::new(aggregate), harvest: Arc::new(harvest) }
  }
}

struct AggregateIn<In, Agg, Out> {
  allocate: AllocateFn<Agg>,
  aggregate: AggregateFn<In, Agg>,
  harvest: HarvestFn<Agg, Out>,
  decider: SupervisionDecider,
  aggregated: Option<Agg>,
}

impl<In: Send + 'static, Agg: Send + 'static, Out: Send + 'static> AggregateIn<In, Agg, Out> {
  fn pull_if_possible(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if cx.is_available_out(OUT) && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Applies the decider to a failed function, which consumed the aggregate (`restartState`):
  /// every directive but `Stop` pulls again if possible.
  fn recover(&self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.decider.decide(&error) == SupervisionDirective::Stop {
      cx.fail_stage(error);
      return Ok(());
    }
    release(error);
    Self::pull_if_possible(cx)
  }
}

impl<In: Send + 'static, Agg: Send + 'static, Out: Send + 'static> InHandler for AggregateIn<In, Agg, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    let current = match self.aggregated.take().map_or_else(|| (self.allocate)(), Ok) {
      | Ok(current) => current,
      | Err(error) => return self.recover(cx, error),
    };
    match (self.aggregate)(current, element) {
      | Ok((updated, false)) => {
        self.aggregated = Some(updated);
        Self::pull_if_possible(cx)
      },
      | Ok((updated, true)) => match (self.harvest)(updated) {
        | Ok(harvested) => cx.emit(OUT, harvested).map_err(StreamError::from_protocol),
        | Err(error) => self.recover(cx, error),
      },
      | Err(error) => self.recover(cx, error),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.aggregated.take().map(|aggregated| (self.harvest)(aggregated)) {
      | Some(Ok(harvested)) => cx.emit(OUT, harvested).map_err(StreamError::from_protocol)?,
      | Some(Err(error)) => {
        if self.decider.decide(&error) == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        release(error);
      },
      | None => {},
    }
    cx.complete_stage();
    Ok(())
  }
}

impl<In: Send + 'static, Agg: Send + 'static, Out: Send + 'static> TypedFlowStage
  for AggregateWithBoundaryStage<In, Agg, Out>
{
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Agg: Send + 'static, Out: Send + 'static> FlowStage
  for AggregateWithBoundaryStage<In, Agg, Out>
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("aggregateWithBoundary");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(
      0,
      Box::new(AggregateIn {
        allocate: self.allocate.clone(),
        aggregate: self.aggregate.clone(),
        harvest: self.harvest.clone(),
        decider: cx.inherited().supervision_decider(),
        aggregated: None,
      }),
    );
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
