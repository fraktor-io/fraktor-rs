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

//! Retry coordinator (`RetryFlowCoordinator`, `RetryFlowCoordinator.scala:45-161`).

use alloc::{boxed::Box, vec::Vec};
use core::time::Duration;

use fraktor_stream_domain::async_time::{BackoffDelay, RetryBudget};

use super::{protocol_failure, JitterDraw, RetryFlowError, SharedClock, StageTimers, TimerHandler, TimerKey};
use crate::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

type BoxedDecideRetry<In, Out> = Box<dyn Fn(&In, &Out) -> Option<In> + Send + Sync>;
type DecideRetry<In, Out> = Arc<dyn Fn(&In, &Out) -> Option<In> + Send + Sync>;

/// `externalIn`: the elements to process.
pub(crate) const EXTERNAL_IN: InletId = InletId::new(0);
/// `internalIn`: the results of the inner flow.
pub(crate) const INTERNAL_IN: InletId = InletId::new(1);
/// `internalOut`: the elements sent into the inner flow.
pub(crate) const INTERNAL_OUT: OutletId = OutletId::new(0);
/// `externalOut`: the results emitted downstream.
pub(crate) const EXTERNAL_OUT: OutletId = OutletId::new(1);

#[derive(Clone, Copy)]
struct Backoff {
  min_nanos: u64,
  max_nanos: u64,
  factor_ppm: u64,
  max_retries: i32,
}

struct CoordinatorState<In> {
  element_in_progress: Option<In>,
  budget: RetryBudget,
  jitter: JitterDraw,
}

struct Coordinator<In> {
  state: Arc<LockCell<CoordinatorState<In>>>,
  backoff: Arc<Backoff>,
  timers: StageTimers,
}

impl<In> Clone for Coordinator<In> {
  fn clone(&self) -> Self {
    Self { state: self.state.clone(), backoff: self.backoff.clone(), timers: self.timers.clone() }
  }
}

impl<In: Clone + Send + 'static> Coordinator<In> {
  fn in_progress(&self) -> bool {
    self.state.with(|state| state.element_in_progress.is_some())
  }

  /// Returns a copy of the element in progress; the clone runs outside the lock.
  fn element_in_progress(&self) -> Option<In> {
    let taken = self.state.with(|state| state.element_in_progress.take());
    let copy = taken.clone();
    let displaced = self.state.with(|state| match taken {
      | Some(element) => state.element_in_progress.replace(element),
      | None => None,
    });
    StreamError::run_cleanup(move || displaced);
    copy
  }

  // `pushInternal`
  fn push_internal(cx: &mut StageContext<'_>, element: In) -> Result<(), StreamError> {
    cx.push(INTERNAL_OUT, element).map_err(protocol_failure)
  }

  // `pushExternal`
  fn push_external<Out: Send + 'static>(&self, cx: &mut StageContext<'_>, result: Out) -> Result<(), StreamError> {
    let finished = self.state.with(|state| state.element_in_progress.take());
    StreamError::run_cleanup(move || finished);
    cx.push(EXTERNAL_OUT, result).map_err(protocol_failure)?;
    if cx.is_closed_in(EXTERNAL_IN) {
      cx.complete_stage();
    } else if cx.is_available_out(INTERNAL_OUT) {
      cx.pull(EXTERNAL_IN).map_err(protocol_failure)?;
    }
    Ok(())
  }

  // `planRetry`
  fn plan_retry(&self, cx: &mut StageContext<'_>, element: In) -> Result<(), StreamError> {
    let backoff = &self.backoff;
    let mut pending = Some(element);
    let (delay, previous) = self.state.with(|state| {
      let retry_no = u32::try_from(state.budget.retry_no()).unwrap_or(0);
      let draw = state.jitter.next_ppm();
      let delay = BackoffDelay::calculate(retry_no, backoff.min_nanos, backoff.max_nanos, backoff.factor_ppm, draw);
      state.budget = state.budget.plan_retry();
      (delay, pending.take().and_then(|element| state.element_in_progress.replace(element)))
    });
    StreamError::run_cleanup(move || previous);
    cx.pull(INTERNAL_IN).map_err(protocol_failure)?;
    self.timers.schedule_once(TimerKey::STAGE, Duration::from_nanos(delay)).map_err(StreamError::from_error)
  }
}

struct ExternalIn<In>(Coordinator<In>);

impl<In: Clone + Send + 'static> InHandler for ExternalIn<In> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(EXTERNAL_IN)?;
    let mut pending = Some(element.clone());
    let previous = self.0.state.with(|state| {
      state.budget = RetryBudget::new();
      pending.take().and_then(|element| state.element_in_progress.replace(element))
    });
    StreamError::run_cleanup(move || previous);
    Coordinator::push_internal(cx, element)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.0.in_progress() {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct InternalOut<In>(Coordinator<In>);

impl<In: Clone + Send + 'static> OutHandler for InternalOut<In> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.0.in_progress() && !cx.has_been_pulled(EXTERNAL_IN) && !cx.is_closed_in(EXTERNAL_IN) {
      cx.pull(EXTERNAL_IN).map_err(protocol_failure)?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    match cause {
      | Some(error) => cx.fail_stage(error),
      | None if !self.0.in_progress() => cx.complete_stage(),
      // Emit the element in progress before finishing.
      | None => cx.set_keep_going(true),
    }
    Ok(())
  }
}

struct InternalIn<In, Out> {
  coordinator: Coordinator<In>,
  decide_retry: DecideRetry<In, Out>,
}

impl<In: Clone + Send + 'static, Out: Send + 'static> InHandler for InternalIn<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let result: Out = cx.grab(INTERNAL_IN)?;
    let max_retries = self.coordinator.backoff.max_retries;
    let exhausted = self.coordinator.state.with(|state| state.budget.is_exhausted(max_retries));
    let Some(element) = self.coordinator.element_in_progress() else {
      StreamError::run_cleanup(move || result);
      cx.fail_stage(StreamError::from_error(RetryFlowError::UnexpectedElement));
      return Ok(());
    };
    let next = if exhausted { None } else { (self.decide_retry)(&element, &result) };
    StreamError::run_cleanup(move || element);
    match next {
      | None => self.coordinator.push_external(cx, result),
      | Some(next) => {
        StreamError::run_cleanup(move || result);
        self.coordinator.plan_retry(cx, next)
      },
    }
  }
}

struct ExternalOut;

impl OutHandler for ExternalOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.has_been_pulled(INTERNAL_IN) && !cx.is_closed_in(INTERNAL_IN) {
      cx.pull(INTERNAL_IN).map_err(protocol_failure)?;
    }
    Ok(())
  }
}

impl<In: Clone + Send + 'static> TimerHandler for Coordinator<In> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    // An answer of the inner flow during the wait has taken the element (`elementInProgress.get`).
    let none = || StreamError::from_message("NoSuchElementException: OptionVal.None.get");
    Coordinator::push_internal(cx, self.element_in_progress().ok_or_else(none)?)
  }
}

/// The bidirectional stage that sends each external element through an inner flow and
/// retries it with backoff while `decide_retry` asks for it (`RetryFlowCoordinator`).
///
/// Inlets: `0` external in, `1` internal in. Outlets: `0` internal out, `1` external out.
/// Only one element is in the retry cycle at a time.
pub struct RetryFlowCoordinator<In, Out> {
  backoff: Backoff,
  decide_retry: DecideRetry<In, Out>,
}

impl<In, Out> Clone for RetryFlowCoordinator<In, Out> {
  fn clone(&self) -> Self {
    Self { backoff: self.backoff, decide_retry: self.decide_retry.clone() }
  }
}

impl<In: Clone + Send + 'static, Out: Send + 'static> RetryFlowCoordinator<In, Out> {
  /// Creates the reusable coordinator retrying at most `max_retries` times with backoff between
  /// `min_backoff` and `max_backoff` stretched by up to `random_factor`.
  #[must_use]
  pub fn new(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
    max_retries: i32,
    decide_retry: impl Fn(&In, &Out) -> Option<In> + Send + Sync + 'static,
  ) -> Self {
    let boxed: BoxedDecideRetry<In, Out> = Box::new(decide_retry);
    Self {
      backoff: Backoff {
        min_nanos: SharedClock::nanos_of(min_backoff).unsigned_abs(),
        max_nanos: SharedClock::nanos_of(max_backoff).unsigned_abs(),
        factor_ppm: JitterDraw::factor_ppm(random_factor),
        max_retries,
      },
      decide_retry: Arc::from(boxed),
    }
  }
}

impl<In: Clone + Send + 'static, Out: Send + 'static> GraphStage for RetryFlowCoordinator<In, Out> {
  type Mat = NotUsed;
  type Shape = BidiShape<In, In, Out, Out>;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, EXTERNAL_IN.index()), Outlet::new(stage, INTERNAL_OUT.index())),
      FlowShape::new(Inlet::new(stage, INTERNAL_IN.index()), Outlet::new(stage, EXTERNAL_OUT.index())),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("a retry needs the stage timers of a running stream"));
    };
    let timers = registry.stage_timers(stage_id);
    let coordinator = Coordinator {
      state: Arc::new(LockCell::new(CoordinatorState {
        element_in_progress: None,
        budget: RetryBudget::new(),
        jitter: JitterDraw::new(timers.now_nanos().unsigned_abs()),
      })),
      backoff: Arc::new(self.backoff),
      timers,
    };
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("RetryFlow");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(EXTERNAL_IN.index(), Box::new(ExternalIn(coordinator.clone())));
    logic.set_in_handler(
      INTERNAL_IN.index(),
      Box::new(InternalIn { coordinator: coordinator.clone(), decide_retry: self.decide_retry.clone() }),
    );
    logic.set_out_handler(INTERNAL_OUT.index(), Box::new(InternalOut(coordinator.clone())));
    logic.set_out_handler(EXTERNAL_OUT.index(), Box::new(ExternalOut));
    registry.install(&mut logic, stage_id, Box::new(coordinator));
    Ok((logic, NotUsed))
  }
}
