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

//! Throttle operator (`Throttle.scala:39-115`).

use alloc::{boxed::Box, vec};
use core::{error::Error, time::Duration};

use fraktor_actor_kernel::kernel::timing::token_bucket::TokenBucket;
use fraktor_stream_domain::{
  async_time::{ThrottleDecision, ThrottleRate, ThrottleRateError},
  supervision::SupervisionOutcome,
};

use super::{RateExceededError, ThrottleMode};
use crate::kernel::{
  async_time::{protocol_failure, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

type BoxedCostFn<T> = Box<dyn Fn(&T) -> Result<i32, StreamError> + Send + Sync>;
type CostFn<T> = Arc<dyn Fn(&T) -> Result<i32, StreamError> + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct ThrottleShared<T> {
  bucket: TokenBucket<SharedClock>,
  delayed: Option<Box<T>>,
}

struct ThrottleInHandler<T> {
  rate: ThrottleRate,
  cost_calculation: CostFn<T>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
  shared: Arc<LockCell<ThrottleShared<T>>>,
  timers: StageTimers,
}

impl<T: Send + 'static> InHandler for ThrottleInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(IN)?;
    let calculated = if self.catches_panics {
      StreamError::catching(|| (self.cost_calculation)(&element)).unwrap_or_else(Err)
    } else {
      (self.cost_calculation)(&element)
    };
    let cost = match calculated {
      | Ok(cost) => cost,
      | Err(error) => {
        // Throttle keeps no per-element state, so Restart behaves like Resume and the
        // token bucket is deliberately not reset (`Throttle.scala:76-90`).
        return match self.decider.resolve_outcome(&error) {
          | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
            StreamError::run_cleanup(move || element);
            StreamError::run_cleanup(move || error);
            cx.pull(IN).map_err(protocol_failure)
          },
          | SupervisionOutcome::FailStage => {
            StreamError::run_cleanup(move || element);
            cx.fail_stage(error);
            Ok(())
          },
        };
      },
    };
    // Pekko's interpreter turns the exception `offer` throws for a negative cost into a stage failure.
    let delay = self.shared.with(|shared| shared.bucket.offer(i64::from(cost))).map_err(StreamError::from_error)?;
    match ThrottleDecision::decide(self.rate.mode(), delay) {
      | ThrottleDecision::Emit => cx.push_any(OUT, element).map_err(protocol_failure),
      | ThrottleDecision::Fail => {
        StreamError::run_cleanup(move || element);
        cx.fail_stage(StreamError::from_error(RateExceededError::new("Maximum throttle throughput exceeded.")));
        Ok(())
      },
      | ThrottleDecision::Delay { nanos } => {
        let mut pending = Some(element);
        let previous = self.shared.with(|shared| pending.take().and_then(|element| shared.delayed.replace(element)));
        StreamError::run_cleanup(move || previous);
        // A delay that wrapped negative is due at once, as Pekko's scheduler runs a negative delay.
        self
          .timers
          .schedule_once(TimerKey::STAGE, Duration::from_nanos(u64::try_from(nanos).unwrap_or(0)))
          .map_err(StreamError::from_error)
      },
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if ThrottleDecision::completes_on_upstream_finish(cx.is_available_out(OUT), self.timers.is_active(TimerKey::STAGE))
    {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct ThrottleOutHandler;

impl OutHandler for ThrottleOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(protocol_failure)
  }
}

struct ThrottleTimerHandler<T> {
  shared: Arc<LockCell<ThrottleShared<T>>>,
}

impl<T: Send + 'static> TimerHandler for ThrottleTimerHandler<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    if let Some(element) = self.shared.with(|shared| shared.delayed.take()) {
      cx.push_any(OUT, element).map_err(protocol_failure)?;
    }
    if cx.is_closed_in(IN) {
      cx.complete_stage();
    }
    Ok(())
  }
}

/// The throttle operator: a token bucket of `effective_maximum_burst` tokens refilled at
/// `cost` tokens per `per`, shaping or enforcing the rate (`Flow.throttle`).
pub struct ThrottleStage<T> {
  rate: ThrottleRate,
  cost_calculation: CostFn<T>,
  /// Overrides the supervision strategy of the attributes that the stage inherits.
  decider: Option<SupervisionDecider>,
}

impl<T> Clone for ThrottleStage<T> {
  fn clone(&self) -> Self {
    Self { rate: self.rate, cost_calculation: self.cost_calculation.clone(), decider: self.decider.clone() }
  }
}

impl<T: Send + 'static> ThrottleStage<T> {
  /// Creates a throttle of `cost` tokens per `per`, charging each element
  /// `cost_calculation(element)` tokens (`throttle(cost, per, maximumBurst, costCalculation, mode)`).
  ///
  /// # Errors
  ///
  /// Returns the [`ThrottleRateError`] of the original's `require` checks.
  pub fn new(
    cost: i32,
    per: Duration,
    maximum_burst: i32,
    cost_calculation: impl Fn(&T) -> Result<i32, StreamError> + Send + Sync + 'static,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    let rate = ThrottleRate::validate(cost, SharedClock::nanos_of(per), maximum_burst, mode.to_domain())?;
    let boxed: BoxedCostFn<T> = Box::new(cost_calculation);
    Ok(Self { rate, cost_calculation: Arc::from(boxed), decider: None })
  }

  /// Creates a throttle of `elements` elements per `per`, each costing one token
  /// (`throttle(elements, per, maximumBurst, mode)`).
  ///
  /// # Errors
  ///
  /// Returns the [`ThrottleRateError`] of the original's `require` checks.
  pub fn per_element(
    elements: i32,
    per: Duration,
    maximum_burst: i32,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    Self::new(elements, per, maximum_burst, |_| Ok(1), mode)
  }

  /// Like [`new`](Self::new) for a cost calculation with an error type of its own. The supervision
  /// strategy decides about its `Err`, as about an exception thrown from `costCalculation`.
  ///
  /// # Errors
  ///
  /// Returns the [`ThrottleRateError`] of the original's `require` checks.
  pub fn try_new<E: Error + Send + Sync + 'static>(
    cost: i32,
    per: Duration,
    maximum_burst: i32,
    cost_calculation: impl Fn(&T) -> Result<i32, E> + Send + Sync + 'static,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    let cost_calculation = move |element: &T| cost_calculation(element).map_err(StreamError::from_error);
    Self::new(cost, per, maximum_burst, cost_calculation, mode)
  }

  /// Sets the supervision decider applied to failures of the cost calculation, in place of the
  /// `SupervisionStrategy` attribute.
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = Some(decider);
    self
  }

  /// Returns the validated rate.
  #[must_use]
  pub const fn rate(&self) -> ThrottleRate {
    self.rate
  }

  /// Builds the stage at `stage_id` of the interpreter, wired to `in_conn` and `out_conn`,
  /// with its timers in `registry` (`createLogic`). Without a decider of its own the stage stops at a
  /// failure of the cost calculation.
  ///
  /// # Errors
  ///
  /// Fails with the `TokenBucketError::NegativeCapacity` of the kernel when the effective burst is negative, as the
  /// original's `NanoTimeTokenBucket` constructor does for a negative capacity in shaping mode.
  pub fn build_stage_logic(
    &self,
    stage_id: usize,
    in_conn: usize,
    out_conn: usize,
    registry: &StageTimerRegistry,
  ) -> Result<StageLogic, StreamError> {
    let decider = self.decider.clone().unwrap_or_else(SupervisionDecider::stopping);
    self.build_supervised(stage_id, (in_conn, out_conn), registry, decider)
  }

  fn build_supervised(
    &self,
    stage_id: usize,
    (in_conn, out_conn): (usize, usize),
    registry: &StageTimerRegistry,
    decider: SupervisionDecider,
  ) -> Result<StageLogic, StreamError> {
    let capacity = self.rate.effective_maximum_burst();
    let bucket = TokenBucket::new(capacity, self.rate.nanos_between_tokens(), registry.clock().clone())
      .map_err(StreamError::from_error)?;
    let shared = Arc::new(LockCell::new(ThrottleShared { bucket, delayed: None }));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("Throttle");
    let catches_panics = !decider.is_stopping();
    logic.set_silent_stop_on_push(!catches_panics);
    let init_shared = shared.clone();
    logic.set_pre_start(move |_cx| {
      init_shared.with(|shared| shared.bucket.init());
      Ok(())
    });
    logic.set_in_handler(
      IN.index(),
      Box::new(ThrottleInHandler {
        rate: self.rate,
        cost_calculation: self.cost_calculation.clone(),
        decider,
        catches_panics,
        shared: shared.clone(),
        timers: registry.stage_timers(stage_id),
      }),
    );
    logic.set_out_handler(OUT.index(), Box::new(ThrottleOutHandler));
    registry.install(&mut logic, stage_id, Box::new(ThrottleTimerHandler { shared }));
    Ok(logic)
  }
}

impl<T: Send + 'static> TypedFlowStage for ThrottleStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for ThrottleStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("throttle needs the stage timers of a running stream"));
    };
    let decider = self.decider.clone().unwrap_or_else(|| cx.inherited().supervision_decider());
    let mut logic = self.build_supervised(stage_id, (in_conn, out_conn), registry, decider.clone())?;
    logic.set_supervision_decider(decider);
    logic.set_attributes(cx.inherited());
    Ok((logic, NotUsed))
  }
}
