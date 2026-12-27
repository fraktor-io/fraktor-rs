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
use core::time::Duration;

use fraktor_actor_kernel::kernel::timing::token_bucket::TokenBucket;
use fraktor_stream_kernel_domain::{
  async_time::{ThrottleDecision, ThrottleRate, ThrottleRateError},
  supervision::SupervisionOutcome,
};

use super::{RateExceededError, ThrottleMode};
use crate::async_time::{protocol_failure, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey};
use crate::kernel::{
  error::StreamError,
  io::IllegalArgumentError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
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
  shared: Arc<LockCell<ThrottleShared<T>>>,
  timers: StageTimers,
}

impl<T: Send + 'static> InHandler for ThrottleInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_boxed::<T>(IN)?;
    let cost = match (self.cost_calculation)(&element) {
      | Ok(cost) => cost,
      | Err(error) => {
        // Throttle keeps no per-element state, so Restart behaves like Resume and the
        // token bucket is deliberately not reset (`Throttle.scala:76-90`).
        return match self.decider.resolve_outcome(&error) {
          | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
            drop(element);
            cx.pull(IN).map_err(protocol_failure)
          },
          | SupervisionOutcome::FailStage => {
            drop(element);
            cx.fail_stage(error);
            Ok(())
          },
        };
      },
    };
    // The bucket panics on a negative cost; Pekko's interpreter turns the
    // exception `offer` throws into a stage failure, so the stage checks first.
    if cost < 0 {
      return Err(StreamError::from_error(IllegalArgumentError::new("Cost must be non-negative")));
    }
    let delay = self.shared.with(|shared| shared.bucket.offer(i64::from(cost)));
    match ThrottleDecision::decide(self.rate.mode(), delay) {
      | ThrottleDecision::Emit => cx.push_any(OUT, element).map_err(protocol_failure),
      | ThrottleDecision::Fail => {
        drop(element);
        cx.fail_stage(StreamError::from_error(RateExceededError::new("Maximum throttle throughput exceeded.")));
        Ok(())
      },
      | ThrottleDecision::Delay { nanos } => {
        let mut pending = Some(element);
        let previous = self.shared.with(|shared| pending.take().and_then(|element| shared.delayed.replace(element)));
        drop(previous);
        // A delay that wrapped negative is due at once, as Pekko's scheduler runs a negative delay.
        self.timers.schedule_once(TimerKey::STAGE, Duration::from_nanos(u64::try_from(nanos).unwrap_or(0)));
        Ok(())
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
  decider: SupervisionDecider,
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
    Ok(Self { rate, cost_calculation: Arc::from(boxed), decider: SupervisionDecider::stopping() })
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

  /// Sets the supervision decider applied to failures of the cost calculation
  /// (`SupervisionStrategy` attribute).
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = decider;
    self
  }

  /// Returns the validated rate.
  #[must_use]
  pub const fn rate(&self) -> ThrottleRate {
    self.rate
  }

  /// Builds the stage at `stage_id` of the interpreter, wired to `in_conn` and `out_conn`,
  /// with its timers in `registry` (`createLogic`).
  ///
  /// # Errors
  ///
  /// Fails with [`IllegalArgumentError`] when the effective burst is negative, as the
  /// original's `NanoTimeTokenBucket` constructor does for a negative capacity in shaping mode.
  pub fn build_stage_logic(
    &self,
    stage_id: usize,
    in_conn: usize,
    out_conn: usize,
    registry: &StageTimerRegistry,
  ) -> Result<StageLogic, StreamError> {
    let capacity = self.rate.effective_maximum_burst();
    // The bucket panics on a negative capacity; the original's constructor
    // throws inside `createLogic`, which fails the materialization instead.
    if capacity < 0 {
      return Err(StreamError::from_error(IllegalArgumentError::requirement_failed("Capacity must be non-negative.")));
    }
    let bucket = TokenBucket::new(capacity, self.rate.nanos_between_tokens(), registry.clock().clone());
    let shared = Arc::new(LockCell::new(ThrottleShared { bucket, delayed: None }));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("Throttle");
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
        decider: self.decider.clone(),
        shared: shared.clone(),
        timers: registry.stage_timers(stage_id),
      }),
    );
    logic.set_out_handler(OUT.index(), Box::new(ThrottleOutHandler));
    registry.install(&mut logic, stage_id, Box::new(ThrottleTimerHandler { shared }));
    Ok(logic)
  }
}
