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

//! Predicate-delimited substream stage (`Split`, `StreamOfStreams.scala:580-775`).

use alloc::{boxed::Box, vec};
use core::time::Duration;

use fraktor_stream_kernel_domain::supervision::SupervisionDirective;

use super::{
  source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  substream_outlet::pull_in,
  SplitDecision,
};
use crate::{
  async_time::{StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute},
    error::{NoMoreElementsNeededError, StreamError},
    operators::{FlowStage, SharedCore, TypedFlowStage},
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
    sync::Arc,
    traversal::NotUsed,
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SUBSCRIPTION_TIMER: TimerKey = TimerKey::new(0);

type PredDyn<T> = dyn Fn(&T) -> Result<bool, StreamError> + Send + Sync;
type PredicateFn<T> = Arc<PredDyn<T>>;

/// Splits an incoming stream into consecutive substreams before or after elements matching a
/// predicate, emitting each substream as a [`SubSource`] (`Split`, `StreamOfStreams.scala:580-775`).
pub struct SplitStage<T> {
  decision: SplitDecision,
  predicate: PredicateFn<T>,
}

impl<T> SplitStage<T> {
  /// Splits before each element for which `predicate` returns `Ok(true)` (`Split.when`).
  #[must_use]
  pub fn when(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { decision: SplitDecision::SplitBefore, predicate: Arc::from(f) }
  }

  /// Splits after each element for which `predicate` returns `Ok(true)` (`Split.after`).
  #[must_use]
  pub fn after(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { decision: SplitDecision::SplitAfter, predicate: Arc::from(f) }
  }

  /// Returns whether this stage splits before or after matching elements.
  #[must_use]
  pub const fn decision(&self) -> SplitDecision {
    self.decision
  }
}

struct ActiveSplit<T> {
  id: u64,
  outlet: SubSourceOutlet<T>,
  first: Option<T>,
  complete_after_first: bool,
  cancelled: bool,
}

struct Core<T> {
  timers: Option<StageTimers>,
  subscription_timeout: Duration,
  decision: SplitDecision,
  predicate: PredicateFn<T>,
  decider: SupervisionDecider,
  current: Option<ActiveSplit<T>>,
  waiting: Option<SubSource<T>>,
  next_id: u64,
}

impl<T: Send + 'static> Core<T> {
  fn book_timeout(&self) {
    if let Some(timers) = &self.timers {
      timers.schedule_once(SUBSCRIPTION_TIMER, self.subscription_timeout);
    }
  }

  fn cancel_timeout(&self) {
    if let Some(timers) = &self.timers {
      timers.cancel(SUBSCRIPTION_TIMER);
    }
  }

  fn close_current(&mut self, err: Option<StreamError>) {
    self.cancel_timeout();
    if let Some(cur) = self.current.take() {
      match err {
        | Some(error) => cur.outlet.fail(error),
        | None => cur.outlet.complete(),
      }
    }
    self.waiting = None;
  }

  fn fail_all(&mut self, cx: &mut StageContext<'_>, err: StreamError) {
    self.close_current(Some(err.clone()));
    cx.fail_stage(err);
  }

  fn push_substream_source(&mut self, cx: &mut StageContext<'_>, source: SubSource<T>) -> Result<(), StreamError> {
    cx.push(OUT, source).map_err(StreamError::from_protocol)?;
    self.book_timeout();
    Ok(())
  }

  fn hand_over(
    &mut self,
    cx: &mut StageContext<'_>,
    core: &SharedCore<Self>,
    first: Option<T>,
    complete_after_first: bool,
  ) -> Result<(), StreamError> {
    if cx.is_closed_out(OUT) {
      cx.complete_stage();
      return Ok(());
    }
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("id exhausted"))?;
    let outlet = SubSourceOutlet::new(cx, SubHandler { id, core: core.clone() });
    let source = outlet.source();
    cx.set_keep_going(first.is_some());
    self.current = Some(ActiveSplit { id, outlet, first, complete_after_first, cancelled: false });
    if cx.is_available_out(OUT) {
      return self.push_substream_source(cx, source);
    }
    self.waiting = Some(source);
    Ok(())
  }

  fn eval_pred(&mut self, cx: &mut StageContext<'_>, elem: &T) -> Result<Option<bool>, StreamError> {
    match StreamError::catching(|| (self.predicate)(elem)).unwrap_or_else(Err) {
      | Ok(m) => Ok(Some(m)),
      | Err(e) if self.decider.decide(&e) == SupervisionDirective::Resume => {
        pull_in(cx, IN)?;
        Ok(None)
      },
      | Err(e) => {
        self.fail_all(cx, e);
        Ok(None)
      },
    }
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>, core: &SharedCore<Self>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    if self.current.is_none() {
      let split_now = if self.decision == SplitDecision::SplitAfter {
        let Some(m) = self.eval_pred(cx, &elem)? else { return Ok(()) };
        m
      } else {
        false
      };
      return self.hand_over(cx, core, Some(elem), split_now);
    }
    let Some(matched) = self.eval_pred(cx, &elem)? else { return Ok(()) };
    if matched {
      if let Some(cur) = self.current.take() {
        self.cancel_timeout();
        if self.decision == SplitDecision::SplitAfter {
          if !cur.cancelled {
            cur.outlet.push(elem)?;
            cur.outlet.complete();
          }
          if cx.is_closed_out(OUT) {
            cx.complete_stage();
            return Ok(());
          }
          return pull_in(cx, IN);
        }
        if !cur.cancelled {
          cur.outlet.complete();
        }
      }
      return self.hand_over(cx, core, Some(elem), false);
    }
    if self.current.as_ref().is_some_and(|c| c.cancelled) {
      return pull_in(cx, IN);
    }
    if let Some(cur) = self.current.as_mut() {
      cur.outlet.push(elem)?;
    }
    Ok(())
  }

  fn on_sub_pull(&mut self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    if !self.current.as_ref().is_some_and(|c| c.id == id) {
      return Ok(());
    }
    self.cancel_timeout();
    let Some(cur) = self.current.as_mut() else {
      return Ok(());
    };
    if let Some(first) = cur.first.take() {
      cur.outlet.push(first)?;
      cx.set_keep_going(false);
      if cur.complete_after_first {
        cur.outlet.complete();
        self.current = None;
        if cx.is_closed_in(IN) || cx.is_closed_out(OUT) {
          cx.complete_stage();
        } else if cx.is_available_out(OUT) {
          pull_in(cx, IN)?;
        }
      }
      return Ok(());
    }
    pull_in(cx, IN)
  }

  fn on_sub_cancel(
    &mut self,
    cx: &mut StageContext<'_>,
    id: u64,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    if !self.current.as_ref().is_some_and(|c| c.id == id) {
      return Ok(());
    }
    let fallback = StreamError::from_error(NoMoreElementsNeededError);
    let eager = self.decider.decide(cause.as_ref().unwrap_or(&fallback)) == SupervisionDirective::Stop;
    if let Some(cur) = self.current.as_mut() {
      cur.cancelled = true;
      cur.outlet.complete();
    }
    self.cancel_timeout();
    if cx.is_closed_in(IN) || cx.is_closed_out(OUT) || eager {
      self.close_current(None);
      cx.cancel_stage(cause);
      return Ok(());
    }
    pull_in(cx, IN)
  }

  /// `Split.onTimer` (`StreamOfStreams.scala:683`): times out the current unmaterialized substream
  /// so any later materialization fails with `SubscriptionTimeoutError`, and releases the parent
  /// stage from waiting on the timed-out substream.
  fn on_timer(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let timed_out = self.current.as_ref().is_some_and(|cur| {
      if cur.outlet.is_closed() {
        return false;
      }
      cur.outlet.timeout(self.subscription_timeout);
      cur.outlet.is_closed()
    });
    if timed_out {
      self.current = None;
      cx.set_keep_going(false);
      if cx.is_closed_in(IN) || cx.is_closed_out(OUT) {
        cx.complete_stage();
      } else if cx.is_available_out(OUT) {
        pull_in(cx, IN)?;
      }
    }
    Ok(())
  }
}

struct SubHandler<T> {
  id: u64,
  core: SharedCore<Core<T>>,
}

impl<T: Send + 'static> SubSourceOutletHandler<T> for SubHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    self.core.run(|c| c.on_sub_pull(cx, self.id))
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<T>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.core.run(|c| c.on_sub_cancel(cx, self.id, cause))
  }
}

struct Handler<T>(SharedCore<Core<T>>);

impl<T: Send + 'static> InHandler for Handler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let core = self.0.clone();
    self.0.run(|c| c.on_push(cx, &core))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if let Some(cur) = c.current.as_mut() {
        if cur.first.is_some() {
          cur.complete_after_first = true;
          cx.set_keep_going(true);
          return Ok(());
        }
        cur.outlet.complete();
        c.current = None;
      }
      cx.complete_stage();
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.run(|c| {
      c.fail_all(cx, err);
      Ok(())
    })
  }
}

impl<T: Send + 'static> OutHandler for Handler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if let Some(source) = c.waiting.take() {
        return c.push_substream_source(cx, source);
      }
      if c.current.is_none() {
        pull_in(cx, IN)?;
      }
      Ok(())
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if c.current.is_none() || c.waiting.is_some() || c.current.as_ref().is_some_and(|s| s.cancelled) {
        c.close_current(None);
        cx.cancel_stage(cause);
      } else {
        cx.set_keep_going(true);
      }
      Ok(())
    })
  }
}

impl<T: Send + 'static> TimerHandler for Handler<T> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|c| c.on_timer(cx))
  }
}

impl<T: Send + 'static> SplitStage<T> {
  /// Builds the [`StageLogic`] of this stage at index `stage_id` in its graph, wiring its
  /// subscription timeout timer into `registry` (`StreamOfStreams.scala:677-683`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if stage initialization fails.
  pub fn build_stage_logic(
    &self,
    stage_id: usize,
    in_conn: usize,
    out_conn: usize,
    registry: &StageTimerRegistry,
    attributes: &Attributes,
  ) -> Result<StageLogic, StreamError> {
    let timers = registry.stage_timers(stage_id);
    let (logic, shared) = self.build_logic(in_conn, out_conn, Some(timers), attributes);
    registry.attach(stage_id, Box::new(Handler(shared)));
    Ok(logic)
  }

  fn build_logic(
    &self,
    in_conn: usize,
    out_conn: usize,
    timers: Option<StageTimers>,
    attributes: &Attributes,
  ) -> (StageLogic, SharedCore<Core<T>>) {
    let label = if self.decision == SplitDecision::SplitBefore { "splitWhen" } else { "splitAfter" };
    let timeout_ms = attributes
      .get::<SubscriptionTimeoutAttribute>()
      .map_or(SubscriptionTimeoutAttribute::DEFAULT_TIMEOUT_MILLIS, SubscriptionTimeoutAttribute::timeout_millis);
    let stop_timers = timers.clone();
    let shared = SharedCore::new(
      Core {
        timers,
        subscription_timeout: Duration::from_millis(timeout_ms),
        decision: self.decision,
        predicate: self.predicate.clone(),
        decider: attributes.supervision_decider(),
        current: None,
        waiting: None,
        next_id: 0,
      },
      label,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(label);
    logic.set_attributes(attributes);
    logic.set_in_handler(0, Box::new(Handler(shared.clone())));
    logic.set_out_handler(0, Box::new(Handler(shared.clone())));
    let stop_shared = shared.clone();
    logic.set_post_stop_fallible(move || {
      if let Some(timers) = &stop_timers {
        timers.release();
      }
      stop_shared.run(|c| {
        c.close_current(None);
        Ok(())
      })
    });
    (logic, shared)
  }
}

impl<T> Clone for SplitStage<T> {
  fn clone(&self) -> Self {
    Self { decision: self.decision, predicate: self.predicate.clone() }
  }
}

impl<T: Send + 'static> TypedFlowStage for SplitStage<T> {
  type In = T;
  type Out = SubSource<T>;
}

impl<T: Send + 'static> FlowStage for SplitStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    if let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) {
      return Ok((self.build_stage_logic(stage_id, in_conn, out_conn, registry, cx.inherited())?, NotUsed));
    }
    Ok((self.build_logic(in_conn, out_conn, None, cx.inherited()).0, NotUsed))
  }
}
