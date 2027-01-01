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

use fraktor_stream_domain::substream::{SplitFailure, SplitHandover};

use super::{
  source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  substream_outlet::pull_in,
  SplitDecision,
};
use crate::kernel::{
  async_time::{StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, SubscriptionTimeoutAttribute},
  buffer::release,
  error::{NoMoreElementsNeededError, StreamError},
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SUBSCRIPTION_TIMER: TimerKey = TimerKey::new(0);

type PredDyn<T> = dyn Fn(&T) -> Result<bool, StreamError> + Send + Sync;
type PredicateFn<T> = Arc<PredDyn<T>>;

/// Where a stage splits. `splitAfter` emits an element that splits at once as a source of its own.
enum Boundary<T> {
  Before,
  After { single: fn(T) -> SubSource<T> },
}

impl<T> Clone for Boundary<T> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for Boundary<T> {}

/// Splits an incoming stream into consecutive substreams before or after elements matching a
/// predicate, emitting each substream as a [`SubSource`] (`Split`, `StreamOfStreams.scala:580-775`).
pub struct SplitStage<T> {
  boundary: Boundary<T>,
  predicate: PredicateFn<T>,
}

impl<T> SplitStage<T> {
  /// Splits before each element for which `predicate` returns `Ok(true)` (`Split.when`).
  #[must_use]
  pub fn when(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { boundary: Boundary::Before, predicate: Arc::from(f) }
  }

  /// Returns whether this stage splits before or after matching elements.
  #[must_use]
  pub const fn decision(&self) -> SplitDecision {
    match self.boundary {
      | Boundary::Before => SplitDecision::SplitBefore,
      | Boundary::After { .. } => SplitDecision::SplitAfter,
    }
  }
}

impl<T: Clone + Send + Sync + 'static> SplitStage<T> {
  /// Splits after each element for which `predicate` returns `Ok(true)` (`Split.after`).
  ///
  /// An element that splits without an open substream becomes a source of its own, which can run more
  /// than once like `Source.single` (`StreamOfStreams.scala:647`). It needs demand on the outlet:
  /// without it the stage fails. If `predicate` fails there, the stage fails under every supervision
  /// strategy.
  #[must_use]
  pub fn after(predicate: impl Fn(&T) -> Result<bool, StreamError> + Send + Sync + 'static) -> Self {
    let f: Box<PredDyn<T>> = Box::new(predicate);
    Self { boundary: Boundary::After { single: SubSource::single }, predicate: Arc::from(f) }
  }
}

/// What the predicate says about an element.
enum SplitAnswer {
  Splits(bool),
  /// It has failed, and the element is dropped.
  Dropped,
  /// It has failed, and the stage fails with its error.
  Failed(StreamError),
}

struct ActiveSplit<T> {
  id: u64,
  outlet: SubSourceOutlet<T>,
  /// The first element until the substream asks for it (`firstElem`).
  first: Option<T>,
  complete_after_first: bool,
  /// The substream waits for demand on `out` (`substreamWaitingToBePushed`).
  waiting: bool,
  cancelled: bool,
}

struct Core<T> {
  timers: Option<StageTimers>,
  subscription_timeout: Duration,
  boundary: Boundary<T>,
  predicate: PredicateFn<T>,
  decider: SupervisionDecider,
  current: Option<ActiveSplit<T>>,
  next_id: u64,
}

impl<T: Send + 'static> Core<T> {
  fn book_timeout(&self) -> Result<(), StreamError> {
    if let Some(timers) = &self.timers {
      timers.schedule_once(SUBSCRIPTION_TIMER, self.subscription_timeout).map_err(StreamError::from_error)?;
    }
    Ok(())
  }

  fn cancel_timeout(&self) {
    if let Some(timers) = &self.timers {
      timers.cancel(SUBSCRIPTION_TIMER);
    }
  }

  fn close_current(&mut self, err: Option<StreamError>) {
    self.cancel_timeout();
    if let Some(ActiveSplit { outlet, first, .. }) = self.current.take() {
      release(first);
      match err {
        | Some(error) => outlet.fail(error),
        | None => outlet.complete(),
      }
    }
  }

  fn fail_all(&mut self, cx: &mut StageContext<'_>, err: StreamError) {
    self.close_current(Some(err.clone()));
    cx.fail_stage(err);
  }

  /// `Split.pushSubstreamSource` (`StreamOfStreams.scala:677-681`).
  fn push_substream_source(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(cur) = self.current.as_mut() {
      cx.push(OUT, cur.outlet.source()).map_err(StreamError::from_protocol)?;
      cur.waiting = false;
      self.book_timeout()?;
    }
    Ok(())
  }

  /// `Split.handOver` (`StreamOfStreams.scala:662-675`) for a substream that holds `first`.
  fn hand_over(
    &mut self,
    cx: &mut StageContext<'_>,
    core: &SharedCore<Self>,
    first: Option<T>,
  ) -> Result<(), StreamError> {
    let handover = SplitHandover::decide(cx.is_closed_out(OUT), cx.is_available_out(OUT), first.is_some());
    if handover == SplitHandover::CompleteStage {
      cx.complete_stage();
      return Ok(());
    }
    let id = self.next_id;
    self.next_id = id.checked_add(1).ok_or_else(|| StreamError::from_message("id exhausted"))?;
    let outlet = SubSourceOutlet::new(cx, "SplitSource", SubHandler { id, core: core.clone() });
    cx.set_keep_going(first.is_some());
    let waiting = handover == SplitHandover::WaitForDemand;
    self.current = Some(ActiveSplit { id, outlet, first, complete_after_first: false, waiting, cancelled: false });
    match handover {
      | SplitHandover::PushSubstream => self.push_substream_source(cx),
      | SplitHandover::PullElement => pull_in(cx, IN),
      | SplitHandover::WaitForDemand | SplitHandover::CompleteStage => Ok(()),
    }
  }

  /// The answer of the predicate, or what its failure leads to. The only error is the panic of the decider.
  fn splits_at(&self, elem: &T) -> Result<SplitAnswer, StreamError> {
    let error = match StreamError::catching(|| (self.predicate)(elem)).unwrap_or_else(Err) {
      | Ok(splits) => return Ok(SplitAnswer::Splits(splits)),
      | Err(error) => error,
    };
    let (directive, error) = if self.current.is_some() {
      let (directive, error) = self.decider.judge(error)?;
      (Some(directive), error)
    } else {
      (None, error)
    };
    match SplitFailure::decide(directive) {
      | SplitFailure::DropElement => {
        release(error);
        Ok(SplitAnswer::Dropped)
      },
      | SplitFailure::FailStage => Ok(SplitAnswer::Failed(error)),
    }
  }

  /// `Split.onPush` (`StreamOfStreams.scala:642-660`): no substream is open.
  fn open(&mut self, cx: &mut StageContext<'_>, core: &SharedCore<Self>, elem: T) -> Result<(), StreamError> {
    if let Boundary::After { single } = self.boundary {
      match self.splits_at(&elem) {
        | Ok(SplitAnswer::Splits(true)) => {
          cx.push(OUT, single(elem)).map_err(StreamError::from_protocol)?;
          return self.hand_over(cx, core, None);
        },
        | Ok(SplitAnswer::Splits(false) | SplitAnswer::Dropped) => {},
        | Ok(SplitAnswer::Failed(error)) | Err(error) => {
          release(elem);
          return Err(error);
        },
      }
    }
    self.hand_over(cx, core, Some(elem))
  }

  /// `SubstreamHandler.onPush` (`StreamOfStreams.scala:729-755`).
  fn go_on(&mut self, cx: &mut StageContext<'_>, core: &SharedCore<Self>, elem: T) -> Result<(), StreamError> {
    let splits = match self.splits_at(&elem) {
      | Ok(SplitAnswer::Splits(splits)) => splits,
      | Ok(SplitAnswer::Dropped) => {
        release(elem);
        return pull_in(cx, IN);
      },
      | Ok(SplitAnswer::Failed(error)) => {
        release(elem);
        self.fail_all(cx, error);
        return Ok(());
      },
      | Err(decider_panic) => {
        release(elem);
        return Err(decider_panic);
      },
    };
    let cancelled = self.current.as_ref().is_some_and(|cur| cur.cancelled);
    if !splits {
      return match &self.current {
        | Some(cur) if !cancelled => cur.outlet.push(elem),
        | _ => {
          release(elem);
          pull_in(cx, IN)
        },
      };
    }
    let ended = self.current.take().and_then(|cur| {
      release(cur.first);
      (!cancelled).then_some(cur.outlet)
    });
    if matches!(self.boundary, Boundary::Before) {
      if let Some(outlet) = ended {
        outlet.complete();
      }
      return self.hand_over(cx, core, Some(elem));
    }
    if let Some(outlet) = ended {
      outlet.push(elem)?;
      outlet.complete();
    } else {
      release(elem);
    }
    pull_in(cx, IN)
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>, core: &SharedCore<Self>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    if self.current.is_some() {
      self.go_on(cx, core, elem)
    } else {
      self.open(cx, core, elem)
    }
  }

  /// `SubstreamHandler.onPull` (`StreamOfStreams.scala:706-717`).
  fn on_sub_pull(&mut self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    if !self.current.as_ref().is_some_and(|c| c.id == id) {
      return Ok(());
    }
    self.cancel_timeout();
    let Some(cur) = self.current.as_mut() else {
      return Ok(());
    };
    let Some(first) = cur.first.take() else {
      return pull_in(cx, IN);
    };
    cur.outlet.push(first)?;
    cx.set_keep_going(false);
    if cur.complete_after_first {
      self.close_current(None);
      cx.complete_stage();
    }
    Ok(())
  }

  /// `SubstreamHandler.onDownstreamFinish` (`StreamOfStreams.scala:719-727`): whether `out` is closed
  /// does not count.
  fn on_sub_cancel(
    &mut self,
    cx: &mut StageContext<'_>,
    id: u64,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    let Some(cur) = self.current.as_mut().filter(|cur| cur.id == id) else {
      return Ok(());
    };
    cur.cancelled = true;
    self.cancel_timeout();
    if !cx.is_closed_in(IN) {
      let asked = cause.clone().unwrap_or_else(|| StreamError::from_error(NoMoreElementsNeededError));
      match self.decider.rule(asked) {
        | Ok(SupervisionRuling::Fail(_)) => {},
        | Ok(SupervisionRuling::Resume | SupervisionRuling::Restart) => {
          release(cause);
          return pull_in(cx, IN);
        },
        | Err(decider_panic) => {
          release(cause);
          return Err(decider_panic);
        },
      }
    }
    self.close_current(None);
    cx.cancel_stage(cause);
    Ok(())
  }

  /// `Split.onTimer` (`StreamOfStreams.scala:683`): only times out the source of the current
  /// substream, so that a later materialization fails with `SubscriptionTimeoutError`. The stage
  /// keeps the substream and does not pull `in` for another one.
  fn on_timer(&self) {
    if let Some(cur) = &self.current {
      cur.outlet.timeout(self.subscription_timeout);
    }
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
    self.0.run(|c| match &c.current {
      | None => pull_in(cx, IN),
      | Some(cur) if cur.waiting => c.push_substream_source(cx),
      | Some(_) => Ok(()),
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|c| {
      if c.current.as_ref().is_none_or(|cur| cur.waiting || cur.cancelled) {
        c.close_current(None);
        cx.cancel_stage(cause);
      }
      Ok(())
    })
  }
}

impl<T: Send + 'static> TimerHandler for Handler<T> {
  fn on_timer(&mut self, _cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.run(|c| {
      c.on_timer();
      Ok(())
    })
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
    let label = match self.boundary {
      | Boundary::Before => "splitWhen",
      | Boundary::After { .. } => "splitAfter",
    };
    let timeout_ms = attributes
      .get::<SubscriptionTimeoutAttribute>()
      .map_or(SubscriptionTimeoutAttribute::DEFAULT_TIMEOUT_MILLIS, SubscriptionTimeoutAttribute::timeout_millis);
    let stop_timers = timers.clone();
    let shared = SharedCore::new(
      Core {
        timers,
        subscription_timeout: Duration::from_millis(timeout_ms),
        boundary: self.boundary,
        predicate: self.predicate.clone(),
        decider: attributes.supervision_decider(),
        current: None,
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
    Self { boundary: self.boundary, predicate: self.predicate.clone() }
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
