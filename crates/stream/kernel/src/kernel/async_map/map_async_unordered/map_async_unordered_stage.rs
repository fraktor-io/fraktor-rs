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

//! `mapAsyncUnordered` (`MapAsyncUnordered`, `Ops.scala:1503-1607`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_stream_domain::{
  async_slots::{InFlightBudget, MapAsyncParallelism, SlotTenancy},
  supervision::SupervisionDirective,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};

use super::MapAsyncUnorderedStatus;
use crate::kernel::{
  async_map::{call_user, poll_user, FailureLog, StageFuture},
  async_time::protocol_failure,
  attributes::SupervisionStrategyAttribute,
  buffer::{release, release_each, ElementBuffer},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "map_async_unordered_stage_test.rs"]
mod tests;

/// What a future completed with. `None` is Pekko's `null` element.
type Outcome<Out> = Result<Option<Out>, StreamError>;
type BoxedMapAsyncFn<In, Out> = Box<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;
type MapAsyncFn<In, Out> = Arc<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// The largest number of slots that a stage reserves room for when it starts. The pool grows beyond
/// that only as far as elements are in flight together, however large `parallelism` is.
const INITIAL_POOL_CAP: usize = 64;

/// Completes with `Some` of what `F` completes with, without a state machine around it.
struct SomeFuture<F>(F);

impl<F, Out> Future for SomeFuture<F>
where
  F: Future<Output = Result<Out, StreamError>>,
{
  type Output = Result<Option<Out>, StreamError>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: the pin of `SomeFuture` is structural for its only field. The type has no `Unpin` of
    // its own, so it is `Unpin` only if `F` is. It has no `Drop`, is not `repr(packed)`, and
    // nothing else hands out `&mut F` or moves `F` out.
    let future = unsafe { self.map_unchecked_mut(|wrapper| &mut wrapper.0) };
    future.poll(cx).map(|result| result.map(Some))
  }
}

/// The slot of the element being started or polled, with the generation that the element has.
struct SlotLease {
  index: usize,
  generation: u64,
  waker: Waker,
  gate: WakeGate,
}

/// The place of one running future. It outlives its element, so that `waker` and `gate` serve the
/// next one as well. `tenancy` tells the elements apart.
struct UnorderedSlot<Out> {
  tenancy: SlotTenancy,
  future: Option<StageFuture<Option<Out>>>,
  waker: Waker,
  gate: WakeGate,
}

/// What a completed future left to do.
enum Completion<Out> {
  /// The element has left its slot, so its result is dropped.
  Stale(Outcome<Out>),
  /// A `null` element was dropped.
  Skipped {
    todo_is_zero: bool,
  },
  Emit(Out),
  /// The element waits for demand.
  Buffered,
  Failed {
    error: StreamError,
    todo_is_zero: bool,
  },
}

/// The running futures, the results waiting for demand, and `todo` against the parallelism.
///
/// Every slot is in `free_slots` or one of the `in_flight` occupied ones. `in_flight` and the
/// length of `buffer` add up to what `budget` holds.
struct UnorderedState<Out> {
  slots: Vec<UnorderedSlot<Out>>,
  free_slots: Vec<usize>,
  in_flight: usize,
  buffer: ElementBuffer<Out>,
  budget: InFlightBudget,
}

impl<Out> Drop for UnorderedState<Out> {
  fn drop(&mut self) {
    release_each(self.slots.drain(..));
  }
}

impl<Out> UnorderedState<Out> {
  fn new(parallelism: MapAsyncParallelism) -> Self {
    let cap = usize::try_from(parallelism.get()).map_or(INITIAL_POOL_CAP, |wanted| wanted.min(INITIAL_POOL_CAP));
    Self {
      slots: Vec::with_capacity(cap),
      free_slots: Vec::with_capacity(cap),
      in_flight: 0,
      buffer: ElementBuffer::new(),
      budget: InFlightBudget::new(parallelism),
    }
  }

  /// Gives a new element a free slot, or returns the index of the slot to make.
  fn acquire_free(&mut self) -> Result<SlotLease, usize> {
    let index = self.free_slots.pop().ok_or(self.slots.len())?;
    let slot = self.slots.get_mut(index).ok_or(index)?;
    slot.tenancy = slot.tenancy.lease().occupy();
    let lease =
      SlotLease { index, generation: slot.tenancy.generation(), waker: slot.waker.clone(), gate: slot.gate.clone() };
    self.count_started();
    Ok(lease)
  }

  /// Adds the slot of `waker` and `gate` for a new element.
  fn push_new_slot(&mut self, waker: Waker, gate: WakeGate) -> SlotLease {
    let index = self.slots.len();
    let tenancy = SlotTenancy::new().lease().occupy();
    self.slots.push(UnorderedSlot { tenancy, future: None, waker: waker.clone(), gate: gate.clone() });
    self.count_started();
    SlotLease { index, generation: tenancy.generation(), waker, gate }
  }

  fn count_started(&mut self) {
    self.in_flight += 1;
    if let Some(budget) = self.budget.take() {
      self.budget = budget;
    }
  }

  /// The slot `index` as long as it holds the element of `generation`.
  fn active_mut(&mut self, index: usize, generation: u64) -> Option<&mut UnorderedSlot<Out>> {
    self.slots.get_mut(index).filter(|slot| slot.tenancy.admits(generation))
  }

  /// Takes the running future of slot `index` to poll it. A slot without one gives its gate, if
  /// there is such a slot: the wake came from a future that has completed.
  fn take_running(&mut self, index: usize) -> Result<(StageFuture<Option<Out>>, SlotLease), Option<WakeGate>> {
    let slot = self.slots.get_mut(index).ok_or(None)?;
    let future = slot.future.take().ok_or_else(|| Some(slot.gate.clone()))?;
    Ok((
      future,
      SlotLease { index, generation: slot.tenancy.generation(), waker: slot.waker.clone(), gate: slot.gate.clone() },
    ))
  }

  /// Stores `future` until its next wake. One whose element has left the slot comes back, for the
  /// caller to drop outside the lock.
  fn store_running(&mut self, lease: &SlotLease, future: StageFuture<Option<Out>>) -> Option<StageFuture<Option<Out>>> {
    match self.active_mut(lease.index, lease.generation) {
      | Some(slot) => slot.future.replace(future),
      | None => Some(future),
    }
  }

  /// Frees the slot of `lease` and counts its `result`.
  fn complete(&mut self, lease: &SlotLease, result: Outcome<Out>, out_available: bool) -> Completion<Out> {
    let Some(slot) = self.active_mut(lease.index, lease.generation) else {
      return Completion::Stale(result);
    };
    slot.tenancy = slot.tenancy.vacate();
    self.free_slots.push(lease.index);
    self.in_flight -= 1;
    match result {
      | Ok(Some(element)) if !out_available => {
        self.buffer.push_back(element);
        Completion::Buffered
      },
      | Ok(Some(element)) => {
        self.budget = self.budget.release();
        Completion::Emit(element)
      },
      | Ok(None) => {
        self.budget = self.budget.release();
        Completion::Skipped { todo_is_zero: self.budget.held() == 0 }
      },
      | Err(error) => {
        self.budget = self.budget.release();
        Completion::Failed { error, todo_is_zero: self.budget.held() == 0 }
      },
    }
  }
}

struct UnorderedCore<Out> {
  state: Arc<LockCell<UnorderedState<Out>>>,
  decider: SupervisionDecider,
  failure_log: FailureLog,
}

impl<Out: Send + 'static> UnorderedCore<Out> {
  fn todo_is_zero(&self) -> bool {
    self.state.with(|state| state.budget.held() == 0)
  }

  fn try_pull_with_room(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let has_room = self.state.with(|state| state.budget.has_room());
    Self::try_pull_if(cx, has_room)
  }

  fn try_pull_if(cx: &mut StageContext<'_>, has_room: bool) -> Result<(), StreamError> {
    if has_room && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)
    } else {
      Ok(())
    }
  }

  fn try_pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Self::try_pull_if(cx, true)
  }

  fn complete_or_pull(cx: &mut StageContext<'_>, todo_is_zero: bool) -> Result<(), StreamError> {
    if cx.is_closed_in(IN) && todo_is_zero {
      cx.complete_stage();
      Ok(())
    } else {
      Self::try_pull(cx)
    }
  }

  /// The future of `lease` completed with `result` (`futureCompleted`, `Ops.scala:1554-1575`).
  fn complete_slot(
    &self,
    cx: &mut StageContext<'_>,
    lease: &SlotLease,
    result: Outcome<Out>,
  ) -> Result<(), StreamError> {
    let out_available = cx.is_available_out(OUT);
    match self.state.with(|state| state.complete(lease, result, out_available)) {
      | Completion::Stale(result) => {
        drop(result);
        Ok(())
      },
      | Completion::Buffered => Ok(()),
      | Completion::Skipped { todo_is_zero } => Self::complete_or_pull(cx, todo_is_zero),
      | Completion::Emit(element) => {
        Self::try_pull(cx)?;
        cx.push(OUT, element).map_err(protocol_failure)?;
        if cx.is_closed_in(IN) && self.todo_is_zero() {
          cx.complete_stage();
        }
        Ok(())
      },
      | Completion::Failed { error, todo_is_zero } => {
        let (directive, error) = self.decider.judge(error)?;
        if directive == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.failure_log.resumed(&error);
        release(error);
        Self::complete_or_pull(cx, todo_is_zero)
      },
    }
  }

  /// The future in slot `index` woke the stage: poll it again.
  ///
  /// A waker outlives its future, so the wake can come from an earlier element of the slot. Then
  /// the slot is free, or the poll is one too many for the running future.
  fn on_future_wake(&self, cx: &mut StageContext<'_>, index: usize) -> Result<(), StreamError> {
    let (mut future, lease) = match self.state.with(|state| state.take_running(index)) {
      | Ok(running) => running,
      | Err(gate) => {
        if let Some(gate) = gate {
          gate.reopen();
        }
        return Ok(());
      },
    };
    lease.gate.reopen();
    match poll_user(&mut future, &lease.waker) {
      | Poll::Pending => {
        let left_over = self.state.with(|state| state.store_running(&lease, future));
        drop(left_over);
        Ok(())
      },
      | Poll::Ready(result) => {
        release(future);
        self.complete_slot(cx, &lease, result)
      },
    }
  }
}

/// What `on_push` does after it started a future.
enum StartNext {
  /// The future runs, and the stage has room for another element or not.
  Pull { has_room: bool },
  /// The element moved on, so the room has to be read again.
  NeedPullCheck,
}

struct UnorderedIn<In, Out> {
  f: MapAsyncFn<In, Out>,
  core: Arc<UnorderedCore<Out>>,
  callback: AsyncCallback<usize>,
}

impl<In: Send + 'static, Out: Send + 'static> UnorderedIn<In, Out> {
  /// Takes a slot. Only a stage with more futures in flight than ever before makes a waker.
  fn acquire_slot(&self) -> SlotLease {
    match self.core.state.with(UnorderedState::acquire_free) {
      | Ok(lease) => lease,
      | Err(index) => {
        let (waker, gate) = self.callback.waker(index);
        let lease = self.core.state.with(|state| state.push_new_slot(waker, gate));
        debug_assert_eq!(lease.index, index, "only `start` adds slots");
        lease
      },
    }
  }

  fn start(
    &mut self,
    cx: &mut StageContext<'_>,
    mut future: StageFuture<Option<Out>>,
  ) -> Result<StartNext, StreamError> {
    let lease = self.acquire_slot();
    // A wake for an earlier element of the slot may have closed the gate.
    lease.gate.reopen();
    match poll_user(&mut future, &lease.waker) {
      | Poll::Pending => {
        let (left_over, has_room) =
          self.core.state.with(|state| (state.store_running(&lease, future), state.budget.has_room()));
        drop(left_over);
        Ok(StartNext::Pull { has_room })
      },
      | Poll::Ready(result) => {
        release(future);
        self.core.complete_slot(cx, &lease, result)?;
        Ok(StartNext::NeedPullCheck)
      },
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for UnorderedIn<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    match (self.f)(element) {
      | Ok(future) => {
        if let StartNext::Pull { has_room } = self.start(cx, future)? {
          return UnorderedCore::<Out>::try_pull_if(cx, has_room);
        }
      },
      | Err(error) => {
        let (directive, error) = self.core.decider.judge(error)?;
        if directive == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.core.failure_log.resumed(&error);
        release(error);
      },
    }
    self.core.try_pull_with_room(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.core.todo_is_zero() {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct UnorderedOut<Out> {
  core: Arc<UnorderedCore<Out>>,
}

impl<Out: Send + 'static> OutHandler for UnorderedOut<Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let waiting = self.core.state.with(|state| {
      let element = state.buffer.pop_front();
      if element.is_some() {
        state.budget = state.budget.release();
      }
      element
    });
    if let Some(element) = waiting {
      cx.push(OUT, element).map_err(protocol_failure)?;
    }
    if cx.is_closed_in(IN) && self.core.todo_is_zero() {
      cx.complete_stage();
      Ok(())
    } else {
      self.core.try_pull_with_room(cx)
    }
  }
}

/// Maps each element to a future and emits the results as they complete
/// (`Flow.mapAsyncUnordered(parallelism)(f)`).
///
/// "As they complete" is the order in which the stage observes each future ready
/// (`Poll::Ready`) when its wake is delivered, as the original emits in the order its
/// `onComplete` callbacks run; it is not the time a future completed elsewhere.
///
/// At most `parallelism` elements are held, running or waiting for demand. A failed future is
/// supervised: `Stop` fails the stage, `Resume` and `Restart` drop the element.
pub struct MapAsyncUnorderedStage<In, Out> {
  parallelism: MapAsyncParallelism,
  f: MapAsyncFn<In, Out>,
  decider: SupervisionDecider,
  failure_log: FailureLog,
}

impl<In, Out> Clone for MapAsyncUnorderedStage<In, Out> {
  fn clone(&self) -> Self {
    Self {
      parallelism: self.parallelism,
      f: self.f.clone(),
      decider: self.decider.clone(),
      failure_log: self.failure_log.clone(),
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> MapAsyncUnorderedStage<In, Out> {
  /// Creates the reusable stage of `f` with `parallelism`.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`Ops.scala:1505`).
  pub fn new<Fut>(
    parallelism: i32,
    f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
  ) -> Result<Self, StreamError>
  where
    Fut: Future<Output = Result<Out, StreamError>> + Send + 'static,
  {
    Self::new_optional(parallelism, move |element| f(element).map(SomeFuture))
  }

  /// Creates the reusable stage of `f`, whose future may complete with `None`, with `parallelism`.
  ///
  /// `None` stands for Pekko's `null` element: the stage drops it and goes on, as the original
  /// does for a future completed with `null`.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`Ops.scala:1505`).
  pub fn new_optional<Fut>(
    parallelism: i32,
    f: impl Fn(In) -> Result<Fut, StreamError> + Send + Sync + 'static,
  ) -> Result<Self, StreamError>
  where
    Fut: Future<Output = Result<Option<Out>, StreamError>> + Send + 'static,
  {
    let parallelism = MapAsyncParallelism::validate(parallelism)?;
    let boxed: BoxedMapAsyncFn<In, Out> =
      Box::new(move |element| call_user(|| f(element)).map(|future| Box::pin(future) as StageFuture<Option<Out>>));
    Ok(Self {
      parallelism,
      f: Arc::from(boxed),
      decider: SupervisionDecider::stopping(),
      failure_log: FailureLog::new("MapAsyncUnordered"),
    })
  }

  /// Sets the supervision decider (`SupervisionStrategy` attribute).
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = decider;
    self
  }

  /// Logs the failures the decider resumes with `log` (`StageLogging`).
  #[must_use]
  pub fn with_logger(mut self, log: LogPublisher) -> Self {
    self.failure_log.set_logger(log);
    self
  }

  /// Sets the level of the log of a resumed failure (`Attributes.logLevels(onFailure = level)`);
  /// [`LogLevel::Off`] logs nothing. The default is `Error`
  /// (`pekko.stream.materializer.stage-errors-default-log-level`).
  #[must_use]
  pub fn with_failure_log_level(mut self, level: LogLevel) -> Self {
    self.failure_log.set_level(level);
    self
  }

  /// Builds fresh stage logic wired to `in_conn` and `out_conn` together with a per-run
  /// [`MapAsyncUnorderedStatus`] observer (`createLogic`); the futures complete through the stage's
  /// async callback.
  #[must_use]
  pub fn build_stage_logic(&self, in_conn: usize, out_conn: usize) -> (StageLogic, MapAsyncUnorderedStatus) {
    self.build_stage_logic_with(in_conn, out_conn, self.decider.clone(), self.failure_log.clone())
  }

  fn build_stage_logic_with(
    &self,
    in_conn: usize,
    out_conn: usize,
    decider: SupervisionDecider,
    failure_log: FailureLog,
  ) -> (StageLogic, MapAsyncUnorderedStatus) {
    let core = self.core(decider, failure_log);
    let status = MapAsyncUnorderedStatus::new();
    let view = Arc::downgrade(&core.state);
    status
      .attach(move || view.upgrade().map_or((0, 0), |state| state.with(|state| (state.in_flight, state.buffer.len()))));
    (self.wire(core, in_conn, out_conn), status)
  }

  /// The state of one run.
  fn core(&self, decider: SupervisionDecider, failure_log: FailureLog) -> Arc<UnorderedCore<Out>> {
    let state = Arc::new(LockCell::new(UnorderedState::new(self.parallelism)));
    Arc::new(UnorderedCore { state, decider, failure_log })
  }

  /// The logic whose handlers and callback share `core`.
  fn wire(&self, core: Arc<UnorderedCore<Out>>, in_conn: usize, out_conn: usize) -> StageLogic {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("MapAsyncUnordered");
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, slot: usize| callback_core.on_future_wake(cx, slot));
    logic.set_in_handler(IN.index(), Box::new(UnorderedIn { f: self.f.clone(), core: core.clone(), callback }));
    logic.set_out_handler(OUT.index(), Box::new(UnorderedOut { core }));
    logic
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for MapAsyncUnorderedStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for MapAsyncUnorderedStage<In, Out> {
  type Mat = MapAsyncUnorderedStatus;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx
      .inherited()
      .get::<SupervisionStrategyAttribute>()
      .map_or_else(|| self.decider.clone(), |attr| attr.decider().clone());
    let failure_log = self.failure_log.resolve(cx);
    let (mut logic, status) = self.build_stage_logic_with(in_conn, out_conn, decider, failure_log);
    logic.set_attributes(cx.inherited());
    Ok((logic, status))
  }
}
