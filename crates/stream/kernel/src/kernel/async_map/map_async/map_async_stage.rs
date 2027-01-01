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

//! Ordered `mapAsync` (`MapAsync`, `Ops.scala:1355-1498`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fraktor_stream_domain::{
  async_slots::{DirectiveCache, HeadSlot, InFlightBudget, MapAsyncParallelism, OrderedEmitDecision},
  supervision::SupervisionDirective,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};

use super::{MapAsyncHolder, MapAsyncStatus};
use crate::kernel::{
  async_map::{call_user, poll_user, FailureLog, StageFuture},
  async_time::protocol_failure,
  attributes::SupervisionStrategyAttribute,
  buffer::{release, release_each},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "map_async_stage_test.rs"]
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

/// What the first poll left of an element that takes its place in the buffer.
enum Started<Out> {
  Running(StageFuture<Option<Out>>),
  Completed(Outcome<Out>),
}

/// Whether the buffer is empty, and whether it has room for another element.
#[derive(Clone, Copy)]
struct BufferRoom {
  empty: bool,
  has_room: bool,
}

/// What to do once the outcome of a woken future is stored.
enum WakeAction<Out> {
  Wait,
  Pull(BufferRoom),
  Emit(Out),
  PushNext,
}

/// The elements in the order they arrived, in slots that are used again.
///
/// Every slot is in `free_slots`, in `order`, or leased to the element that `start` is polling for
/// the first time. `order` is as long as `budget` says.
struct OrderedBuffer<Out> {
  slots: Vec<MapAsyncHolder<Out>>,
  order: VecDeque<usize>,
  free_slots: Vec<usize>,
  budget: InFlightBudget,
}

impl<Out> Drop for OrderedBuffer<Out> {
  fn drop(&mut self) {
    release_each(self.slots.drain(..));
  }
}

impl<Out> OrderedBuffer<Out> {
  fn new(parallelism: MapAsyncParallelism) -> Self {
    let cap = usize::try_from(parallelism.get()).map_or(INITIAL_POOL_CAP, |wanted| wanted.min(INITIAL_POOL_CAP));
    Self {
      slots: Vec::with_capacity(cap),
      order: VecDeque::with_capacity(cap),
      free_slots: Vec::with_capacity(cap),
      budget: InFlightBudget::new(parallelism),
    }
  }

  /// Leases a free slot to a new element, or returns the index of the slot to make.
  fn acquire_free(&mut self) -> Result<SlotLease, usize> {
    let index = self.free_slots.pop().ok_or(self.slots.len())?;
    let slot = self.slots.get_mut(index).ok_or(index)?;
    slot.tenancy = slot.tenancy.lease();
    slot.directive = DirectiveCache::new();
    Ok(SlotLease { index, generation: slot.tenancy.generation(), waker: slot.waker.clone(), gate: slot.gate.clone() })
  }

  /// Adds the slot of `waker` and `gate`, leased to its first element.
  fn push_new_slot(&mut self, waker: Waker, gate: WakeGate) -> SlotLease {
    let index = self.slots.len();
    let mut slot = MapAsyncHolder::empty(waker.clone(), gate.clone());
    slot.tenancy = slot.tenancy.lease();
    let generation = slot.tenancy.generation();
    self.slots.push(slot);
    SlotLease { index, generation, waker, gate }
  }

  /// Takes back the leased slot of an element that does not enter the buffer.
  fn release_reserved(&mut self, index: usize) {
    self.free_slots.push(index);
  }

  /// Enqueues the element of the leased slot `index`. A full buffer gives `started` back, for the
  /// caller to drop outside the lock.
  fn commit_active(&mut self, index: usize, started: Started<Out>) -> Result<BufferRoom, Started<Out>> {
    let (Some(budget), Some(slot)) = (self.budget.take(), self.slots.get_mut(index)) else {
      self.release_reserved(index);
      return Err(started);
    };
    match started {
      | Started::Running(future) => slot.future = Some(future),
      | Started::Completed(result) => slot.result = Some(result),
    }
    slot.tenancy = slot.tenancy.occupy();
    self.budget = budget;
    self.order.push_back(index);
    Ok(self.room())
  }

  /// The slot `index` as long as it holds the element of `generation`.
  fn active_mut(&mut self, index: usize, generation: u64) -> Option<&mut MapAsyncHolder<Out>> {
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

  fn room(&self) -> BufferRoom {
    BufferRoom { empty: self.order.is_empty(), has_room: self.budget.has_room() }
  }

  fn head(&self) -> HeadSlot {
    self.order.front().and_then(|index| self.slots.get(*index)).map_or(HeadSlot::Empty, MapAsyncHolder::slot)
  }

  /// The state of each element, oldest first.
  fn status_slots(&self) -> Vec<HeadSlot> {
    self.order.iter().filter_map(|index| self.slots.get(*index)).map(MapAsyncHolder::slot).collect()
  }

  /// Takes the head's outcome with its cached directive, and frees the slot.
  fn dequeue(&mut self) -> Option<(Option<Outcome<Out>>, DirectiveCache)> {
    let index = self.order.pop_front()?;
    self.budget = self.budget.release();
    let slot = self.slots.get_mut(index)?;
    slot.tenancy = slot.tenancy.vacate();
    self.free_slots.push(index);
    Some((slot.result.take(), slot.directive))
  }

  /// Stores the success of a woken future and takes the head if it can be pushed at once. A
  /// `result` whose element has left the slot comes back, for the caller to drop outside the lock.
  fn complete(
    &mut self,
    lease: &SlotLease,
    result: Outcome<Out>,
    out_available: bool,
  ) -> (Option<Outcome<Out>>, WakeAction<Out>) {
    let mut result = Some(result);
    if let Some(slot) = self.active_mut(lease.index, lease.generation) {
      slot.result = result.take();
    }
    let action = match OrderedEmitDecision::decide(self.head(), out_available) {
      | OrderedEmitDecision::Wait => WakeAction::Wait,
      | OrderedEmitDecision::PullIfNeeded => WakeAction::Pull(self.room()),
      | OrderedEmitDecision::Emit if self.head_has_element() => match self.dequeue() {
        | Some((Some(Ok(Some(element))), _)) => WakeAction::Emit(element),
        | _ => WakeAction::PushNext,
      },
      | OrderedEmitDecision::Emit | OrderedEmitDecision::Supervise => WakeAction::PushNext,
    };
    (result, action)
  }

  /// Whether the head completed with an element, not with `null` or a failure.
  fn head_has_element(&self) -> bool {
    let head = self.order.front().and_then(|index| self.slots.get(*index));
    head.is_some_and(|slot| matches!(slot.result, Some(Ok(Some(_)))))
  }
}

/// The logic shared by the inlet, the outlet and the future callback of one stage.
struct OrderedCore<Out> {
  buffer: Arc<LockCell<OrderedBuffer<Out>>>,
  decider: SupervisionDecider,
  failure_log: FailureLog,
}

impl<Out: Send + 'static> OrderedCore<Out> {
  /// Asks the decider about `error` unless `cache` already holds its answer
  /// (`supervisionDirectiveFor`), and returns the cache with the directive to act on and the error.
  fn decide_cached(
    &self,
    cache: DirectiveCache,
    error: StreamError,
  ) -> Result<(DirectiveCache, SupervisionDirective, StreamError), StreamError> {
    let (fresh, error) =
      if cache.needs_evaluation() { self.decider.judge(error)? } else { (SupervisionDirective::Stop, error) };
    let (cache, directive) = cache.resolve(fresh);
    Ok((cache, directive, error))
  }

  /// The ruling on the `error` of the element of `lease`: the decider runs at most once per element.
  fn ruling_for(&self, lease: &SlotLease, error: StreamError) -> Result<SupervisionRuling, StreamError> {
    let SlotLease { index, generation, .. } = *lease;
    let cache =
      self.buffer.with(|buffer| buffer.active_mut(index, generation).map(|slot| slot.directive)).unwrap_or_default();
    let (cache, directive, error) = self.decide_cached(cache, error)?;
    self.buffer.with(|buffer| {
      if let Some(slot) = buffer.active_mut(index, generation) {
        slot.directive = cache;
      }
    });
    Ok(SupervisionRuling::of(directive, error))
  }

  fn pull_if_needed(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let room = self.buffer.with(|buffer| buffer.room());
    Self::pull_if_room(cx, room)
  }

  fn pull_if_room(cx: &mut StageContext<'_>, room: BufferRoom) -> Result<(), StreamError> {
    if cx.is_closed_in(IN) && room.empty {
      cx.complete_stage();
      Ok(())
    } else if room.has_room && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)
    } else {
      Ok(())
    }
  }

  /// Emits the head while it is ready and downstream pulled (`pushNextIfPossible`).
  fn push_next_if_possible(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    loop {
      let head = self.buffer.with(|buffer| buffer.head());
      match OrderedEmitDecision::decide(head, cx.is_available_out(OUT)) {
        | OrderedEmitDecision::PullIfNeeded => return self.pull_if_needed(cx),
        | OrderedEmitDecision::Wait => return Ok(()),
        | OrderedEmitDecision::Emit => {
          let head = self.buffer.with(OrderedBuffer::dequeue);
          if let Some((Some(Ok(Some(element))), _)) = head {
            cx.push(OUT, element).map_err(protocol_failure)?;
            return self.pull_if_needed(cx);
          }
          // A `null` element is skipped: pull if needed and try the next one.
          self.pull_if_needed(cx)?;
          if cx.is_closed_out(OUT) {
            return Ok(());
          }
        },
        | OrderedEmitDecision::Supervise => {
          let Some((result, directive)) = self.buffer.with(OrderedBuffer::dequeue) else {
            return Ok(());
          };
          let Some(Err(error)) = result else {
            continue;
          };
          let (_, directive, error) = self.decide_cached(directive, error)?;
          if directive == SupervisionDirective::Stop {
            cx.fail_stage(error);
            return Ok(());
          }
          self.failure_log.resumed(&error);
          release(error);
        },
      }
    }
  }

  /// The future in slot `index` woke the stage: poll it again and act on its outcome
  /// (`futureCB`, `Ops.scala:1400-1409`).
  ///
  /// A waker outlives its future, so the wake can come from an earlier element of the slot. Then
  /// the slot is free or has its outcome, or the poll is one too many for the running future.
  fn on_future_wake(&self, cx: &mut StageContext<'_>, index: usize) -> Result<(), StreamError> {
    let (mut future, lease) = match self.buffer.with(|buffer| buffer.take_running(index)) {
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
        let mut pending = Some(future);
        self.buffer.with(|buffer| {
          if let Some(slot) = buffer.active_mut(lease.index, lease.generation) {
            slot.future = pending.take();
          }
        });
        drop(pending);
        Ok(())
      },
      | Poll::Ready(result) => {
        release(future);
        self.on_completed(cx, &lease, result)
      },
    }
  }

  /// The future of `lease` completed with `result` after a wake.
  fn on_completed(
    &self,
    cx: &mut StageContext<'_>,
    lease: &SlotLease,
    result: Outcome<Out>,
  ) -> Result<(), StreamError> {
    if let Err(error) = result {
      let mut failure = Some(Err(error.clone()));
      self.buffer.with(|buffer| {
        if let Some(slot) = buffer.active_mut(lease.index, lease.generation) {
          slot.result = failure.take();
        }
      });
      drop(failure);
      if let SupervisionRuling::Fail(error) = self.ruling_for(lease, error)? {
        cx.fail_stage(error);
        return Ok(());
      }
      return self.push_next_if_possible(cx);
    }
    let out_available = cx.is_available_out(OUT);
    let (left_over, action) = self.buffer.with(|buffer| buffer.complete(lease, result, out_available));
    drop(left_over);
    match action {
      | WakeAction::Wait => Ok(()),
      | WakeAction::Pull(room) => Self::pull_if_room(cx, room),
      | WakeAction::Emit(element) => {
        cx.push(OUT, element).map_err(protocol_failure)?;
        self.pull_if_needed(cx)
      },
      | WakeAction::PushNext => self.push_next_if_possible(cx),
    }
  }
}

/// What `on_push` does after it started a future.
enum StartNext {
  /// The element waits in the buffer, which has this room.
  Pull(BufferRoom),
  /// The element moved on, so the room has to be read again.
  NeedPullCheck,
  /// The failure of the element stopped the stage.
  Stopped,
}

/// Where an element went whose future was already completed.
enum AlreadyCompleted<Out> {
  Direct(Out),
  /// With what a full buffer refused.
  Buffered(Option<Started<Out>>),
}

struct MapAsyncIn<In, Out> {
  f: MapAsyncFn<In, Out>,
  core: Arc<OrderedCore<Out>>,
  callback: AsyncCallback<usize>,
}

impl<In: Send + 'static, Out: Send + 'static> MapAsyncIn<In, Out> {
  /// Leases a slot. Only a stage with more elements in flight than ever before makes a waker.
  fn acquire_slot(&self) -> SlotLease {
    match self.core.buffer.with(OrderedBuffer::acquire_free) {
      | Ok(lease) => lease,
      | Err(index) => {
        let (waker, gate) = self.callback.waker(index);
        let lease = self.core.buffer.with(|buffer| buffer.push_new_slot(waker, gate));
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
        let committed = self.core.buffer.with(|buffer| buffer.commit_active(lease.index, Started::Running(future)));
        match committed {
          | Ok(room) => Ok(StartNext::Pull(room)),
          | Err(refused) => {
            drop(refused);
            Ok(StartNext::NeedPullCheck)
          },
        }
      },
      | Poll::Ready(result) => {
        release(future);
        self.start_completed(cx, &lease, result)
      },
    }
  }

  /// The future was already completed when the element arrived (`Ops.scala:1429-1442`).
  fn start_completed(
    &self,
    cx: &mut StageContext<'_>,
    lease: &SlotLease,
    result: Outcome<Out>,
  ) -> Result<StartNext, StreamError> {
    let failure = result.as_ref().err().cloned();
    let out_available = cx.is_available_out(OUT);
    let went = self.core.buffer.with(|buffer| match result {
      | Ok(Some(element)) if out_available && buffer.order.is_empty() => {
        buffer.release_reserved(lease.index);
        AlreadyCompleted::Direct(element)
      },
      | result => AlreadyCompleted::Buffered(buffer.commit_active(lease.index, Started::Completed(result)).err()),
    });
    match went {
      | AlreadyCompleted::Direct(element) => {
        // Nothing ahead of it and downstream waiting: push it through.
        cx.push(OUT, element).map_err(protocol_failure)?;
        return Ok(StartNext::NeedPullCheck);
      },
      | AlreadyCompleted::Buffered(refused) => drop(refused),
    }
    if let Some(error) = failure {
      if let SupervisionRuling::Fail(error) = self.core.ruling_for(lease, error)? {
        cx.fail_stage(error);
        return Ok(StartNext::Stopped);
      }
    }
    self.core.push_next_if_possible(cx)?;
    Ok(StartNext::NeedPullCheck)
  }
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for MapAsyncIn<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    match (self.f)(element) {
      | Ok(future) => match self.start(cx, future)? {
        | StartNext::Pull(room) => return OrderedCore::<Out>::pull_if_room(cx, room),
        | StartNext::NeedPullCheck => {},
        | StartNext::Stopped => return Ok(()),
      },
      | Err(error) => {
        // Only a failure of `f` itself; a failed future is supervised through its holder.
        let (directive, error) = self.core.decider.judge(error)?;
        if directive == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.core.failure_log.resumed(&error);
        release(error);
      },
    }
    self.core.pull_if_needed(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.core.buffer.with(|buffer| buffer.order.is_empty()) {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct MapAsyncOut<Out> {
  core: Arc<OrderedCore<Out>>,
}

impl<Out: Send + 'static> OutHandler for MapAsyncOut<Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.push_next_if_possible(cx)
  }
}

/// Maps each element to a future and emits the results in the order of the elements
/// (`Flow.mapAsync(parallelism)(f)`).
///
/// At most `parallelism` elements are held; a completed result waits until every earlier
/// element was emitted. A failed future is supervised: `Stop` fails the stage as soon as the
/// failure is known, `Resume` and `Restart` drop the element. The decider runs at most once per
/// element.
pub struct MapAsyncStage<In, Out> {
  parallelism: MapAsyncParallelism,
  f: MapAsyncFn<In, Out>,
  decider: SupervisionDecider,
  failure_log: FailureLog,
}

impl<In, Out> Clone for MapAsyncStage<In, Out> {
  fn clone(&self) -> Self {
    Self {
      parallelism: self.parallelism,
      f: self.f.clone(),
      decider: self.decider.clone(),
      failure_log: self.failure_log.clone(),
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> MapAsyncStage<In, Out> {
  /// Creates the reusable stage of `f` with `parallelism`.
  ///
  /// # Errors
  ///
  /// Returns [`IllegalArgumentError`](crate::kernel::io::IllegalArgumentError) when `parallelism < 1`
  /// (`Ops.scala:1357`).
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
  /// (`Ops.scala:1357`).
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
      failure_log: FailureLog::new("MapAsync"),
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
  /// [`MapAsyncStatus`] observer (`createLogic`); the futures complete through the stage's async
  /// callback.
  #[must_use]
  pub fn build_stage_logic(&self, in_conn: usize, out_conn: usize) -> (StageLogic, MapAsyncStatus) {
    self.build_stage_logic_with(in_conn, out_conn, self.decider.clone(), self.failure_log.clone())
  }

  fn build_stage_logic_with(
    &self,
    in_conn: usize,
    out_conn: usize,
    decider: SupervisionDecider,
    failure_log: FailureLog,
  ) -> (StageLogic, MapAsyncStatus) {
    let core = self.core(decider, failure_log);
    let status = MapAsyncStatus::new();
    let view = Arc::downgrade(&core.buffer);
    status.attach(move || view.upgrade().map_or_else(Vec::new, |buffer| buffer.with(|buffer| buffer.status_slots())));
    (self.wire(core, in_conn, out_conn), status)
  }

  /// The state of one run.
  fn core(&self, decider: SupervisionDecider, failure_log: FailureLog) -> Arc<OrderedCore<Out>> {
    let buffer = Arc::new(LockCell::new(OrderedBuffer::new(self.parallelism)));
    Arc::new(OrderedCore { buffer, decider, failure_log })
  }

  /// The logic whose handlers and callback share `core`.
  fn wire(&self, core: Arc<OrderedCore<Out>>, in_conn: usize, out_conn: usize) -> StageLogic {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("MapAsync");
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, slot: usize| callback_core.on_future_wake(cx, slot));
    logic.set_in_handler(IN.index(), Box::new(MapAsyncIn { f: self.f.clone(), core: core.clone(), callback }));
    logic.set_out_handler(OUT.index(), Box::new(MapAsyncOut { core }));
    logic
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for MapAsyncStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for MapAsyncStage<In, Out> {
  type Mat = MapAsyncStatus;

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
