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

//! Ordered `mapAsync` (`MapAsync`, `Ops.scala:1349-1490`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::{future::Future, task::Poll};

use fraktor_stream_kernel_domain::{
  async_slots::{DirectiveCache, HeadSlot, InFlightBudget, MapAsyncParallelism, OrderedEmitDecision},
  supervision::SupervisionDirective,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};

use super::{MapAsyncHolder, MapAsyncStatus};
use crate::{
  async_map::{call_user, poll_user, FailureLog, StageFuture},
  async_time::protocol_failure,
  kernel::{
    attributes::SupervisionStrategyAttribute,
    error::StreamError,
    operators::{FlowStage, TypedFlowStage},
    shape::{InletId, OutletId},
    stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
    sync::{Arc, LockCell},
  },
};

type BoxedMapAsyncFn<In, Out> = Box<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;
type MapAsyncFn<In, Out> = Arc<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct OrderedBuffer<Out> {
  holders: VecDeque<MapAsyncHolder<Out>>,
  budget: InFlightBudget,
  next_id: u64,
}

impl<Out> OrderedBuffer<Out> {
  fn holder_mut(&mut self, id: u64) -> Option<&mut MapAsyncHolder<Out>> {
    // Holders are queued in the order of their ids.
    let index = self.holders.binary_search_by_key(&id, |holder| holder.id).ok()?;
    self.holders.get_mut(index)
  }

  fn head(&self) -> HeadSlot {
    self.holders.front().map_or(HeadSlot::Empty, MapAsyncHolder::slot)
  }

  fn dequeue(&mut self) -> Option<MapAsyncHolder<Out>> {
    let holder = self.holders.pop_front();
    if holder.is_some() {
      self.budget = self.budget.release();
    }
    holder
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
  /// (`supervisionDirectiveFor`), and returns the cache with the directive to act on.
  fn decide_cached(&self, cache: DirectiveCache, error: &StreamError) -> (DirectiveCache, SupervisionDirective) {
    let fresh = if cache.needs_evaluation() { self.decider.decide(error) } else { SupervisionDirective::Stop };
    cache.resolve(fresh)
  }

  /// The directive of the holder `id` for `error`: the decider runs at most once per element.
  fn directive_for(&self, id: u64, error: &StreamError) -> SupervisionDirective {
    let cache = self.buffer.with(|buffer| buffer.holder_mut(id).map(|holder| holder.directive)).unwrap_or_default();
    let (cache, directive) = self.decide_cached(cache, error);
    self.buffer.with(|buffer| {
      if let Some(holder) = buffer.holder_mut(id) {
        holder.directive = cache;
      }
    });
    directive
  }

  fn pull_if_needed(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (empty, has_room) = self.buffer.with(|buffer| (buffer.holders.is_empty(), buffer.budget.has_room()));
    if cx.is_closed_in(IN) && empty {
      cx.complete_stage();
      Ok(())
    } else if has_room && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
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
          let holder = self.buffer.with(OrderedBuffer::dequeue);
          if let Some(MapAsyncHolder { result: Some(Ok(Some(element))), .. }) = holder {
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
          let Some(holder) = self.buffer.with(OrderedBuffer::dequeue) else {
            return Ok(());
          };
          let MapAsyncHolder { result: Some(Err(error)), directive, .. } = holder else {
            continue;
          };
          if self.decide_cached(directive, &error).1 == SupervisionDirective::Stop {
            cx.fail_stage(error);
            return Ok(());
          }
          self.failure_log.resumed(&error);
        },
      }
    }
  }

  /// The future of holder `id` woke the stage: poll it again and act on its outcome
  /// (`futureCB`, `Ops.scala:1393-1401`).
  fn on_future_wake(&self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    let taken = self.buffer.with(|buffer| {
      buffer
        .holder_mut(id)
        .and_then(|holder| holder.future.take().map(|future| (future, holder.waker.clone(), holder.gate.clone())))
    });
    let Some((mut future, waker, gate)) = taken else {
      return Ok(());
    };
    gate.reopen();
    let outcome = poll_user(&mut future, &waker);
    let result = match outcome {
      | Poll::Pending => {
        let mut pending = Some(future);
        self.buffer.with(|buffer| {
          if let Some(holder) = buffer.holder_mut(id) {
            holder.future = pending.take();
          }
        });
        drop(pending);
        return Ok(());
      },
      | Poll::Ready(result) => {
        drop(future);
        result
      },
    };
    let failure = result.as_ref().err().cloned();
    let mut ready = Some(result);
    self.buffer.with(|buffer| {
      if let Some(holder) = buffer.holder_mut(id) {
        holder.result = ready.take();
      }
    });
    drop(ready);
    if let Some(error) = failure {
      if self.directive_for(id, &error) == SupervisionDirective::Stop {
        cx.fail_stage(error);
        return Ok(());
      }
    }
    self.push_next_if_possible(cx)
  }
}

struct MapAsyncIn<In, Out> {
  f: MapAsyncFn<In, Out>,
  core: Arc<OrderedCore<Out>>,
  callback: AsyncCallback<u64>,
}

impl<In: Send + 'static, Out: Send + 'static> MapAsyncIn<In, Out> {
  fn start(&mut self, cx: &mut StageContext<'_>, mut future: StageFuture<Option<Out>>) -> Result<(), StreamError> {
    let id = self.core.buffer.with(|buffer| {
      buffer.next_id += 1;
      buffer.next_id
    });
    let (waker, gate) = self.callback.waker(id);
    let outcome = poll_user(&mut future, &waker);
    let (future, result) = match outcome {
      | Poll::Pending => (Some(future), None),
      | Poll::Ready(Ok(Some(element))) => {
        let direct = self.core.buffer.with(|buffer| buffer.holders.is_empty()) && cx.is_available_out(OUT);
        if direct {
          // Already completed, nothing ahead of it and downstream waiting: push it through.
          return cx.push(OUT, element).map_err(protocol_failure);
        }
        (None, Some(Ok(Some(element))))
      },
      | Poll::Ready(Ok(None)) => (None, Some(Ok(None))),
      | Poll::Ready(Err(error)) => (None, Some(Err(error))),
    };
    let failure = result.as_ref().and_then(|result| result.as_ref().err().cloned());
    let completed = result.is_some();
    let mut holder = Some(MapAsyncHolder { id, future, waker, gate, result, directive: DirectiveCache::new() });
    self.core.buffer.with(|buffer| {
      if let (Some(budget), Some(holder)) = (buffer.budget.take(), holder.take()) {
        buffer.budget = budget;
        buffer.holders.push_back(holder);
      }
    });
    drop(holder);
    if let Some(error) = failure {
      if self.core.directive_for(id, &error) == SupervisionDirective::Stop {
        cx.fail_stage(error);
        return Ok(());
      }
    }
    if completed {
      self.core.push_next_if_possible(cx)
    } else {
      Ok(())
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for MapAsyncIn<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    match (self.f)(element) {
      | Ok(future) => self.start(cx, future)?,
      | Err(error) => {
        // Only a failure of `f` itself; a failed future is supervised through its holder.
        if self.core.decider.decide(&error) == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.core.failure_log.resumed(&error);
      },
    }
    self.core.pull_if_needed(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.core.buffer.with(|buffer| buffer.holders.is_empty()) {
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
    Self::new_optional(parallelism, move |element| f(element).map(|future| async move { future.await.map(Some) }))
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
    let buffer = Arc::new(LockCell::new(OrderedBuffer {
      holders: VecDeque::new(),
      budget: InFlightBudget::new(self.parallelism),
      next_id: 0,
    }));
    let status = MapAsyncStatus::new();
    let view = Arc::downgrade(&buffer);
    status.attach(move || {
      view
        .upgrade()
        .map_or_else(Vec::new, |buffer| buffer.with(|buffer| buffer.holders.iter().map(MapAsyncHolder::slot).collect()))
    });
    let core = Arc::new(OrderedCore { buffer, decider, failure_log });
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("MapAsync");
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, id: u64| callback_core.on_future_wake(cx, id));
    logic.set_in_handler(IN.index(), Box::new(MapAsyncIn { f: self.f.clone(), core: core.clone(), callback }));
    logic.set_out_handler(OUT.index(), Box::new(MapAsyncOut { core }));
    (logic, status)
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
