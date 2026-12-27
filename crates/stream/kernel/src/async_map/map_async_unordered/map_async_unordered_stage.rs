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

//! `mapAsyncUnordered` (`MapAsyncUnordered`, `Ops.scala:1495-1602`).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  vec,
};
use core::{
  future::Future,
  task::{Poll, Waker},
};

use fraktor_stream_kernel_domain::{
  async_slots::{InFlightBudget, MapAsyncParallelism},
  supervision::SupervisionDirective,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogPublisher};

use super::MapAsyncUnorderedStatus;
use crate::{
  async_map::{call_user, poll_user, FailureLog, StageFuture},
  async_time::protocol_failure,
  kernel::{
    attributes::SupervisionStrategyAttribute,
    error::StreamError,
    operators::{FlowStage, TypedFlowStage},
    shape::{InletId, OutletId},
    stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
    supervision::SupervisionDecider,
    sync::{Arc, LockCell},
  },
};

type BoxedMapAsyncFn<In, Out> = Box<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;
type MapAsyncFn<In, Out> = Arc<dyn Fn(In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync>;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

struct Running<Out> {
  future: Option<StageFuture<Option<Out>>>,
  waker: Waker,
  gate: WakeGate,
}

/// The running futures, the results waiting for demand, and `todo` against the parallelism.
struct UnorderedState<Out> {
  running: BTreeMap<u64, Running<Out>>,
  buffer: VecDeque<Out>,
  budget: InFlightBudget,
  next_id: u64,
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
    if has_room && !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)
    } else {
      Ok(())
    }
  }

  fn try_pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(protocol_failure)
    } else {
      Ok(())
    }
  }

  /// A future completed with `result` (`futureCompleted`, `Ops.scala:1545-1566`).
  fn future_completed(
    &self,
    cx: &mut StageContext<'_>,
    result: Result<Option<Out>, StreamError>,
  ) -> Result<(), StreamError> {
    match result {
      | Ok(None) => {
        // A `null` element is dropped.
        self.state.with(|state| state.budget = state.budget.release());
        if cx.is_closed_in(IN) && self.todo_is_zero() {
          cx.complete_stage();
          Ok(())
        } else {
          Self::try_pull(cx)
        }
      },
      | Ok(Some(element)) => {
        if cx.is_available_out(OUT) {
          self.state.with(|state| state.budget = state.budget.release());
          Self::try_pull(cx)?;
          cx.push(OUT, element).map_err(protocol_failure)?;
          if cx.is_closed_in(IN) && self.todo_is_zero() {
            cx.complete_stage();
          }
        } else {
          let mut waiting = Some(element);
          self.state.with(|state| state.buffer.extend(waiting.take()));
          drop(waiting);
        }
        Ok(())
      },
      | Err(error) => {
        self.state.with(|state| state.budget = state.budget.release());
        if self.decider.decide(&error) == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.failure_log.resumed(&error);
        if cx.is_closed_in(IN) && self.todo_is_zero() {
          cx.complete_stage();
          Ok(())
        } else {
          Self::try_pull(cx)
        }
      },
    }
  }

  fn on_future_wake(&self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    let taken = self.state.with(|state| {
      state
        .running
        .get_mut(&id)
        .and_then(|running| running.future.take().map(|future| (future, running.waker.clone(), running.gate.clone())))
    });
    let Some((mut future, waker, gate)) = taken else {
      return Ok(());
    };
    gate.reopen();
    match poll_user(&mut future, &waker) {
      | Poll::Pending => {
        let mut pending = Some(future);
        self.state.with(|state| {
          if let Some(running) = state.running.get_mut(&id) {
            running.future = pending.take();
          }
        });
        drop(pending);
        Ok(())
      },
      | Poll::Ready(result) => {
        drop(future);
        let finished = self.state.with(|state| state.running.remove(&id));
        drop(finished);
        self.future_completed(cx, result)
      },
    }
  }
}

struct UnorderedIn<In, Out> {
  f: MapAsyncFn<In, Out>,
  core: Arc<UnorderedCore<Out>>,
  callback: AsyncCallback<u64>,
}

impl<In: Send + 'static, Out: Send + 'static> UnorderedIn<In, Out> {
  fn start(&mut self, cx: &mut StageContext<'_>, mut future: StageFuture<Option<Out>>) -> Result<(), StreamError> {
    let id = self.core.state.with(|state| {
      state.next_id += 1;
      if let Some(budget) = state.budget.take() {
        state.budget = budget;
      }
      state.next_id
    });
    let (waker, gate) = self.callback.waker(id);
    match poll_user(&mut future, &waker) {
      | Poll::Pending => {
        let mut running = Some(Running { future: Some(future), waker, gate });
        let replaced =
          self.core.state.with(|state| running.take().and_then(|running| state.running.insert(id, running)));
        drop(replaced);
        drop(running);
        Ok(())
      },
      | Poll::Ready(result) => {
        drop(future);
        self.core.future_completed(cx, result)
      },
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for UnorderedIn<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: In = cx.grab(IN)?;
    match (self.f)(element) {
      | Ok(future) => self.start(cx, future)?,
      | Err(error) => {
        if self.core.decider.decide(&error) == SupervisionDirective::Stop {
          cx.fail_stage(error);
          return Ok(());
        }
        self.core.failure_log.resumed(&error);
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
    let state = Arc::new(LockCell::new(UnorderedState {
      running: BTreeMap::new(),
      buffer: VecDeque::new(),
      budget: InFlightBudget::new(self.parallelism),
      next_id: 0,
    }));
    let status = MapAsyncUnorderedStatus::new();
    let view = Arc::downgrade(&state);
    status.attach(move || {
      view.upgrade().map_or((0, 0), |state| state.with(|state| (state.running.len(), state.buffer.len())))
    });
    let core = Arc::new(UnorderedCore { state, decider, failure_log });
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("MapAsyncUnordered");
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, id: u64| callback_core.on_future_wake(cx, id));
    logic.set_in_handler(IN.index(), Box::new(UnorderedIn { f: self.f.clone(), core: core.clone(), callback }));
    logic.set_out_handler(OUT.index(), Box::new(UnorderedOut { core }));
    (logic, status)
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
