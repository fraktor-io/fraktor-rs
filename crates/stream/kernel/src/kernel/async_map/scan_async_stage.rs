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

//! A running fold over futures that emits its zero first (`ScanAsync`, `Ops.scala:468-585`).

use alloc::{boxed::Box, vec};
use core::{
  future::Future,
  mem,
  task::{Poll, Waker},
};

use fraktor_stream_domain::supervision::SupervisionDirective;

use super::{call_user, poll_user, StageFuture};
use crate::kernel::{
  async_time::protocol_failure,
  attributes::SupervisionStrategyAttribute,
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic, WakeGate},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

type ScanFn<In, Out> = dyn Fn(Out, In) -> Result<StageFuture<Option<Out>>, StreamError> + Send + Sync;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Which handlers the stage runs (`setHandlers`, `Ops.scala:488-506,551`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanPhase {
  /// `ZeroHandler`: the zero has not been pulled yet.
  AwaitingZeroPull,
  /// `ZeroHandler.onUpstreamFinish`: the next pull emits the zero and completes.
  ZeroThenComplete,
  /// The logic's own handlers: each element runs the function on the current value.
  Running,
}

/// The future of the element being scanned, polled again when its waker fires.
struct Pending<Out> {
  id: u64,
  future: StageFuture<Option<Out>>,
  waker: Waker,
  gate: WakeGate,
}

struct ScanState<Out> {
  phase: ScanPhase,
  /// Shared, so that `Clone` of the user runs behind the lock (see [`copied`]).
  current: Arc<Out>,
  element_handled: bool,
  pending: Option<Pending<Out>>,
  next_id: u64,
}

struct ScanCore<In, Out> {
  zero: Out,
  f: Arc<ScanFn<In, Out>>,
  decider: SupervisionDecider,
  state: LockCell<ScanState<Out>>,
}

/// Copies the current value and lets go of the share of it that was taken under the lock.
fn copied<Out: Clone>(shared: Arc<Out>) -> Out {
  Out::clone(&shared)
}

/// `safePull` (`Ops.scala:513-521`).
fn safe_pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  if cx.is_closed_in(IN) {
    cx.complete_stage();
    Ok(())
  } else if cx.is_available_out(OUT) && !cx.has_been_pulled(IN) {
    cx.pull(IN).map_err(protocol_failure)
  } else {
    Ok(())
  }
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> ScanCore<In, Out> {
  /// `onRestart` (`Ops.scala:508-511`).
  fn restart(&self) {
    let zero = Arc::new(self.zero.clone());
    let previous = self.state.with(|state| {
      state.element_handled = false;
      mem::replace(&mut state.current, zero)
    });
    StreamError::run_cleanup(move || previous);
  }

  fn set_element_handled(&self, handled: bool) {
    self.state.with(|state| state.element_handled = handled);
  }

  /// `doSupervision` (`Ops.scala:528-537`).
  fn supervise(&self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let outcome = match self.decider.decide(&error) {
      | SupervisionDirective::Stop => {
        cx.fail_stage(error);
        Ok(())
      },
      | SupervisionDirective::Resume => {
        StreamError::run_cleanup(move || error);
        safe_pull(cx)
      },
      | SupervisionDirective::Restart => {
        StreamError::run_cleanup(move || error);
        self.restart();
        safe_pull(cx)
      },
    };
    self.set_element_handled(true);
    outcome
  }

  /// `futureCB` (`Ops.scala:539-549`): a `None` is Pekko's `null` element.
  fn on_result(&self, cx: &mut StageContext<'_>, result: Result<Option<Out>, StreamError>) -> Result<(), StreamError> {
    match result {
      | Ok(Some(next)) => {
        let current = Arc::new(next.clone());
        let previous = self.state.with(|state| mem::replace(&mut state.current, current));
        StreamError::run_cleanup(move || previous);
        cx.push(OUT, next).map_err(protocol_failure)?;
        let outcome = safe_pull(cx);
        self.set_element_handled(true);
        outcome
      },
      | Ok(None) => self.supervise(cx, StreamError::element_must_not_be_null()),
      | Err(error) => self.supervise(cx, error),
    }
  }

  /// Polls the future once and either acts on its result or keeps it until its waker fires
  /// (`eventualCurrent.value match`, `Ops.scala:561-564`).
  fn poll_pending(&self, cx: &mut StageContext<'_>, mut pending: Pending<Out>) -> Result<(), StreamError> {
    pending.gate.reopen();
    match poll_user(&mut pending.future, &pending.waker) {
      | Poll::Ready(result) => {
        StreamError::run_cleanup(move || pending);
        self.on_result(cx, result)
      },
      | Poll::Pending => {
        let mut kept = Some(pending);
        self.state.with(|state| state.pending = kept.take());
        drop(kept);
        Ok(())
      },
    }
  }

  /// The future of element `id` woke the stage.
  fn on_future_wake(&self, cx: &mut StageContext<'_>, id: u64) -> Result<(), StreamError> {
    let taken = self.state.with(|state| match &state.pending {
      | Some(pending) if pending.id == id => state.pending.take(),
      | _ => None,
    });
    match taken {
      | Some(pending) => self.poll_pending(cx, pending),
      | None => Ok(()),
    }
  }
}

struct ScanAsyncHandler<In, Out> {
  core: Arc<ScanCore<In, Out>>,
  callback: AsyncCallback<u64>,
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> InHandler for ScanAsyncHandler<In, Out> {
  /// `onPush` (`Ops.scala:555-575`); the zero handler rejects a push (`Ops.scala:489-490`).
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (phase, current, id) = self.core.state.with(|state| {
      state.element_handled = false;
      state.next_id += 1;
      (state.phase, Arc::clone(&state.current), state.next_id)
    });
    let current = copied(current);
    if phase != ScanPhase::Running {
      return Err(StreamError::from_message("No push should happen before zero value has been consumed"));
    }
    let element: In = cx.grab(IN)?;
    match call_user(|| (self.core.f)(current, element)) {
      | Ok(future) => {
        let (waker, gate) = self.callback.waker(id);
        self.core.poll_pending(cx, Pending { id, future, waker, gate })
      },
      | Err(error) => {
        match self.core.decider.decide(&error) {
          | SupervisionDirective::Stop => {
            cx.fail_stage(error);
            self.core.set_element_handled(true);
            return Ok(());
          },
          | SupervisionDirective::Restart => self.core.restart(),
          | SupervisionDirective::Resume => {},
        }
        let pulled =
          if cx.is_closed_in(IN) || cx.has_been_pulled(IN) { Ok(()) } else { cx.pull(IN).map_err(protocol_failure) };
        self.core.set_element_handled(true);
        pulled
      },
    }
  }

  /// `onUpstreamFinish` (`Ops.scala:577-581`); the zero handler defers it (`Ops.scala:498-505`).
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (phase, handled) = self.core.state.with(|state| {
      if state.phase == ScanPhase::AwaitingZeroPull {
        state.phase = ScanPhase::ZeroThenComplete;
      }
      (state.phase, state.element_handled)
    });
    if phase == ScanPhase::Running && handled {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> OutHandler for ScanAsyncHandler<In, Out> {
  /// `onPull` (`Ops.scala:553`); the zero handler emits the zero (`Ops.scala:492-496,501-504`).
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let zero = self.core.state.with(|state| match state.phase {
      | ScanPhase::AwaitingZeroPull => {
        state.element_handled = true;
        state.phase = ScanPhase::Running;
        Some((Arc::clone(&state.current), false))
      },
      | ScanPhase::ZeroThenComplete => Some((Arc::clone(&state.current), true)),
      | ScanPhase::Running => None,
    });
    let Some((zero, completes)) = zero else { return safe_pull(cx) };
    cx.push(OUT, copied(zero)).map_err(protocol_failure)?;
    if completes {
      cx.complete_stage();
    }
    Ok(())
  }
}

/// Emits `zero`, then the result of `f(current, element)` for each element, which becomes the
/// next current value (`Flow.scanAsync(zero)(f)`).
///
/// One element is scanned at a time. A failure of `f` or of its future is supervised: `Stop`
/// fails the stage, `Resume` skips the element, and `Restart` skips it and starts again from
/// `zero`.
pub struct ScanAsyncStage<In, Out> {
  zero: Out,
  f: Arc<ScanFn<In, Out>>,
  decider: SupervisionDecider,
}

impl<In, Out: Clone> Clone for ScanAsyncStage<In, Out> {
  fn clone(&self) -> Self {
    Self { zero: self.zero.clone(), f: self.f.clone(), decider: self.decider.clone() }
  }
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> ScanAsyncStage<In, Out> {
  /// Creates the reusable stage that scans with `f` from `zero`.
  #[must_use]
  pub fn new<Fut>(zero: Out, f: impl Fn(Out, In) -> Result<Fut, StreamError> + Send + Sync + 'static) -> Self
  where
    Fut: Future<Output = Result<Out, StreamError>> + Send + 'static,
  {
    Self::new_optional(zero, move |current, element| {
      f(current, element).map(|future| async move { future.await.map(Some) })
    })
  }

  /// Creates the reusable stage of `f`, whose future may complete with `None`.
  ///
  /// `None` stands for Pekko's `null` element, which the stage supervises as a failure
  /// (`ReactiveStreamsCompliance.elementMustNotBeNullException`).
  #[must_use]
  pub fn new_optional<Fut>(zero: Out, f: impl Fn(Out, In) -> Result<Fut, StreamError> + Send + Sync + 'static) -> Self
  where
    Fut: Future<Output = Result<Option<Out>, StreamError>> + Send + 'static,
  {
    let boxed: Box<ScanFn<In, Out>> =
      Box::new(move |current, element| f(current, element).map(|future| Box::pin(future) as StageFuture<Option<Out>>));
    Self { zero, f: Arc::from(boxed), decider: SupervisionDecider::stopping() }
  }

  /// Sets the supervision decider (`SupervisionStrategy` attribute).
  #[must_use]
  pub fn with_supervision_decider(mut self, decider: SupervisionDecider) -> Self {
    self.decider = decider;
    self
  }

  /// Builds fresh stage logic wired to `in_conn` and `out_conn` (`createLogic`); the futures
  /// complete through the stage's async callback.
  #[must_use]
  pub fn build_stage_logic(&self, in_conn: usize, out_conn: usize) -> StageLogic {
    self.build_stage_logic_with_decider(in_conn, out_conn, self.decider.clone())
  }

  fn build_stage_logic_with_decider(&self, in_conn: usize, out_conn: usize, decider: SupervisionDecider) -> StageLogic {
    let state = ScanState {
      phase: ScanPhase::AwaitingZeroPull,
      current: Arc::new(self.zero.clone()),
      element_handled: false,
      pending: None,
      next_id: 0,
    };
    let core = Arc::new(ScanCore { zero: self.zero.clone(), f: self.f.clone(), decider, state: LockCell::new(state) });
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("ScanAsync");
    let callback_core = core.clone();
    let callback = logic.async_callback(move |cx, id: u64| callback_core.on_future_wake(cx, id));
    logic.set_in_handler(IN.index(), Box::new(ScanAsyncHandler { core: core.clone(), callback: callback.clone() }));
    logic.set_out_handler(OUT.index(), Box::new(ScanAsyncHandler { core, callback }));
    logic
  }
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> TypedFlowStage for ScanAsyncStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Clone + Send + Sync + 'static> FlowStage for ScanAsyncStage<In, Out> {
  type Mat = NotUsed;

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
    let mut logic = self.build_stage_logic_with_decider(in_conn, out_conn, decider);
    logic.set_attributes(cx.inherited());
    Ok((logic, NotUsed))
  }
}
