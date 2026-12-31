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

//! Demand-driven accumulation (Pekko Ops.scala, Scan, Fold, Reduce and StatefulMap).

use alloc::{boxed::Box, vec};
use core::{convert::Infallible, error::Error, marker::PhantomData};

use fraktor_stream_domain::supervision::SupervisionOutcome;

use super::{FlowStage, TypedFlowStage};
use crate::kernel::{
  error::{NoSuchElementError, StreamError},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type Install = dyn Fn(&mut StageLogic, SupervisionDecider) + Send + Sync;
type Seed<S, Out> = dyn Fn() -> Result<(S, Option<Out>), StreamError> + Send + Sync;
type Advance<In, S, Out> = dyn Fn(&mut S, In) -> Result<(Option<Out>, bool), StreamError> + Send + Sync;
type Finish<S, Out> = dyn Fn(S) -> Result<Option<Out>, StreamError> + Send + Sync;

fn supervised<R, E>(result: Result<Result<R, E>, StreamError>) -> Result<R, StreamError>
where
  E: Error + Send + Sync + 'static,
{
  match result {
    | Ok(Ok(value)) => Ok(value),
    | Ok(Err(error)) => Err(StreamError::from_error(error)),
    | Err(panic) => Err(panic),
  }
}

/// A reusable linear stage with a fresh accumulator per materialization.
///
/// Callbacks update the accumulator in place. When using `Resume`, validate before
/// mutating because an error or panic leaves partial updates in place. `Restart`
/// creates fresh state. The fallible constructors also supervise errors on `no_std`.
pub struct AccumulateStage<In, Out> {
  install: Arc<Install>,
  elements: PhantomData<fn(In) -> Out>,
}

impl<In, Out> Clone for AccumulateStage<In, Out> {
  fn clone(&self) -> Self {
    Self { install: self.install.clone(), elements: PhantomData }
  }
}

impl<In: Send + 'static, Out: Send + 'static> AccumulateStage<In, Out> {
  /// Emits the seed on first demand and one snapshot after each successful update.
  /// Restart emits the seed again before requesting more input.
  #[must_use]
  pub fn scan(zero: Out, f: impl Fn(&mut Out, In) + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
  {
    Self::try_scan::<Infallible>(zero, move |state, input| {
      f(state, input);
      Ok(())
    })
  }

  /// Like [`scan`](Self::scan), supervising errors from `f`. Resume emits no snapshot for a failed update.
  #[must_use]
  pub fn try_scan<E>(zero: Out, f: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
    E: Error + Send + Sync + 'static,
  {
    Self::build(
      "scan",
      move || StreamError::catching(|| (zero.clone(), Some(zero.clone()))),
      move |state, input| f(state, input).map(|()| (Some(state.clone()), false)).map_err(StreamError::from_error),
      |_| Ok(None),
      false,
    )
  }

  /// Emits the final accumulator once, including the seed when upstream was empty.
  #[must_use]
  pub fn fold(zero: Out, f: impl Fn(&mut Out, In) + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
  {
    Self::fold_while(zero, |_| true, f)
  }

  /// Like [`fold`](Self::fold), supervising errors from `f`.
  #[must_use]
  pub fn try_fold<E>(zero: Out, f: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
    E: Error + Send + Sync + 'static,
  {
    Self::try_fold_while(zero, |_| Ok(true), f)
  }

  /// Folds through the first updated accumulator for which `keep_going` returns false.
  #[must_use]
  pub fn fold_while(
    zero: Out,
    keep_going: impl Fn(&Out) -> bool + Send + Sync + 'static,
    f: impl Fn(&mut Out, In) + Send + Sync + 'static,
  ) -> Self
  where
    Out: Clone + Sync,
  {
    Self::try_fold_while::<Infallible>(
      zero,
      move |state| Ok(keep_going(state)),
      move |state, input| {
        f(state, input);
        Ok(())
      },
    )
  }

  /// Like [`fold_while`](Self::fold_while), supervising both callbacks.
  /// Resume keeps the updated accumulator if the predicate fails.
  #[must_use]
  pub fn try_fold_while<E>(
    zero: Out,
    keep_going: impl Fn(&Out) -> Result<bool, E> + Send + Sync + 'static,
    f: impl Fn(&mut Out, In) -> Result<(), E> + Send + Sync + 'static,
  ) -> Self
  where
    Out: Clone + Sync,
    E: Error + Send + Sync + 'static,
  {
    Self::build(
      "fold",
      move || StreamError::catching(|| (zero.clone(), None)),
      move |state, input| {
        f(state, input).and_then(|()| keep_going(state)).map(|more| (None, !more)).map_err(StreamError::from_error)
      },
      |state| Ok(Some(state)),
      false,
    )
  }

  /// Maps each element with private mutable state. The closing callback runs once per
  /// created state and can emit a final element while the outlet remains open. An element that still
  /// waits for demand when the downstream cancels is dropped.
  #[must_use]
  pub fn stateful_map<S: Send + 'static>(
    create: impl Fn() -> S + Send + Sync + 'static,
    f: impl Fn(&mut S, In) -> Out + Send + Sync + 'static,
    close: impl Fn(S) -> Option<Out> + Send + Sync + 'static,
  ) -> Self {
    Self::try_stateful_map::<S, Infallible>(
      move || Ok(create()),
      move |state, input| Ok(f(state, input)),
      move |state| Ok(close(state)),
    )
  }

  /// Like [`stateful_map`](Self::stateful_map), supervising errors from `f`.
  /// Errors from `create` or `close` fail the stage without retrying the close.
  #[must_use]
  pub fn try_stateful_map<S: Send + 'static, E>(
    create: impl Fn() -> Result<S, E> + Send + Sync + 'static,
    f: impl Fn(&mut S, In) -> Result<Out, E> + Send + Sync + 'static,
    close: impl Fn(S) -> Result<Option<Out>, E> + Send + Sync + 'static,
  ) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::build(
      "statefulMap",
      move || supervised(StreamError::catching(&create)).map(|state| (state, None)),
      move |state, input| f(state, input).map(|value| (Some(value), false)).map_err(StreamError::from_error),
      move |state| supervised(StreamError::catching(|| close(state))),
      true,
    )
  }

  fn build<S: Send + 'static>(
    label: &'static str,
    seed: impl Fn() -> Result<(S, Option<Out>), StreamError> + Send + Sync + 'static,
    advance: impl Fn(&mut S, In) -> Result<(Option<Out>, bool), StreamError> + Send + Sync + 'static,
    finish: impl Fn(S) -> Result<Option<Out>, StreamError> + Send + Sync + 'static,
    close_on_stop: bool,
  ) -> Self {
    let seed: Arc<Seed<S, Out>> = Arc::from(Box::new(seed) as Box<Seed<S, Out>>);
    let advance: Arc<Advance<In, S, Out>> = Arc::from(Box::new(advance) as Box<Advance<In, S, Out>>);
    let finish: Arc<Finish<S, Out>> = Arc::from(Box::new(finish) as Box<Finish<S, Out>>);
    let install: Box<Install> = Box::new(move |logic, decider| {
      logic.set_label(label);
      // A stage that closes its state emits what the state left before it fails, so it handles the
      // panic itself (`closeStateAndFail`, `Ops.scala:2482,2512-2516`).
      let catches_panics = close_on_stop || !decider.is_stopping();
      logic.set_silent_stop_on_push(!catches_panics);
      logic.set_in_out_handler(Box::new(Accumulator {
        state: None,
        seed: seed.clone(),
        advance: advance.clone(),
        finish: finish.clone(),
        close_on_stop,
        catches_panics,
        decider,
        pending_failure: None,
      }));
    });
    Self { install: Arc::from(install), elements: PhantomData }
  }
}

impl<T: Send + 'static> AccumulateStage<T, T> {
  /// Uses the first input as the seed, and fails with a [`NoSuchElementError`] if upstream completes empty.
  #[must_use]
  pub fn reduce(f: impl Fn(&mut T, T) + Send + Sync + 'static) -> Self {
    Self::try_reduce::<Infallible>(move |state, input| {
      f(state, input);
      Ok(())
    })
  }

  /// Like [`reduce`](Self::reduce), supervising errors from `f`.
  /// Restart discards the accumulator and waits for a new first input.
  #[must_use]
  pub fn try_reduce<E>(f: impl Fn(&mut T, T) -> Result<(), E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::build(
      "reduce",
      || Ok((None::<T>, None)),
      move |state, input| {
        match state {
          | Some(value) => f(value, input).map_err(StreamError::from_error)?,
          | None => *state = Some(input),
        }
        Ok((None, false))
      },
      |state| {
        state.map(Some).ok_or_else(|| StreamError::from_error(NoSuchElementError::new("reduce over empty stream")))
      },
      false,
    )
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for AccumulateStage<In, Out> {
  type In = In;
  type Out = Out;
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for AccumulateStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    let decider = cx.inherited().supervision_decider();
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    (self.install)(&mut logic, decider);
    Ok((logic, NotUsed))
  }
}

struct Accumulator<In, S, Out> {
  state: Option<S>,
  seed: Arc<Seed<S, Out>>,
  advance: Arc<Advance<In, S, Out>>,
  finish: Arc<Finish<S, Out>>,
  close_on_stop: bool,
  /// Whether a panic of `advance` is caught here. If not, the interpreter fails the stage.
  catches_panics: bool,
  decider: SupervisionDecider,
  pending_failure: Option<(Out, StreamError)>,
}

impl<In, S, Out> Drop for Accumulator<In, S, Out> {
  /// Lets go of each value of the user alone, so that no two destructors that panic meet.
  fn drop(&mut self) {
    StreamError::run_cleanup(|| self.close());
    let (tail, error) = self.pending_failure.take().unzip();
    StreamError::run_cleanup(move || tail);
    StreamError::run_cleanup(move || error);
    let state = self.state.take();
    StreamError::run_cleanup(move || state);
  }
}

impl<In, S, Out> Accumulator<In, S, Out> {
  fn close(&mut self) -> Result<Option<Out>, StreamError> {
    if self.close_on_stop {
      self.finish_state()
    } else {
      Ok(None)
    }
  }

  fn finish_state(&mut self) -> Result<Option<Out>, StreamError> {
    match self.state.take() {
      | Some(state) => (self.finish)(state),
      | None => Ok(None),
    }
  }
}

impl<In, S, Out: Send + 'static> Accumulator<In, S, Out> {
  fn start(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (state, initial) = (self.seed)()?;
    let previous = self.state.replace(state);
    StreamError::run_cleanup(move || previous);
    if let Some(value) = initial {
      cx.emit(OUT, value).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Emits what the state left and completes. Only a closing function throws, so its error leaves the
  /// handler and is logged (`closeStateAndComplete`, `Ops.scala:2507-2513`). `reduce` fails its stage
  /// itself (`Ops.scala:2311-2312`).
  fn complete(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.finish_state() {
      | Ok(value) => {
        if let Some(value) = value {
          cx.emit(OUT, value).map_err(StreamError::from_protocol)?;
        }
        cx.complete_stage();
      },
      | Err(error) if self.close_on_stop => return Err(error),
      | Err(error) => cx.fail_stage(error),
    }
    Ok(())
  }

  /// A stage that closes its state emits what the old one left, or else pulls, before it creates the new one,
  /// so that a seed function that throws takes neither the element nor the demand with it
  /// (`resetStateAndPull`, `Ops.scala:2497-2505`). The others reset before they push the seed or pull
  /// (`Ops.scala:456-458,627-631,2325-2332`).
  fn restart(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.close_on_stop {
      match self.close()? {
        | Some(value) => cx.push(OUT, value),
        | None => cx.pull(IN),
      }
      .map_err(StreamError::from_protocol)?;
      return self.start(cx);
    }
    self.start(cx)?;
    if cx.is_available_out(OUT) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn fail(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if let Some(tail) = self.close()? {
      if !cx.is_available_out(OUT) {
        self.pending_failure = Some((tail, error));
        return Ok(());
      }
      cx.push(OUT, tail).map_err(StreamError::from_protocol)?;
    }
    cx.fail_stage(error);
    Ok(())
  }

  fn push(&mut self, cx: &mut StageContext<'_>, input: In) -> Result<(), StreamError> {
    let Some(state) = self.state.as_mut() else {
      return Err(StreamError::from_message("input without accumulator"));
    };
    let advanced = if self.catches_panics {
      StreamError::catching(|| (self.advance)(state, input)).unwrap_or_else(Err)
    } else {
      (self.advance)(state, input)
    };
    match advanced {
      | Ok((output, done)) => {
        if done {
          return self.complete(cx);
        }
        if let Some(value) = output {
          return cx.push(OUT, value).map_err(StreamError::from_protocol);
        }
      },
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => return self.fail(cx, error),
        | SupervisionOutcome::DropAndPull => StreamError::run_cleanup(move || error),
        | SupervisionOutcome::ResetAndPull => {
          StreamError::run_cleanup(move || error);
          return self.restart(cx);
        },
      },
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static, S: Send, Out: Send + 'static> InOutHandler for Accumulator<In, S, Out> {
  fn pre_start(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.start(cx)
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let input = cx.grab::<In>(IN)?;
    self.push(cx, input)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.complete(cx)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.fail(cx, error)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some((tail, error)) = self.pending_failure.take() {
      cx.push(OUT, tail).map_err(StreamError::from_protocol)?;
      cx.fail_stage(error);
      Ok(())
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  /// Closes the state before the upstream is cancelled. A closing function that throws fails the stage, so
  /// its error is what the upstream gets (`Ops.scala:2491-2495`). A state whose last element still waits for
  /// demand is closed already, so the element is dropped and nothing is closed again (`Flow.scala:1172`).
  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let tail = self.close()?;
    StreamError::run_cleanup(move || tail);
    cx.cancel_stage(cause);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    let tail = self.close()?;
    StreamError::run_cleanup(move || tail);
    Ok(())
  }
}
