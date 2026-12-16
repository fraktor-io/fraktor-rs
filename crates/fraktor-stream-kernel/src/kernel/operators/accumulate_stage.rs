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
use core::marker::PhantomData;

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{FlowStage, SharedCore, TypedFlowStage};
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type Install = dyn Fn(&mut StageLogic, SupervisionDecider) + Send + Sync;
type Seed<S, Out> = dyn Fn() -> (S, Option<Out>) + Send + Sync;
type Advance<In, S, Out> = dyn Fn(&S, In) -> (S, Option<Out>, bool) + Send + Sync;
type Finish<S, Out> = dyn Fn(S) -> Result<Option<Out>, StreamError> + Send + Sync;

/// A reusable linear stage with a fresh accumulator per materialization.
/// Callbacks borrow the previous value so supervision can resume after a failed update.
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
  /// Emits the seed on the first request, then the running result after every input.
  #[must_use]
  pub fn scan(zero: Out, f: impl Fn(&Out, In) -> Out + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
  {
    Self::build(
      "scan",
      move || (zero.clone(), Some(zero.clone())),
      move |state, input| {
        let next = f(state, input);
        (next.clone(), Some(next), false)
      },
      |_| Ok(None),
      false,
    )
  }

  /// Emits one final result, including the seed when upstream was empty.
  #[must_use]
  pub fn fold(zero: Out, f: impl Fn(&Out, In) -> Out + Send + Sync + 'static) -> Self
  where
    Out: Clone + Sync,
  {
    Self::fold_while(zero, |_| true, f)
  }

  /// Folds through the first result for which `keep_going` returns false.
  #[must_use]
  pub fn fold_while(
    zero: Out,
    keep_going: impl Fn(&Out) -> bool + Send + Sync + 'static,
    f: impl Fn(&Out, In) -> Out + Send + Sync + 'static,
  ) -> Self
  where
    Out: Clone + Sync,
  {
    Self::build(
      "fold",
      move || (zero.clone(), None),
      move |state, input| {
        let next = f(state, input);
        let done = !keep_going(&next);
        (next, None, done)
      },
      |state| Ok(Some(state)),
      false,
    )
  }

  /// Maps each element with private state. The closing callback runs once per state
  /// and can emit a final element while the outlet remains open.
  #[must_use]
  pub fn stateful_map<S: Send + 'static>(
    create: impl Fn() -> S + Send + Sync + 'static,
    f: impl Fn(&S, In) -> (S, Out) + Send + Sync + 'static,
    close: impl Fn(S) -> Option<Out> + Send + Sync + 'static,
  ) -> Self {
    Self::build(
      "statefulMap",
      move || (create(), None),
      move |state, input| {
        let (next, value) = f(state, input);
        (next, Some(value), false)
      },
      move |state| Ok(close(state)),
      true,
    )
  }

  fn build<S: Send + 'static>(
    label: &'static str,
    seed: impl Fn() -> (S, Option<Out>) + Send + Sync + 'static,
    advance: impl Fn(&S, In) -> (S, Option<Out>, bool) + Send + Sync + 'static,
    finish: impl Fn(S) -> Result<Option<Out>, StreamError> + Send + Sync + 'static,
    close_on_stop: bool,
  ) -> Self {
    let seed: Arc<Seed<S, Out>> = Arc::from(Box::new(seed) as Box<Seed<S, Out>>);
    let advance: Arc<Advance<In, S, Out>> = Arc::from(Box::new(advance) as Box<Advance<In, S, Out>>);
    let finish: Arc<Finish<S, Out>> = Arc::from(Box::new(finish) as Box<Finish<S, Out>>);
    let install: Box<Install> = Box::new(move |logic, decider| {
      logic.set_label(label);
      let shared = SharedCore::new(
        Accumulator {
          state: None,
          seed: seed.clone(),
          advance: advance.clone(),
          finish: finish.clone(),
          close_on_stop,
          decider,
          pending_failure: None,
        },
        label,
      );
      let start = shared.clone();
      logic.set_pre_start(move |cx| start.run(|core| core.start(cx)));
      let stop = shared.clone();
      logic.set_post_stop_fallible(move || stop.run(|core| core.close().map(drop)));
      logic.set_in_handler(0, Box::new(Handler(shared.clone())));
      logic.set_out_handler(0, Box::new(Handler(shared)));
    });
    Self { install: Arc::from(install), elements: PhantomData }
  }
}

impl<T: Send + 'static> AccumulateStage<T, T> {
  /// Uses the first input as the seed and fails if upstream completes empty.
  #[must_use]
  pub fn reduce(f: impl Fn(&T, T) -> T + Send + Sync + 'static) -> Self {
    Self::build(
      "reduce",
      || (None::<T>, None),
      move |state, input| {
        let next = match state {
          | Some(value) => f(value, input),
          | None => input,
        };
        (Some(next), None, false)
      },
      |state| state.map(Some).ok_or_else(|| StreamError::from_message("reduce over empty stream")),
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
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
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
  decider: SupervisionDecider,
  pending_failure: Option<(Out, StreamError)>,
}

impl<In, S, Out> Drop for Accumulator<In, S, Out> {
  fn drop(&mut self) {
    drop(self.close());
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
      | Some(state) => StreamError::catching(|| (self.finish)(state))?,
      | None => Ok(None),
    }
  }
}

impl<In, S, Out: Send + 'static> Accumulator<In, S, Out> {
  fn start(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (state, initial) = StreamError::catching(|| (self.seed)())?;
    self.state = Some(state);
    if let Some(value) = initial {
      cx.emit(OUT, value).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn complete(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.finish_state() {
      | Ok(value) => {
        if let Some(value) = value {
          cx.emit(OUT, value).map_err(StreamError::from_protocol)?;
        }
        cx.complete_stage();
      },
      | Err(error) => cx.fail_stage(error),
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
    let Some(state) = self.state.as_ref() else {
      return Err(StreamError::from_message("input without accumulator"));
    };
    match StreamError::catching(|| (self.advance)(state, input)) {
      | Ok((next, output, done)) => {
        self.state = Some(next);
        if done {
          return self.complete(cx);
        }
        if let Some(value) = output {
          return cx.push(OUT, value).map_err(StreamError::from_protocol);
        }
      },
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => return self.fail(cx, error),
        | SupervisionOutcome::DropAndPull => {},
        | SupervisionOutcome::ResetAndPull => {
          let tail = self.close()?;
          self.start(cx)?;
          if let Some(value) = tail {
            return cx.push(OUT, value).map_err(StreamError::from_protocol);
          }
          if !cx.is_available_out(OUT) {
            return Ok(());
          }
        },
      },
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

struct Handler<In, S, Out>(SharedCore<Accumulator<In, S, Out>>);

impl<In: Send + 'static, S: Send, Out: Send + 'static> InHandler for Handler<In, S, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let input = cx.grab::<In>(IN)?;
    self.0.run(|core| core.push(cx, input))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| core.complete(cx))
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| core.fail(cx, error))
  }
}

impl<In: Send, S: Send, Out: Send + 'static> OutHandler for Handler<In, S, Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if let Some((tail, error)) = core.pending_failure.take() {
        cx.push(OUT, tail).map_err(StreamError::from_protocol)?;
        cx.fail_stage(error);
        Ok(())
      } else {
        cx.pull(IN).map_err(StreamError::from_protocol)
      }
    })
  }
}
