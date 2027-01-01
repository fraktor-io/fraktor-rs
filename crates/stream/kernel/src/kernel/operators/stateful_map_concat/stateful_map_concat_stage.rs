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

//! The `statefulMapConcat` stage (`Ops.scala:2544-2625`).

use alloc::{boxed::Box, vec};
use core::{error::Error, mem};

use fraktor_stream_domain::stateful_map_concat::{StatefulMapConcatRecovery, StatefulMapConcatStep};

use super::{LookAhead, StatefulMapConcatAccumulator, StatefulMapConcatElements, StatefulMapConcatFunction};
use crate::kernel::{
  buffer::release,
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type BoxedAccumulator<In, Out> = Box<dyn StatefulMapConcatAccumulator<In, Out>>;
type AccumulatorFactory<In, Out> = dyn Fn() -> BoxedAccumulator<In, Out> + Send + Sync;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Turns each element into any number of elements, with a state of its own for each materialization.
///
/// The elements of one input go out one by one on demand. Under `Resume` a failing input is dropped and the
/// state stays; `Restart` also creates the state anew. The strategy comes from the inherited attributes.
pub struct StatefulMapConcatStage<In, Out: 'static> {
  factory: Arc<AccumulatorFactory<In, Out>>,
}

impl<In, Out: 'static> Clone for StatefulMapConcatStage<In, Out> {
  fn clone(&self) -> Self {
    Self { factory: self.factory.clone() }
  }
}

impl<In: Send + 'static, Out: Send + 'static> StatefulMapConcatStage<In, Out> {
  /// Creates the stage from `create`, which returns a function with fresh state (`statefulMapConcat`,
  /// `Flow.scala:1299`). A panic of the function or of its elements is supervised.
  #[must_use]
  pub fn new<F, I>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: FnMut(In) -> I + Send + 'static,
    I: IntoIterator<Item = Out>,
    I::IntoIter: Send + 'static,
  {
    Self::from_functions(move || {
      let mut apply = create();
      move |element| Ok(Box::new(apply(element).into_iter().map(Ok)) as StatefulMapConcatElements<Out>)
    })
  }

  /// Like [`new`](Self::new), also supervising the errors that the function or its elements return.
  #[must_use]
  pub fn try_new<F, I, E>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: FnMut(In) -> Result<I, E> + Send + 'static,
    I: IntoIterator<Item = Result<Out, E>>,
    I::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    Self::from_functions(move || {
      let mut apply = create();
      move |element| {
        let elements = apply(element).map_err(StreamError::from_error)?.into_iter();
        Ok(Box::new(elements.map(|element| element.map_err(StreamError::from_error))) as StatefulMapConcatElements<Out>)
      }
    })
  }

  /// Creates the stage from a factory of accumulators, which can emit elements behind the last one
  /// (`StatefulMapConcatAccumulatorFactory`, `StatefulMapConcatAccumulator.scala:43-50`).
  #[must_use]
  pub fn with_accumulator<A>(factory: impl Fn() -> A + Send + Sync + 'static) -> Self
  where
    A: StatefulMapConcatAccumulator<In, Out> + 'static,
  {
    let factory: Box<AccumulatorFactory<In, Out>> = Box::new(move || Box::new(factory()));
    Self { factory: Arc::from(factory) }
  }

  fn from_functions<F>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: FnMut(In) -> Result<StatefulMapConcatElements<Out>, StreamError> + Send + 'static,
  {
    Self::with_accumulator(move || StatefulMapConcatFunction(create()))
  }
}

struct StatefulMapConcatHandler<In, Out: 'static> {
  factory: Arc<AccumulatorFactory<In, Out>>,
  decider: SupervisionDecider,
  accumulator: BoxedAccumulator<In, Out>,
  /// The elements of the last input (`currentIterator`).
  current: Option<LookAhead<Out>>,
  /// The elements behind the last input, once some of them wait for demand (`emitMultiple`).
  last: Option<LookAhead<Out>>,
}

/// The iterators go ahead of the accumulator, each by itself, so that their destructors do not meet when they panic.
impl<In, Out: 'static> Drop for StatefulMapConcatHandler<In, Out> {
  fn drop(&mut self) {
    for left in [self.current.take(), self.last.take()].into_iter().flatten() {
      left.release();
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> StatefulMapConcatHandler<In, Out> {
  fn has_next(&mut self) -> Result<bool, StreamError> {
    self.current.as_mut().map_or(Ok(false), LookAhead::has_next)
  }

  fn apply(&mut self, cx: &mut StageContext<'_>, element: In) -> Result<(), StreamError> {
    let elements = LookAhead::new(StreamError::catching(|| self.accumulator.apply(element))??);
    if let Some(passed) = self.current.replace(elements) {
      passed.release();
    }
    self.push_pull(cx)
  }

  /// `pushPull` (`Ops.scala:2567-2577`).
  fn push_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = StatefulMapConcatStep::on_demand(self.has_next()?, cx.is_closed_in(IN));
    self.run(cx, step)?;
    if step == StatefulMapConcatStep::Push {
      let next = StatefulMapConcatStep::after_push(self.has_next()?, cx.is_closed_in(IN));
      self.run(cx, next)?;
    }
    Ok(())
  }

  fn run(&mut self, cx: &mut StageContext<'_>, step: StatefulMapConcatStep) -> Result<(), StreamError> {
    match step {
      | StatefulMapConcatStep::Push => {
        let element = self.current.as_mut().map(LookAhead::next).transpose()?;
        element.map_or(Ok(()), |element| cx.push(OUT, element).map_err(StreamError::from_protocol))
      },
      | StatefulMapConcatStep::Pull => cx.pull(IN).map_err(StreamError::from_protocol),
      | StatefulMapConcatStep::Finish => self.emit_last_elements(cx),
      | StatefulMapConcatStep::Wait => Ok(()),
    }
  }

  /// `emitMaybeLastElementsAndComplete` (`Ops.scala:2579-2587`).
  fn emit_last_elements(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let last = LookAhead::new(StreamError::catching(|| self.accumulator.on_complete())??);
    self.emit_last(cx, last)
  }

  /// Emits what `last` has for the demand of the downstream, and completes behind its last element. What
  /// is left waits only if nothing failed, as `emitMultiple` does.
  fn emit_last(&mut self, cx: &mut StageContext<'_>, mut last: LookAhead<Out>) -> Result<(), StreamError> {
    if last.has_next()? && cx.is_available_out(OUT) {
      cx.push(OUT, last.next()?).map_err(StreamError::from_protocol)?;
    }
    if last.has_next()? {
      self.last = Some(last);
    } else {
      cx.complete_stage();
    }
    Ok(())
  }

  /// `handleException` (`Ops.scala:2601-2615`). What fails in here fails the stage.
  fn supervise(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let (directive, error) = self.decider.judge(error)?;
    let recovery = StatefulMapConcatRecovery::resolve(directive, cx.is_closed_in(IN));
    if recovery == StatefulMapConcatRecovery::Fail {
      cx.fail_stage(error);
      return Ok(());
    }
    release(error);
    if recovery == StatefulMapConcatRecovery::Finish {
      return self.emit_last_elements(cx);
    }
    if recovery == StatefulMapConcatRecovery::Restart {
      let accumulator = StreamError::catching(|| (self.factory)())?;
      release(mem::replace(&mut self.accumulator, accumulator));
      if let Some(passed) = self.current.take() {
        passed.release();
      }
    }
    if cx.has_been_pulled(IN) {
      return Ok(());
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<In: Send + 'static, Out: Send + 'static> InOutHandler for StatefulMapConcatHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<In>(IN)?;
    self.apply(cx, element).or_else(|error| self.supervise(cx, error))
  }

  /// An error in here does not go to the supervision strategy, as in `Ops.scala:2595`.
  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = StatefulMapConcatStep::on_upstream_finish(self.has_next()?);
    self.run(cx, step)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.last.take() {
      | Some(last) => self.emit_last(cx, last),
      | None => self.push_pull(cx).or_else(|error| self.supervise(cx, error)),
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for StatefulMapConcatStage<In, Out> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited();
    let decider = effective.supervision_decider();
    let accumulator = StreamError::catching(|| (self.factory)())?;
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("StatefulMapConcat");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(effective);
    let factory = self.factory.clone();
    logic.set_in_out_handler(Box::new(StatefulMapConcatHandler {
      factory,
      decider,
      accumulator,
      current: None,
      last: None,
    }));
    Ok((logic, NotUsed))
  }
}

impl<In: Send + 'static, Out: Send + 'static> TypedFlowStage for StatefulMapConcatStage<In, Out> {
  type In = In;
  type Out = Out;
}
