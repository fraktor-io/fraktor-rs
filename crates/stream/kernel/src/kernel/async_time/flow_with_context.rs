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

//! Flow whose elements carry a context (`FlowWithContext`, `FlowWithContextOps.scala`).

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::{error::Error, fmt, time::Duration};

use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_stream_domain::{
  async_time::{ThrottleRate, ThrottleRateError},
  supervision::PreviousElement,
};

use super::{
  throttle::{ThrottleMode, ThrottleStage},
  timers::{DropWithinStage, TakeWithinStage},
  ContextOperator, ContextStage, ContextStep,
};
use crate::kernel::{
  attributes::Attributes,
  buffer::{release, ElementBuffer},
  dsl::{Flow, Sink},
  error::StreamError,
  graph_ops::{junction::Broadcast, GraphFlow, GraphFragment},
  operators::{
    flatten::MapConcatStage, windowing::LimitWeightedStage, LogStage, MapErrorStage, MapStage, TakeWhileStage,
    TypedFlowStage,
  },
  shape::FlowShape,
  sync::Arc,
  traversal::{Keep, NotUsed},
};

type SameKeyFn<O> = Arc<dyn Fn(&O, &O) -> bool + Send + Sync>;
type BoxedSameKeyFn<O> = Box<dyn Fn(&O, &O) -> bool + Send + Sync>;

/// An operator that decides about each pair with a step function.
///
/// A step function keeps nothing that `Supervision.Restart` resets.
struct EachPair<F> {
  step: F,
  catches_panics: bool,
}

impl<O, C, T, F> ContextOperator<(O, C), T> for EachPair<F>
where
  F: FnMut(O, C) -> ContextStep<T> + Send,
{
  fn push(&mut self, (element, context): (O, C)) -> Result<ContextStep<T>, StreamError> {
    if self.catches_panics {
      StreamError::catching(|| (self.step)(element, context))
    } else {
      Ok((self.step)(element, context))
    }
  }

  fn let_panics_unwind(&mut self) -> bool {
    self.catches_panics = false;
    true
  }
}

/// The step without the pair, which goes in two steps without a panic of a destructor.
fn skip<O, C, T>(element: O, context: C) -> ContextStep<T> {
  release(element);
  release(context);
  ContextStep::Skip
}

/// The element before the last one, which goes without a panic of its destructor.
struct Passing<O>(Option<O>);

impl<O> Drop for Passing<O> {
  fn drop(&mut self) {
    release(self.0.take());
  }
}

/// `dropRepeated`: the predicate and the element that it compares the next one with.
struct DropRepeated<O> {
  same: SameKeyFn<O>,
  previous: PreviousElement<Passing<O>>,
  catches_panics: bool,
}

impl<O: Clone + Send, C> ContextOperator<(O, C), (O, C)> for DropRepeated<O> {
  // A predicate that panics leaves the previous element as it is (`DropRepeated.scala:52-59`).
  fn push(&mut self, (element, context): (O, C)) -> Result<ContextStep<(O, C)>, StreamError> {
    let mut observe = || {
      let previous = self.previous.get().and_then(|previous| previous.0.as_ref());
      let repeated = previous.is_some_and(|previous| (self.same)(previous, &element));
      self.previous.replace(Passing(Some(element.clone())), repeated)
    };
    let emitted = if self.catches_panics { StreamError::catching(observe) } else { Ok(observe()) };
    if matches!(emitted, Ok(true)) {
      return Ok(ContextStep::Emit((element, context)));
    }
    let skipped = skip(element, context);
    emitted.map(|_| skipped)
  }

  fn let_panics_unwind(&mut self) -> bool {
    self.catches_panics = false;
    true
  }

  fn restart(&mut self) {
    self.previous.forget();
  }
}

/// `grouped`: the group being filled.
struct Grouped<O, C> {
  size: usize,
  elements: ElementBuffer<O>,
  contexts: ElementBuffer<C>,
}

impl<O, C> Grouped<O, C> {
  fn take_group(&mut self) -> (Vec<O>, Vec<C>) {
    (self.elements.take_all(), self.contexts.take_all())
  }
}

impl<O: Send, C: Send> ContextOperator<(O, C), (Vec<O>, Vec<C>)> for Grouped<O, C> {
  fn push(&mut self, (element, context): (O, C)) -> Result<ContextStep<(Vec<O>, Vec<C>)>, StreamError> {
    self.elements.push_back(element);
    self.contexts.push_back(context);
    Ok(if self.elements.len() == self.size { ContextStep::Emit(self.take_group()) } else { ContextStep::Skip })
  }

  // The stage pulls only on demand, so a group that is not full still has the demand it began with.
  fn finish(&mut self) -> Option<(Vec<O>, Vec<C>)> {
    (!self.elements.is_empty()).then(|| self.take_group())
  }
}

/// `take`: the pairs left.
struct Take {
  left: usize,
}

impl<T> ContextOperator<T, T> for Take {
  fn push(&mut self, pair: T) -> Result<ContextStep<T>, StreamError> {
    self.left -= 1;
    Ok(if self.left == 0 { ContextStep::EmitAndFinish(pair) } else { ContextStep::Emit(pair) })
  }

  fn wants_input(&self) -> bool {
    self.left > 0
  }
}

/// A flow of `(element, context)` pairs whose operators work on the elements
/// (`FlowWithContext[In, CtxIn, Out, CtxOut, Mat]`, with `I = (In, CtxIn)`).
///
/// It wraps a [`Flow`] from `I` to `(Out, Ctx)` and appends one stage per operator. Each operator
/// keeps every context with the element it came with: `map` and `filter` keep it, `mapConcat`
/// copies it to every produced element, and `grouped` collects the contexts of a group.
/// [`from_tuples`](Self::from_tuples) takes any other flow, which then has to do the same.
pub struct FlowWithContext<I, Out, Ctx, Mat = NotUsed> {
  flow: Flow<I, (Out, Ctx), Mat>,
}

impl<I, Out, Ctx, Mat> Clone for FlowWithContext<I, Out, Ctx, Mat> {
  fn clone(&self) -> Self {
    Self { flow: self.flow.clone() }
  }
}

impl<O: Send + 'static, C: Send + 'static> FlowWithContext<(O, C), O, C> {
  /// Passes the pairs through unchanged (`FlowWithContext[In, Ctx]`, `FlowWithContext.scala:29-32`).
  ///
  /// It wraps [`GraphFlow::identity`], so [`via_mat`](Self::via_mat) and the operators add no stage for it.
  #[must_use]
  pub fn identity() -> Self {
    Self { flow: Flow::from_graph(GraphFlow::identity()) }
  }
}

impl<T: Send + 'static, C: Send + 'static> FlowWithContext<T, T, C> {
  /// Pairs every raw element with `extract_context(&element)` (`Source.asSourceWithContext`).
  #[must_use]
  pub fn as_source_with_context(extract_context: impl Fn(&T) -> C + Send + Sync + 'static) -> Self {
    Self {
      flow: Flow::from_function(move |element| {
        let context = extract_context(&element);
        (element, context)
      }),
    }
  }
}

impl<In: Send + 'static, CtxIn: Send + 'static, Out: Send + 'static, CtxOut: Send + 'static, Mat: Send + 'static>
  FlowWithContext<(In, CtxIn), Out, CtxOut, Mat>
{
  /// Wraps a flow of `(element, context)` tuples and keeps its materialized value
  /// (`FlowWithContext.fromTuples`, `FlowWithContext.scala:37`).
  #[must_use]
  pub const fn from_tuples(flow: Flow<(In, CtxIn), (Out, CtxOut), Mat>) -> Self {
    Self { flow }
  }
}

impl<In: Send + 'static, CtxIn: Send + 'static, V: Send + 'static, CtxOut: Send + 'static>
  FlowWithContext<(In, CtxIn), V, CtxOut>
{
  /// Turns the one-to-one flow `flow` over `U` into a context flow: each input pair is
  /// collapsed into `U`, and the context of the output is extracted from it
  /// (`Flow.asFlowWithContext(collapseContext)(extractContext)`).
  #[must_use]
  pub fn as_flow_with_context<U: 'static>(
    flow: impl Fn(U) -> V + Send + Sync + 'static,
    collapse_context: impl Fn(In, CtxIn) -> U + Send + Sync + 'static,
    extract_context: impl Fn(&V) -> CtxOut + Send + Sync + 'static,
  ) -> Self {
    Self::from_tuples(Flow::from_function(move |(element, context)| {
      let value = flow(collapse_context(element, context));
      let context = extract_context(&value);
      (value, context)
    }))
  }
}

impl<I: Send + 'static, O: Send + 'static, C: Send + 'static, Mat: Send + 'static> FlowWithContext<I, O, C, Mat> {
  /// Transforms every element, keeping its context (`map`).
  #[must_use]
  pub fn map<O2: Send + 'static>(self, f: impl Fn(O) -> O2 + Send + Sync + 'static) -> FlowWithContext<I, O2, C, Mat> {
    self.append(MapStage::new(move |(element, context)| (f(element), context)))
  }

  /// Transforms every element with a function that may fail; the supervision strategy decides about
  /// the failure, as about an exception thrown from `map`.
  #[must_use]
  pub fn try_map<O2: Send + 'static>(
    self,
    f: impl Fn(O) -> Result<O2, StreamError> + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat> {
    self.append(MapStage::try_new(move |(element, context)| f(element).map(|mapped| (mapped, context))))
  }

  /// Transforms every context (`mapContext`).
  #[must_use]
  pub fn map_context<C2: Send + 'static>(
    self,
    f: impl Fn(C) -> C2 + Send + Sync + 'static,
  ) -> FlowWithContext<I, O, C2, Mat> {
    self.append(MapStage::new(move |(element, context)| (element, f(context))))
  }

  /// Keeps the pairs whose element satisfies `p` (`filter`).
  #[must_use]
  pub fn filter(self, p: impl Fn(&O) -> bool + Send + Sync + 'static) -> Self {
    self.then(
      "filter",
      move |element, context| if p(&element) { ContextStep::Emit((element, context)) } else { skip(element, context) },
    )
  }

  /// Drops the pairs whose element satisfies `p` (`filterNot`).
  #[must_use]
  pub fn filter_not(self, p: impl Fn(&O) -> bool + Send + Sync + 'static) -> Self {
    self.filter(move |element| !p(element))
  }

  /// Keeps and transforms the elements `f` answers `Some` for (`collect`, `mapOption`).
  #[must_use]
  pub fn collect<O2: Send + 'static>(
    self,
    f: impl Fn(O) -> Option<O2> + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat> {
    self.then("collect", move |element, context| match f(element) {
      | Some(mapped) => ContextStep::Emit((mapped, context)),
      | None => skip((), context),
    })
  }

  /// Transforms elements while `f` answers `Some` and completes at the first `None`
  /// (`collectWhile`).
  #[must_use]
  pub fn collect_while<O2: Send + 'static>(
    self,
    f: impl Fn(O) -> Option<O2> + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat> {
    self.then("collectWhile", move |element, context| match f(element) {
      | Some(mapped) => ContextStep::Emit((mapped, context)),
      | None => {
        release(context);
        ContextStep::Finish
      },
    })
  }

  /// Emits the first element `f` answers `Some` for and completes (`collectFirst`).
  #[must_use]
  pub fn collect_first<O2: Send + 'static>(
    self,
    f: impl Fn(O) -> Option<O2> + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat> {
    self.then("collectFirst", move |element, context| match f(element) {
      | Some(mapped) => ContextStep::EmitAndFinish((mapped, context)),
      | None => skip((), context),
    })
  }

  /// Emits every element `f` produces from one element, each with that element's context,
  /// one per downstream demand (`mapConcat`).
  #[must_use]
  pub fn map_concat<O2: Send + 'static, It>(
    self,
    f: impl Fn(O) -> It + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat>
  where
    It: IntoIterator<Item = O2> + 'static,
    It::IntoIter: Send + 'static,
    C: Clone,
  {
    self.append(MapConcatStage::new(move |(element, context): (O, C)| {
      f(element).into_iter().map(move |element| (element, context.clone()))
    }))
  }

  /// Emits groups of `n` elements with the contexts of the group; the last group may be
  /// shorter (`grouped`).
  ///
  /// # Panics
  ///
  /// Panics when `n` is zero (`require(n > 0)`).
  #[must_use]
  pub fn grouped(self, n: usize) -> FlowWithContext<I, Vec<O>, Vec<C>, Mat> {
    assert!(n > 0, "n must be greater than 0");
    self.append(ContextStage::new("grouped", move || Grouped {
      size: n,
      elements: ElementBuffer::new(),
      contexts: ElementBuffer::new(),
    }))
  }

  /// Emits the first `n` pairs and completes; with nothing left it completes on demand
  /// without pulling upstream (`take`).
  #[must_use]
  pub fn take(self, n: usize) -> Self {
    self.append(ContextStage::new("take", move || Take { left: n }))
  }

  /// Skips the first `n` pairs (`drop`).
  #[must_use]
  pub fn drop(self, n: usize) -> Self {
    self.then_factory("drop", move || {
      let mut left = n;
      move |element, context| {
        if left > 0 {
          left -= 1;
          skip(element, context)
        } else {
          ContextStep::Emit((element, context))
        }
      }
    })
  }

  /// Emits the pairs that arrive within `duration` of the start, then completes (`takeWithin`).
  #[must_use]
  pub fn take_within(self, duration: Duration) -> Self {
    self.append(TakeWithinStage::new(duration))
  }

  /// Drops the pairs that arrive within `duration` of the start (`dropWithin`).
  #[must_use]
  pub fn drop_within(self, duration: Duration) -> Self {
    self.append(DropWithinStage::new(duration))
  }

  /// Emits pairs while `p` holds and completes at the first that fails it, emitting that
  /// one too when `inclusive` (`takeWhile`, `FlowWithContextOps.scala:262-281`).
  #[must_use]
  pub fn take_while(self, p: impl Fn(&O) -> bool + Send + Sync + 'static, inclusive: bool) -> Self {
    self.append(TakeWhileStage::new(move |(element, _): &(O, C)| p(element), inclusive))
  }

  /// Does what [`take_while`](Self::take_while) does with a predicate that may fail. The supervision
  /// strategy decides about its `Err`, as about an exception thrown from `takeWhile`.
  #[must_use]
  pub fn try_take_while<E: Error + Send + Sync + 'static>(
    self,
    p: impl Fn(&O) -> Result<bool, E> + Send + Sync + 'static,
    inclusive: bool,
  ) -> Self {
    self.append(TakeWhileStage::try_new(move |(element, _): &(O, C)| p(element), inclusive))
  }

  /// Emits pairs up to and including the first whose element satisfies `p`, then completes
  /// (`takeUntil`, `FlowWithContextOps.scala:271-272`).
  #[must_use]
  pub fn take_until(self, p: impl Fn(&O) -> bool + Send + Sync + 'static) -> Self {
    self.take_while(move |element| !p(element), true)
  }

  /// Skips pairs while `p` holds (`dropWhile`).
  #[must_use]
  pub fn drop_while(self, p: impl Fn(&O) -> bool + Send + Sync + 'static) -> Self {
    let p: Arc<dyn Fn(&O) -> bool + Send + Sync> = Arc::from(Box::new(p) as Box<dyn Fn(&O) -> bool + Send + Sync>);
    self.then_factory("dropWhile", move || {
      let p = p.clone();
      let mut dropping = true;
      move |element, context| {
        if dropping && p(&element) {
          return skip(element, context);
        }
        dropping = false;
        ContextStep::Emit((element, context))
      }
    })
  }

  /// Skips a pair whose element repeats the previous one, as `same(previous, element)` tells
  /// (`dropRepeated`).
  ///
  /// The previous element is the last one that was compared, also when it was skipped itself. With a
  /// `same` that is not transitive, such as a tolerance, a run of small steps is skipped to its end.
  #[must_use]
  pub fn drop_repeated_with(self, same: impl Fn(&O, &O) -> bool + Send + Sync + 'static) -> Self
  where
    O: Clone,
  {
    let same: SameKeyFn<O> = Arc::from(Box::new(same) as BoxedSameKeyFn<O>);
    self.append(ContextStage::new("dropRepeated", move || DropRepeated {
      same: same.clone(),
      previous: PreviousElement::new(),
      catches_panics: true,
    }))
  }

  /// Skips a pair whose element equals the previous one (`dropRepeated()`).
  #[must_use]
  pub fn drop_repeated(self) -> Self
  where
    O: Clone + PartialEq,
  {
    self.drop_repeated_with(|previous, element| previous == element)
  }

  /// Fails the stream with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when
  /// more than `max` pairs arrive (`limit`).
  #[must_use]
  pub fn limit(self, max: i64) -> Self {
    self.limit_weighted(max, |_| 1)
  }

  /// Fails the stream with [`StreamLimitReachedError`](crate::kernel::error::StreamLimitReachedError) when
  /// the costs `cost(element)` add up to more than `max`; the pairs within the limit are emitted first
  /// (`limitWeighted`).
  #[must_use]
  pub fn limit_weighted(self, max: i64, cost: impl Fn(&O) -> i64 + Send + Sync + 'static) -> Self {
    self.append(LimitWeightedStage::new(max, move |(element, _): &(O, C)| cost(element)))
  }

  /// Limits the rate to `elements` pairs in the time `per`, and holds a pair back until its turn has come
  /// (`throttle(elements, per)`, `FlowWithContextOps.scala:478-479`).
  ///
  /// The tokens of 100 milliseconds, but at least one, may be saved up and spent at once.
  ///
  /// # Errors
  ///
  /// Returns a [`ThrottleRateError`] unless both arguments are positive and the rate is at most one
  /// pair in a nanosecond (`Throttle.scala:46-48`).
  pub fn throttle(self, elements: i32, per: Duration) -> Result<Self, ThrottleRateError> {
    self.throttle_with_burst(elements, per, ThrottleRate::AUTOMATIC_MAXIMUM_BURST, ThrottleMode::Shaping)
  }

  /// Limits the rate as [`throttle`](Self::throttle) does, with up to `maximum_burst` pairs saved up, or
  /// the automatic burst of `throttle` if it is -1 (`FlowWithContextOps.scala:486-487`).
  ///
  /// With [`ThrottleMode::Enforcing`] a pair above the rate fails the stream with a
  /// [`RateExceededError`](super::throttle::RateExceededError), whatever the supervision strategy is.
  ///
  /// # Errors
  ///
  /// Fails as `throttle` does, and for a burst below -1 with `Enforcing`. With `Shaping` such a burst
  /// fails the start of the stream (`Throttle.scala:59-63`).
  pub fn throttle_with_burst(
    self,
    elements: i32,
    per: Duration,
    maximum_burst: i32,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    self.throttle_weighted_with_burst(elements, per, maximum_burst, |_| 1, mode)
  }

  /// Limits the costs `cost_calculation(element)` to `cost` in the time `per`, as
  /// [`throttle`](Self::throttle) limits the pairs (`FlowWithContextOps.scala:494-495`).
  ///
  /// # Errors
  ///
  /// Fails as `throttle` does.
  pub fn throttle_weighted(
    self,
    cost: i32,
    per: Duration,
    cost_calculation: impl Fn(&O) -> i32 + Send + Sync + 'static,
  ) -> Result<Self, ThrottleRateError> {
    let burst = ThrottleRate::AUTOMATIC_MAXIMUM_BURST;
    self.throttle_weighted_with_burst(cost, per, burst, cost_calculation, ThrottleMode::Shaping)
  }

  /// Limits the costs as [`throttle_weighted`](Self::throttle_weighted) does, with the burst and the mode
  /// of [`throttle_with_burst`](Self::throttle_with_burst) (`FlowWithContextOps.scala:502-508`).
  ///
  /// The supervision strategy decides about a panic of `cost_calculation`, but a negative cost always
  /// fails the stream.
  ///
  /// # Errors
  ///
  /// Fails as `throttle_with_burst` does.
  pub fn throttle_weighted_with_burst(
    self,
    cost: i32,
    per: Duration,
    maximum_burst: i32,
    cost_calculation: impl Fn(&O) -> i32 + Send + Sync + 'static,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    let cost_of_pair = move |(element, _): &(O, C)| Ok(cost_calculation(element));
    Ok(self.append(ThrottleStage::new(cost, per, maximum_burst, cost_of_pair, mode)?))
  }

  /// Does what [`throttle_weighted_with_burst`](Self::throttle_weighted_with_burst) does with a cost
  /// calculation that may fail. The supervision strategy decides about its `Err`, as about an exception
  /// thrown from `costCalculation`.
  ///
  /// # Errors
  ///
  /// Fails as `throttle_with_burst` does.
  pub fn try_throttle_weighted_with_burst<E: Error + Send + Sync + 'static>(
    self,
    cost: i32,
    per: Duration,
    maximum_burst: i32,
    cost_calculation: impl Fn(&O) -> Result<i32, E> + Send + Sync + 'static,
    mode: ThrottleMode,
  ) -> Result<Self, ThrottleRateError> {
    let cost_of_pair = move |(element, _): &(O, C)| cost_calculation(element);
    Ok(self.append(ThrottleStage::try_new(cost, per, maximum_burst, cost_of_pair, mode)?))
  }

  /// Maps every failure that reaches this point, from upstream or an earlier operator
  /// (`mapError`).
  #[must_use]
  pub fn map_error(self, f: impl Fn(StreamError) -> StreamError + Send + Sync + 'static) -> Self {
    self.append(MapErrorStage::new(move |error| Some(f(error.clone()))))
  }

  /// Logs each element via [`fmt::Display`], without its context, and the completion, the failure and
  /// the cancellation of the stream (`log`, `FlowWithContextOps.scala:453-457`).
  #[must_use]
  pub fn log(self, name: impl Into<String>) -> Self
  where
    O: fmt::Display,
  {
    self.append(Self::log_stage(name, |element: &O| format!("{element}")))
  }

  /// Logs what `extract` makes of each element (`log(name, extract)`). The supervision strategy
  /// decides about a panic of `extract`.
  #[must_use]
  pub fn log_with_extract<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&O) -> U + Send + Sync + 'static,
  ) -> Self {
    self.append(Self::log_stage(name, extract))
  }

  /// Logs what `extract` makes of each element. The supervision strategy decides about its `Err`, as
  /// about an exception thrown from the `extract` of `log`.
  #[must_use]
  pub fn try_log_with_extract<U: fmt::Display, E: Error + Send + Sync + 'static>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&O) -> Result<U, E> + Send + Sync + 'static,
  ) -> Self {
    self.append(LogStage::try_with_extract(name, move |(element, _): &(O, C)| extract(element)))
  }

  /// Logs each element with the logger `adapter` (`log(name)(log)`).
  #[must_use]
  pub fn log_with_adapter(self, name: impl Into<String>, adapter: LogPublisher) -> Self
  where
    O: fmt::Display,
  {
    self.append(Self::log_stage(name, |element: &O| format!("{element}")).with_adapter(adapter))
  }

  /// Logs what `extract` makes of each element with the logger `adapter` (`log(name, extract)(log)`).
  #[must_use]
  pub fn log_with_extract_and_adapter<U: fmt::Display>(
    self,
    name: impl Into<String>,
    extract: impl Fn(&O) -> U + Send + Sync + 'static,
    adapter: LogPublisher,
  ) -> Self {
    self.append(Self::log_stage(name, extract).with_adapter(adapter))
  }

  /// Runs the elements through the one-to-one flow `flow` and pairs its outputs with the
  /// contexts in order (`unsafeDataVia`); `flow` must emit exactly one element per element.
  #[must_use]
  pub fn unsafe_data_via<O2: Send + 'static>(
    self,
    flow: impl Fn(O) -> O2 + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C, Mat> {
    self.map(flow)
  }

  /// Runs the defined elements through `flow` and keeps `None` elements with their context
  /// (`FlowWithContext.unsafeOptionalDataVia`).
  #[must_use]
  pub fn unsafe_optional_data_via<V: Send + 'static, O2: Send + 'static>(
    self,
    flow: impl Fn(V) -> O2 + Send + Sync + 'static,
  ) -> FlowWithContext<I, Option<O2>, C, Mat>
  where
    O: Into<Option<V>>,
  {
    self.map(move |element: O| element.into().map(&flow))
  }

  /// Appends the context flow `next` and keeps the materialized value of this flow (`via`).
  #[must_use]
  pub fn via<O2: Send + 'static, C2: Send + 'static, Mat2: Send + 'static>(
    self,
    next: FlowWithContext<(O, C), O2, C2, Mat2>,
  ) -> FlowWithContext<I, O2, C2, Mat> {
    self.via_mat(next, Keep::left)
  }

  /// Appends the context flow `next` and combines both materialized values (`viaMat`).
  #[must_use]
  pub fn via_mat<O2: Send + 'static, C2: Send + 'static, Mat2: Send + 'static, Mat3: Send + 'static>(
    self,
    next: FlowWithContext<(O, C), O2, C2, Mat2>,
    combine: impl Fn(Mat, Mat2) -> Mat3 + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C2, Mat3> {
    FlowWithContext { flow: self.flow.via_mat(next.flow, combine) }
  }

  /// Replaces the attributes of this flow (`withAttributes`, `FlowWithContext.scala:170-171`,
  /// `SourceWithContext.scala:141-142`).
  #[must_use]
  pub fn with_attributes(self, attributes: Attributes) -> Self {
    Self { flow: self.flow.with_attributes(attributes) }
  }

  /// Transforms the materialized value of this flow (`mapMaterializedValue`).
  #[must_use]
  pub fn map_materialized_value<Mat2: Send + 'static>(
    self,
    f: impl Fn(Mat) -> Mat2 + Send + Sync + 'static,
  ) -> FlowWithContext<I, O, C, Mat2> {
    FlowWithContext { flow: self.flow.map_materialized_value(f) }
  }

  /// Sends every element to `sink` too. A slow `sink` holds the stream back, and a cancelled one
  /// cancels it (`alsoTo`).
  #[must_use]
  pub fn also_to<Mat2: Send + 'static>(self, sink: Sink<O, Mat2>) -> Self
  where
    O: Clone,
    C: Clone,
  {
    self.also_to_part(|(element, _)| element, sink)
  }

  /// Sends every context to `sink` too, like [`also_to`](Self::also_to) (`alsoToContext`).
  #[must_use]
  pub fn also_to_context<Mat2: Send + 'static>(self, sink: Sink<C, Mat2>) -> Self
  where
    O: Clone,
    C: Clone,
  {
    self.also_to_part(|(_, context)| context, sink)
  }

  /// Sends the elements to `sink` too. A slow `sink` misses elements, and the end of `sink` does not
  /// end the stream (`wireTap`).
  #[must_use]
  pub fn wire_tap<Mat2: Send + 'static>(self, sink: Sink<O, Mat2>) -> Self
  where
    O: Clone,
    C: Clone,
  {
    Self { flow: self.flow.wire_tap(Self::part_sink(|(element, _)| element, sink)) }
  }

  /// Sends the contexts to `sink` too, like [`wire_tap`](Self::wire_tap) (`wireTapContext`).
  #[must_use]
  pub fn wire_tap_context<Mat2: Send + 'static>(self, sink: Sink<C, Mat2>) -> Self
  where
    O: Clone,
    C: Clone,
  {
    Self { flow: self.flow.wire_tap(Self::part_sink(|(_, context)| context, sink)) }
  }

  /// Returns the flow of `(element, context)` tuples (`asFlow`, `asSource`).
  #[must_use]
  pub fn as_flow(self) -> Flow<I, (O, C), Mat> {
    self.flow
  }

  /// The sink that feeds `sink` with the `part` of each pair (`Sink.contramapImpl`).
  fn part_sink<S: Send + 'static, Mat2: Send + 'static>(
    part: impl Fn((O, C)) -> S + Send + Sync + 'static,
    sink: Sink<S, Mat2>,
  ) -> Sink<(O, C), Mat2> {
    Flow::from_function(part).to_mat(sink, Keep::right)
  }

  /// Appends a broadcast, whose second outlet feeds `sink` with the `part` of each pair (`alsoToGraph`,
  /// `Flow.scala:3920-3926`).
  fn also_to_part<S: Send + 'static, Mat2: Send + 'static>(
    self,
    part: impl Fn((O, C)) -> S + Send + Sync + 'static,
    sink: Sink<S, Mat2>,
  ) -> Self
  where
    O: Clone,
    C: Clone,
  {
    let side = Self::part_sink(part, sink);
    let graph = GraphFragment::new(move |builder| {
      let ports = builder.add(Broadcast::<(O, C)>::eager_pair());
      let (inlet, value) = side.graph().add_to(builder)?;
      builder.discard(value)?;
      builder.connect(ports.outlets()[1], inlet)?;
      Ok((FlowShape::new(ports.inlet(), ports.outlets()[0]), builder.not_used()))
    });
    Self { flow: self.flow.via(Flow::from_graph(graph)) }
  }

  /// The stage that logs what `extract` makes of the element of each pair.
  fn log_stage<U: fmt::Display>(
    name: impl Into<String>,
    extract: impl Fn(&O) -> U + Send + Sync + 'static,
  ) -> LogStage<(O, C)> {
    LogStage::with_extract(name, move |(element, _): &(O, C)| extract(element))
  }

  /// Appends one stage.
  fn append<O2: Send + 'static, C2: Send + 'static>(
    self,
    stage: impl TypedFlowStage<In = (O, C), Out = (O2, C2)>,
  ) -> FlowWithContext<I, O2, C2, Mat> {
    FlowWithContext { flow: self.flow.via_stage(stage) }
  }

  /// Appends a stage that runs a new step function in each materialization.
  fn then_factory<O2: Send + 'static, C2: Send + 'static, F>(
    self,
    name: &'static str,
    make_step: impl Fn() -> F + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C2, Mat>
  where
    F: FnMut(O, C) -> ContextStep<(O2, C2)> + Send + 'static,
  {
    self.append(ContextStage::new(name, move || EachPair { step: make_step(), catches_panics: true }))
  }

  fn then<O2: Send + 'static, C2: Send + 'static>(
    self,
    name: &'static str,
    step: impl Fn(O, C) -> ContextStep<(O2, C2)> + Send + Sync + 'static,
  ) -> FlowWithContext<I, O2, C2, Mat> {
    let step = Arc::new(step);
    self.then_factory(name, move || {
      let step = step.clone();
      move |element, context| step(element, context)
    })
  }
}
