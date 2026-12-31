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

//! Reusable source blueprint usable both as a primary [`SourceStage`] and as an alternative source
//! returned by a `recoverWith` handler (`Ops.scala:2375-2435`).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::{
  future::Future,
  iter,
  task::{Context, Poll, Waker},
};

use fraktor_stream_domain::{lifecycle::IteratorCompletion, supervision::SupervisionDirective};

use crate::kernel::{
  async_map::StageFuture,
  error::StreamError,
  operators::{lazy_future_unfold::FutureSource, SourceStage},
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::Arc,
  traversal::NotUsed,
};

type ElementIter<T> = Box<dyn Iterator<Item = T> + Send>;
type ResultIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;
type BoxedVecFactory<T> = Box<dyn Fn() -> Vec<T> + Send + Sync>;
type VecFactory<T> = Arc<dyn Fn() -> Vec<T> + Send + Sync>;
type BoxedResultIterFactory<T> = Box<dyn Fn() -> ResultIter<T> + Send + Sync>;
type ElementIterFactory<T> = Arc<dyn Fn() -> ElementIter<T> + Send + Sync>;
type BoxedFutureFactory<T> = Box<dyn Fn() -> StageFuture<T> + Send + Sync>;
type FutureFactory<T> = Arc<dyn Fn() -> StageFuture<T> + Send + Sync>;
type ResultIterFactory<T> = Arc<dyn Fn() -> ResultIter<T> + Send + Sync>;

/// Per-materialization alternative source instance.
pub(crate) enum RecoverSourceKind<T> {
  /// `Source.empty`: completes the stage without counting an attempt.
  Empty,
  /// `Source.single` / iterable sources: emitted directly without counting an attempt.
  Presented(ElementIter<T>),
  /// `Source.failed`: counts an attempt and recovers again from its failure.
  Failed(StreamError),
  /// Any other source graph: counts an attempt and is run element by element; its failure is
  /// recovered again.
  Switched(ResultIter<T>),
  /// `Source.future` of a future that is not complete: counts an attempt and is run as a source of
  /// its own; its failure is recovered again.
  Pending(StageFuture<T>),
  /// A source graph whose materialization fails: counts an attempt and fails the stage.
  MaterializationFailure(StreamError),
}

enum BlueprintKind<T> {
  Empty,
  Finite(VecFactory<T>),
  Presented(ElementIterFactory<T>),
  Failed(StreamError),
  Switched(ResultIterFactory<T>),
  Future(FutureFactory<T>),
  MaterializationFailure(StreamError),
}

impl<T> Clone for BlueprintKind<T> {
  fn clone(&self) -> Self {
    match self {
      | Self::Empty => Self::Empty,
      | Self::Finite(factory) => Self::Finite(factory.clone()),
      | Self::Presented(factory) => Self::Presented(factory.clone()),
      | Self::Failed(err) => Self::Failed(err.clone()),
      | Self::Switched(factory) => Self::Switched(factory.clone()),
      | Self::Future(factory) => Self::Future(factory.clone()),
      | Self::MaterializationFailure(err) => Self::MaterializationFailure(err.clone()),
    }
  }
}

/// A reusable source blueprint for both primary streams and `recoverWith` / `recoverWithRetries`.
pub struct RecoverSource<T> {
  kind: BlueprintKind<T>,
}

impl<T> Clone for RecoverSource<T> {
  fn clone(&self) -> Self {
    Self { kind: self.kind.clone() }
  }
}

impl<T: Send + 'static> RecoverSource<T> {
  /// `Source.empty`.
  #[must_use]
  pub const fn empty() -> Self {
    Self { kind: BlueprintKind::Empty }
  }

  /// `Source.single(element)`.
  #[must_use]
  pub fn single(element: T) -> Self
  where
    T: Clone + Sync,
  {
    let boxed: BoxedVecFactory<T> = Box::new(move || vec![element.clone()]);
    Self { kind: BlueprintKind::Finite(Arc::from(boxed)) }
  }

  /// `Source(elements)`: an iterable source emitted in order.
  #[must_use]
  pub fn from_vec(elements: Vec<T>) -> Self
  where
    T: Clone + Sync,
  {
    let elements = Arc::new(elements);
    let boxed: BoxedVecFactory<T> = Box::new(move || elements.iter().cloned().collect());
    Self { kind: BlueprintKind::Finite(Arc::from(boxed)) }
  }

  /// `Source.fromIterator(() => Iterator)`: creates a fresh iterator on every materialization or
  /// recovery switch.
  #[must_use]
  pub fn from_iterator<I>(factory: impl Fn() -> I + Send + Sync + 'static) -> Self
  where
    I: Iterator<Item = T> + Send + 'static,
  {
    let boxed: Box<dyn Fn() -> ElementIter<T> + Send + Sync> = Box::new(move || Box::new(factory()) as ElementIter<T>);
    Self { kind: BlueprintKind::Presented(Arc::from(boxed)) }
  }

  /// `Source.failed(error)`.
  #[must_use]
  pub const fn failed(error: StreamError) -> Self {
    Self { kind: BlueprintKind::Failed(error) }
  }

  /// A composed source graph factory (for example `Source(list).map(f)`) run element by element;
  /// the first `Err` fails it.
  #[must_use]
  pub fn from_graph<I>(factory: impl Fn() -> I + Send + Sync + 'static) -> Self
  where
    I: Iterator<Item = Result<T, StreamError>> + Send + 'static,
  {
    let boxed: Box<dyn Fn() -> ResultIter<T> + Send + Sync> = Box::new(move || Box::new(factory()) as ResultIter<T>);
    Self { kind: BlueprintKind::Switched(Arc::from(boxed)) }
  }

  /// `Source.future(create())`: `create` makes a fresh future on every materialization or recovery
  /// switch.
  ///
  /// As an alternative, a future that is ready at once gives its element without counting an attempt,
  /// and its failure is recovered again. A future that is not ready is run as a source of its own.
  #[must_use]
  pub fn future<F>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: Future<Output = Result<T, StreamError>> + Send + 'static,
  {
    let boxed: BoxedFutureFactory<T> = Box::new(move || Box::pin(create()));
    Self { kind: BlueprintKind::Future(Arc::from(boxed)) }
  }

  /// A source graph whose materialization fails with `error` (`createLogic` throws).
  #[must_use]
  pub const fn failing_materialization(error: StreamError) -> Self {
    Self { kind: BlueprintKind::MaterializationFailure(error) }
  }

  pub(crate) fn materialize_kind(&self) -> Result<RecoverSourceKind<T>, StreamError> {
    match &self.kind {
      | BlueprintKind::Empty => Ok(RecoverSourceKind::Empty),
      | BlueprintKind::Finite(factory) => {
        StreamError::catching(|| Box::new(factory().into_iter()) as ElementIter<T>).map(RecoverSourceKind::Presented)
      },
      | BlueprintKind::Presented(factory) => StreamError::catching(|| factory()).map(RecoverSourceKind::Presented),
      | BlueprintKind::Failed(err) => Ok(RecoverSourceKind::Failed(err.clone())),
      | BlueprintKind::Switched(factory) => StreamError::catching(|| factory()).map(RecoverSourceKind::Switched),
      | BlueprintKind::Future(factory) => StreamError::catching(|| factory()).map(Self::read_future),
      | BlueprintKind::MaterializationFailure(err) => Ok(RecoverSourceKind::MaterializationFailure(err.clone())),
    }
  }

  /// Reads the future once without waiting for it (`futureSource.future.value`, `Ops.scala:2387-2395`).
  /// The source that a pending one becomes polls it again with a waker of its own.
  fn read_future(mut future: StageFuture<T>) -> RecoverSourceKind<T> {
    let mut context = Context::from_waker(Waker::noop());
    match StreamError::catching(|| future.as_mut().poll(&mut context)) {
      | Ok(Poll::Ready(Ok(element))) => RecoverSourceKind::Presented(Box::new(iter::once(element))),
      | Ok(Poll::Ready(Err(error))) | Err(error) => RecoverSourceKind::Failed(error),
      | Ok(Poll::Pending) => RecoverSourceKind::Pending(future),
    }
  }
}

struct FiniteOutHandler<T> {
  items: VecDeque<T>,
}

impl<T: Send + 'static> OutHandler for FiniteOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(element) = self.items.pop_front() else {
      cx.complete_stage();
      return Ok(());
    };
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
    if self.items.is_empty() {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct IterOutHandler<T> {
  factory: ResultIterFactory<T>,
  iter: Option<ResultIter<T>>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<T> IterOutHandler<T> {
  fn new(factory: ResultIterFactory<T>, decider: SupervisionDecider) -> Self {
    let catches_panics = !decider.is_stopping();
    Self { factory, iter: None, decider, catches_panics }
  }

  fn supervised<R>(catches_panics: bool, call: impl FnOnce() -> R) -> Result<R, StreamError> {
    if catches_panics {
      StreamError::catching(call)
    } else {
      Ok(call())
    }
  }
}

impl<T: Send + 'static> OutHandler for IterOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut retried = false;
    loop {
      if self.iter.is_none() {
        match Self::supervised(self.catches_panics, || (self.factory)()) {
          | Ok(iter) => self.iter = Some(iter),
          | Err(err) => {
            if retried {
              cx.fail_stage(err);
              return Ok(());
            }
            match self.decider.decide(&err) {
              | SupervisionDirective::Stop => {
                cx.fail_stage(err);
                return Ok(());
              },
              | SupervisionDirective::Resume => {
                cx.complete_stage();
                return Ok(());
              },
              | SupervisionDirective::Restart => {
                retried = true;
                continue;
              },
            }
          },
        }
      }
      let Some(iter) = self.iter.as_mut() else {
        continue;
      };
      match Self::supervised(self.catches_panics, || iter.next()) {
        | Ok(Some(Ok(element))) => {
          cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
          // A hint is optional. A failed probe leaves exhaustion unknown until the next pull.
          let upper = StreamError::catching(|| iter.size_hint().1).unwrap_or(None);
          if IteratorCompletion::after_push(upper) == IteratorCompletion::Complete {
            cx.complete_stage();
          }
          return Ok(());
        },
        | Ok(Some(Err(err))) => {
          cx.fail_stage(err);
          return Ok(());
        },
        | Ok(None) => {
          cx.complete_stage();
          return Ok(());
        },
        | Err(panic_err) => {
          if retried {
            cx.fail_stage(panic_err);
            return Ok(());
          }
          match self.decider.decide(&panic_err) {
            | SupervisionDirective::Stop => {
              cx.fail_stage(panic_err);
              return Ok(());
            },
            | SupervisionDirective::Resume => {
              retried = true;
              continue;
            },
            | SupervisionDirective::Restart => {
              self.iter = None;
              retried = true;
              continue;
            },
          }
        },
      }
    }
  }
}

impl<T: Send + 'static> SourceStage for RecoverSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("recoverSource");
    logic.set_attributes(cx.inherited());
    let decider = cx.inherited().supervision_decider();
    match &self.kind {
      | BlueprintKind::Empty => {
        logic.set_out_handler(0, Box::new(FiniteOutHandler::<T> { items: VecDeque::new() }));
        logic.set_pre_start(|cx| {
          cx.complete_stage();
          Ok(())
        });
      },
      | BlueprintKind::Finite(factory) => {
        let items = VecDeque::from(StreamError::catching(|| factory())?);
        if items.is_empty() {
          logic.set_pre_start(|cx| {
            cx.complete_stage();
            Ok(())
          });
        }
        logic.set_out_handler(0, Box::new(FiniteOutHandler { items }));
      },
      | BlueprintKind::Failed(err) => {
        let err = err.clone();
        // The stage fails before its first pull, but every port needs a handler.
        logic.set_out_handler(0, Box::new(FiniteOutHandler::<T> { items: VecDeque::new() }));
        logic.set_pre_start(move |cx| {
          cx.fail_stage(err);
          Ok(())
        });
      },
      | BlueprintKind::MaterializationFailure(err) => return Err(err.clone()),
      | BlueprintKind::Future(factory) => {
        let factory = factory.clone();
        return FutureSource::new(move || factory()).create_logic_and_materialized_value(out_conn, cx);
      },
      | BlueprintKind::Presented(factory) => {
        let factory = factory.clone();
        let boxed: BoxedResultIterFactory<T> = Box::new(move || Box::new(factory().map(Ok)) as ResultIter<T>);
        let result_factory: ResultIterFactory<T> = Arc::from(boxed);
        logic.set_silent_stop_on_pull(decider.is_stopping());
        logic.set_out_handler(0, Box::new(IterOutHandler::new(result_factory, decider)));
      },
      | BlueprintKind::Switched(factory) => {
        logic.set_silent_stop_on_pull(decider.is_stopping());
        logic.set_out_handler(0, Box::new(IterOutHandler::new(factory.clone(), decider)));
      },
    }
    Ok((logic, NotUsed))
  }
}
