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

use alloc::{boxed::Box, vec, vec::Vec};
use core::iter;

use super::SourceStage;
use crate::kernel::{
  error::StreamError,
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

type ElementIter<T> = Box<dyn Iterator<Item = T> + Send>;
type ResultIter<T> = Box<dyn Iterator<Item = Result<T, StreamError>> + Send>;
type ElementIterFactory<T> = Arc<dyn Fn() -> ElementIter<T> + Send + Sync>;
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
  /// A source graph whose materialization fails: counts an attempt and fails the stage.
  MaterializationFailure(StreamError),
}

enum BlueprintKind<T> {
  Empty,
  Presented(ElementIterFactory<T>),
  Failed(StreamError),
  Switched(ResultIterFactory<T>),
  MaterializationFailure(StreamError),
}

impl<T> Clone for BlueprintKind<T> {
  fn clone(&self) -> Self {
    match self {
      | Self::Empty => Self::Empty,
      | Self::Presented(factory) => Self::Presented(factory.clone()),
      | Self::Failed(err) => Self::Failed(err.clone()),
      | Self::Switched(factory) => Self::Switched(factory.clone()),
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
    Self::from_iterator(move || iter::once(element.clone()))
  }

  /// `Source(elements)`: an iterable source emitted in order.
  #[must_use]
  pub fn from_vec(elements: Vec<T>) -> Self
  where
    T: Clone + Sync,
  {
    let elements = Arc::new(elements);
    Self::from_iterator(move || {
      let cloned: Vec<T> = elements.iter().cloned().collect();
      cloned.into_iter()
    })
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

  /// A source graph whose materialization fails with `error` (`createLogic` throws).
  #[must_use]
  pub const fn failing_materialization(error: StreamError) -> Self {
    Self { kind: BlueprintKind::MaterializationFailure(error) }
  }

  pub(crate) fn materialize_kind(&self) -> Result<RecoverSourceKind<T>, StreamError> {
    match &self.kind {
      | BlueprintKind::Empty => Ok(RecoverSourceKind::Empty),
      | BlueprintKind::Presented(factory) => StreamError::catching(|| factory()).map(RecoverSourceKind::Presented),
      | BlueprintKind::Failed(err) => Ok(RecoverSourceKind::Failed(err.clone())),
      | BlueprintKind::Switched(factory) => StreamError::catching(|| factory()).map(RecoverSourceKind::Switched),
      | BlueprintKind::MaterializationFailure(err) => Ok(RecoverSourceKind::MaterializationFailure(err.clone())),
    }
  }
}

struct IterOutHandler<T> {
  iter: ResultIter<T>,
  peeked: Option<T>,
}

impl<T: Send + 'static> IterOutHandler<T> {
  fn next_item(&mut self) -> Option<Result<T, StreamError>> {
    match StreamError::catching(|| self.iter.next()) {
      | Ok(item) => item,
      | Err(panic) => Some(Err(panic)),
    }
  }
}

impl<T: Send + 'static> OutHandler for IterOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = match self.peeked.take() {
      | Some(element) => element,
      | None => match self.next_item() {
        | Some(Ok(element)) => element,
        | Some(Err(err)) => {
          cx.fail_stage(err);
          return Ok(());
        },
        | None => {
          cx.complete_stage();
          return Ok(());
        },
      },
    };
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
    match self.next_item() {
      | Some(Ok(next)) => self.peeked = Some(next),
      | Some(Err(err)) => cx.fail_stage(err),
      | None => cx.complete_stage(),
    }
    Ok(())
  }
}

impl<T: Send + 'static> SourceStage for RecoverSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let kind = self.materialize_kind()?;
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("recoverSource");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    match kind {
      | RecoverSourceKind::Empty => {
        logic.set_pre_start(|cx| {
          cx.complete_stage();
          Ok(())
        });
      },
      | RecoverSourceKind::Failed(err) => {
        logic.set_pre_start(move |cx| {
          cx.fail_stage(err);
          Ok(())
        });
      },
      | RecoverSourceKind::MaterializationFailure(err) => return Err(err),
      | RecoverSourceKind::Presented(iter) => {
        let mapped: ResultIter<T> = Box::new(iter.map(Ok));
        logic.set_out_handler(0, Box::new(IterOutHandler { iter: mapped, peeked: None }));
      },
      | RecoverSourceKind::Switched(iter) => {
        logic.set_out_handler(0, Box::new(IterOutHandler { iter, peeked: None }));
      },
    }
    Ok((logic, NotUsed))
  }
}
