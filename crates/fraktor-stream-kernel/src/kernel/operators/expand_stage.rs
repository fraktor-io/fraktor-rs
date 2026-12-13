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

//! `expand` / `extrapolate` operator (`Ops.scala:1219-1319`, `Flow.scala:2555-2593`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{ExpandIter, Expander, ExtrapolationExpander, FlowStage, IteratorExpander, SharedCore};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

fn caught<Out, E>(item: Result<Out, E>) -> Result<Out, StreamError>
where
  E: Error + Send + Sync + 'static,
{
  item.map_err(StreamError::from_error)
}

/// Replays an iterator derived from the last upstream element while downstream is faster.
///
/// The iterator of an element replaces the current one as soon as the element arrives; with
/// [`extrapolate`](Self::extrapolate) the element itself is emitted first.
pub struct ExpandStage<In, Out> {
  expander: Box<dyn Expander<In, Out>>,
  initial: Option<In>,
  attributes: Attributes,
}

impl<In: Send + 'static, Out: Send + 'static> ExpandStage<In, Out> {
  /// `expand(expander)`: a panic of `expander` or of its iterator is supervised.
  #[must_use]
  pub fn new<I>(mut expander: impl FnMut(In) -> I + Send + 'static) -> Self
  where
    I: IntoIterator<Item = Out>,
    I::IntoIter: Send + 'static,
  {
    let expander =
      move |elem| StreamError::catching(|| Box::new(expander(elem).into_iter().map(Ok)) as ExpandIter<Out>);
    Self::from_expander(Box::new(IteratorExpander::new(Box::new(expander))), None)
  }

  /// `try_expand(expander)`: an `Err` of `expander` or of its iterator is supervised like a
  /// thrown exception.
  #[must_use]
  pub fn try_new<I, E>(mut expander: impl FnMut(In) -> Result<I, E> + Send + 'static) -> Self
  where
    I: IntoIterator<Item = Result<Out, E>>,
    I::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    let expander = move |elem| match StreamError::catching(|| expander(elem).map(|iter| iter.into_iter())) {
      | Ok(Ok(iter)) => Ok(Box::new(iter.map(caught)) as ExpandIter<Out>),
      | Ok(Err(error)) => Err(StreamError::from_error(error)),
      | Err(panic) => Err(panic),
    };
    Self::from_expander(Box::new(IteratorExpander::new(Box::new(expander))), None)
  }

  fn from_expander(expander: Box<dyn Expander<In, Out>>, initial: Option<In>) -> Self {
    Self { expander, initial, attributes: Attributes::none() }
  }

  /// Adds `attributes` (for example a supervision strategy) to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<T: Clone + Send + 'static> ExpandStage<T, T> {
  /// `extrapolate(extrapolator, initial)`: emits each element, then `extrapolator(element)` while
  /// upstream is slower; `initial` is treated as an element prepended to upstream.
  #[must_use]
  pub fn extrapolate<I>(mut extrapolator: impl FnMut(&T) -> I + Send + 'static, initial: Option<T>) -> Self
  where
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'static,
  {
    let extrapolator = move |elem: &T| Ok(Box::new(extrapolator(elem).into_iter().map(Ok)) as ExpandIter<T>);
    Self::from_expander(Box::new(ExtrapolationExpander::new(Box::new(extrapolator))), initial)
  }

  /// `try_extrapolate(extrapolator, initial)`: an `Err` of `extrapolator` or of its iterator is
  /// supervised like a thrown exception.
  #[must_use]
  pub fn try_extrapolate<I, E>(
    mut extrapolator: impl FnMut(&T) -> Result<I, E> + Send + 'static,
    initial: Option<T>,
  ) -> Self
  where
    I: IntoIterator<Item = Result<T, E>>,
    I::IntoIter: Send + 'static,
    E: Error + Send + Sync + 'static,
  {
    let extrapolator = move |elem: &T| match extrapolator(elem) {
      | Ok(iter) => Ok(Box::new(iter.into_iter().map(caught)) as ExpandIter<T>),
      | Err(error) => Err(StreamError::from_error(error)),
    };
    Self::from_expander(Box::new(ExtrapolationExpander::new(Box::new(extrapolator))), initial)
  }
}

struct ExpandCore<In, Out> {
  expander: Box<dyn Expander<In, Out>>,
  decider: SupervisionDecider,
  /// Element read ahead by `has_next` (Pekko's `iterator.hasNext`).
  peeked: Option<Out>,
  expanded: bool,
}

impl<In: Send + 'static, Out: Send + 'static> ExpandCore<In, Out> {
  fn has_next(&mut self) -> Result<bool, StreamError> {
    if self.peeked.is_some() {
      return Ok(true);
    }
    match self.expander.next() {
      | Some(Ok(elem)) => {
        self.peeked = Some(elem);
        Ok(true)
      },
      | Some(Err(error)) => Err(error),
      | None => Ok(false),
    }
  }

  fn push_next(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.peeked.take() {
      | Some(elem) => cx.push(OUT, elem).map_err(StreamError::from_protocol),
      | None => Err(StreamError::from_message("expand pushed without a next element")),
    }
  }

  fn restart_state(&mut self) {
    self.expander.clear();
    self.peeked = None;
    self.expanded = false;
  }

  fn pull_if_open(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn accept(&mut self, cx: &mut StageContext<'_>, elem: In) -> Result<(), StreamError> {
    if let Err(error) = self.expander.expand(elem) {
      match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          return Ok(());
        },
        | SupervisionOutcome::DropAndPull => {},
        | SupervisionOutcome::ResetAndPull => self.restart_state(),
      }
      return Self::pull_if_open(cx);
    }
    self.peeked = None;
    match self.has_next() {
      | Ok(true) => {
        if cx.is_available_out(OUT) {
          self.expanded = true;
          cx.pull(IN).map_err(StreamError::from_protocol)?;
          self.push_next(cx)
        } else {
          self.expanded = false;
          Ok(())
        }
      },
      | Ok(false) => cx.pull(IN).map_err(StreamError::from_protocol),
      | Err(error) => self.on_iterator_failure(cx, error),
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.has_next() {
      | Ok(true) if !self.expanded => Ok(()),
      | Ok(_) => {
        cx.complete_stage();
        Ok(())
      },
      | Err(error) => self.on_iterator_failure(cx, error),
    }
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.has_next() {
      | Ok(true) if self.expanded => self.push_next(cx),
      | Ok(true) => {
        self.expanded = true;
        if cx.is_closed_in(IN) {
          self.push_next(cx)?;
          cx.complete_stage();
          Ok(())
        } else {
          // Pulling first keeps expand fair when upstream is not actually slow.
          cx.pull(IN).map_err(StreamError::from_protocol)?;
          self.push_next(cx)
        }
      },
      | Ok(false) => Ok(()),
      | Err(error) => self.on_iterator_failure(cx, error),
    }
  }

  /// A failed `hasNext` / `next` leaves the iterator corrupt, so `Resume` resets it like `Restart`.
  fn on_iterator_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.decider.resolve_outcome(&error) == SupervisionOutcome::FailStage {
      cx.fail_stage(error);
      return Ok(());
    }
    self.restart_state();
    if cx.is_closed_in(IN) {
      cx.complete_stage();
      Ok(())
    } else {
      Self::pull_if_open(cx)
    }
  }
}

struct ExpandInHandler<In, Out> {
  core: SharedCore<ExpandCore<In, Out>>,
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for ExpandInHandler<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<In>(IN)?;
    self.core.run(|core| core.accept(cx, elem))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_upstream_finish(cx))
  }
}

struct ExpandOutHandler<In, Out> {
  core: SharedCore<ExpandCore<In, Out>>,
}

impl<In: Send + 'static, Out: Send + 'static> OutHandler for ExpandOutHandler<In, Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_pull(cx))
  }
}

impl<In: Send + 'static, Out: Send + 'static> FlowStage for ExpandStage<In, Out> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let decider = effective.supervision_decider();
    let core = SharedCore::new(
      ExpandCore { expander: self.expander, decider: decider.clone(), peeked: None, expanded: false },
      "expand",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("expand");
    logic.set_supervision_decider(decider);
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    let start = core.clone();
    match self.initial {
      | Some(initial) => logic.set_pre_start(move |cx| start.run(|core| core.accept(cx, initial))),
      | None => logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol)),
    }
    logic.set_in_handler(0, Box::new(ExpandInHandler { core: core.clone() }));
    logic.set_out_handler(0, Box::new(ExpandOutHandler { core }));
    logic
  }
}
