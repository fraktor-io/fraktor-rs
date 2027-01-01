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

//! Reusable supervised `filter` operator (`Ops.scala:93-141`).

use alloc::{boxed::Box, vec};
use core::error::Error;

use fraktor_stream_domain::buffering::FilterStep;

use crate::kernel::{
  buffer::release,
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InOutHandler, StageContext, StageLogic},
  supervision::{SupervisionDecider, SupervisionRuling},
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type FalliblePredicate<T> = dyn Fn(&T) -> Result<bool, StreamError> + Send + Sync;

/// The predicate of the user, without a catch of its own.
enum Predicate<T> {
  Plain(Arc<dyn Fn(&T) -> bool + Send + Sync>),
  Fallible(Arc<FalliblePredicate<T>>),
}

impl<T> Clone for Predicate<T> {
  fn clone(&self) -> Self {
    match self {
      | Self::Plain(p) => Self::Plain(p.clone()),
      | Self::Fallible(p) => Self::Fallible(p.clone()),
    }
  }
}

impl<T> Predicate<T> {
  fn passes(&self, elem: &T) -> Result<bool, StreamError> {
    match self {
      | Self::Plain(p) => Ok(p(elem)),
      | Self::Fallible(p) => p(elem),
    }
  }
}

/// Reusable operator that passes on the elements that satisfy a predicate.
///
/// It asks for an element from the start, drops the ones that do not pass without a demand of the
/// downstream, and holds the first one that does until the downstream asks for it. A completion of the
/// upstream waits behind the held element. A failure of the predicate goes through the supervision
/// decider: `Stop` fails the stream, and any other directive drops the element.
///
/// `new` keeps the Pekko signature and routes panics to the decider;
/// `try_new` routes `Err` through the same decider path on every host.
pub struct FilterStage<T> {
  predicate: Predicate<T>,
}

impl<T> Clone for FilterStage<T> {
  fn clone(&self) -> Self {
    Self { predicate: self.predicate.clone() }
  }
}

impl<T: Send + 'static> FilterStage<T> {
  /// Creates a reusable `filter` operator (`Flow.filter`).
  #[must_use]
  pub fn new(p: impl Fn(&T) -> bool + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(&T) -> bool + Send + Sync> = Box::new(p);
    Self { predicate: Predicate::Plain(Arc::from(boxed)) }
  }

  /// Creates a reusable `filter` operator whose `Err` is supervised like a thrown exception.
  #[must_use]
  pub fn try_new<E>(p: impl Fn(&T) -> Result<bool, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    let boxed: Box<FalliblePredicate<T>> = Box::new(move |elem| p(elem).map_err(StreamError::from_error));
    Self { predicate: Predicate::Fallible(Arc::from(boxed)) }
  }
}

struct FilterHandler<T> {
  predicate: Predicate<T>,
  /// The element that passed and waits for a demand.
  held: Option<T>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<T: Send + 'static> FilterHandler<T> {
  fn perform(&mut self, cx: &mut StageContext<'_>, step: FilterStep) -> Result<(), StreamError> {
    match step {
      | FilterStep::Wait => {},
      | FilterStep::Pull => cx.pull(IN).map_err(StreamError::from_protocol)?,
      | FilterStep::EmitAndPull => {
        self.emit(cx)?;
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      },
      | FilterStep::EmitAndComplete => {
        self.emit(cx)?;
        cx.complete_stage();
      },
      | FilterStep::Complete => cx.complete_stage(),
    }
    Ok(())
  }

  fn emit(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.held.take().map_or(Ok(()), |elem| cx.push(OUT, elem).map_err(StreamError::from_protocol))
  }
}

impl<T: Send + 'static> InOutHandler for FilterHandler<T> {
  fn pre_start(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(IN)?;
    let passes = if self.catches_panics {
      StreamError::catching(|| self.predicate.passes(&elem)).unwrap_or_else(Err)
    } else {
      self.predicate.passes(&elem)
    };
    match passes {
      | Ok(passes) => {
        if passes {
          self.held = Some(elem);
        } else {
          release(elem);
        }
        self.perform(cx, FilterStep::on_push(passes, cx.is_available_out(OUT)))
      },
      | Err(error) => {
        release(elem);
        match self.decider.rule(error)? {
          | SupervisionRuling::Fail(error) => {
            cx.fail_stage(error);
            Ok(())
          },
          | SupervisionRuling::Resume | SupervisionRuling::Restart => cx.pull(IN).map_err(StreamError::from_protocol),
        }
      },
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.perform(cx, FilterStep::on_upstream_finish(self.held.is_some()))
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.perform(cx, FilterStep::on_pull(self.held.is_some(), cx.is_closed_in(IN)))
  }
}

impl<T: Send + 'static> TypedFlowStage for FilterStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for FilterStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decider = cx.inherited().supervision_decider();
    let catches_panics = !decider.is_stopping();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("filter");
    logic.set_supervision_decider(decider.clone());
    logic.set_attributes(cx.inherited());
    logic.set_silent_stop_on_push(!catches_panics);
    let predicate = self.predicate.clone();
    logic.set_in_out_handler(Box::new(FilterHandler { predicate, held: None, decider, catches_panics }));
    Ok((logic, NotUsed))
  }
}
