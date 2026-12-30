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

//! `ZipWith` fan-in junction (`Graph.scala:1147-1164`, `ZipWithApply.scala.template:38-109`).

use alloc::{boxed::Box, format, vec::Vec};
use core::error::Error;

use fraktor_stream_domain::{graph_ops::zip_with::ZipInputs, supervision::SupervisionOutcome};

use super::{ElementTuple, FanInTupleShape};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element},
    GraphStage,
  },
  shape::{InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const OUT: OutletId = OutletId::new(0);

type Zipper<I, O> = Arc<dyn Fn(I) -> Result<O, StreamError> + Send + Sync>;

/// Combines the elements of 2 to 22 inputs with a function (`ZipWith2` to `ZipWith22`).
///
/// The function gets one element of every input as a tuple.
///
/// - **Emits when** all of the inputs have an element available.
/// - **Backpressures when** downstream backpressures.
/// - **Completes when** any upstream completes.
/// - **Cancels when** downstream cancels.
///
/// When the function fails, the supervision decider of the inherited attributes chooses: `Stop` fails the
/// stream, `Resume` and `Restart` drop the elements that the function got and go on.
pub struct ZipWith<I, O> {
  zipper: Zipper<I, O>,
}

impl<I: ElementTuple, O: Send + 'static> ZipWith<I, O> {
  /// Creates a junction that emits what `zipper` returns (`ZipWith.apply`). A panic of `zipper` goes through
  /// the decider on hosts that can catch it.
  #[must_use]
  pub fn new(zipper: impl Fn(I) -> O + Send + Sync + 'static) -> Self {
    Self::from_zipper(move |elements| Ok(zipper(elements)))
  }

  /// Creates a junction whose `zipper` may fail; `Err` goes through the decider like a thrown exception.
  #[must_use]
  pub fn try_new<E>(zipper: impl Fn(I) -> Result<O, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::from_zipper(move |elements| zipper(elements).map_err(StreamError::from_error))
  }

  fn from_zipper(zipper: impl Fn(I) -> Result<O, StreamError> + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(I) -> Result<O, StreamError> + Send + Sync> = Box::new(zipper);
    Self { zipper: Arc::from(boxed) }
  }
}

fn pull_all<I: ElementTuple>(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  (0..usize::from(I::PORTS)).try_for_each(|port| pull_inlet(cx, InletId::new(port)))
}

struct ZipWithLogic<I, O> {
  zipper: Zipper<I, O>,
  decider: SupervisionDecider,
  inputs: LockCell<ZipInputs>,
}

impl<I: ElementTuple, O: Send + 'static> ZipWithLogic<I, O> {
  /// Records a push or a pull, and calls the function if nothing is missing any more.
  fn advance(&self, cx: &mut StageContext<'_>, signal: fn(ZipInputs) -> ZipInputs) -> Result<(), StreamError> {
    let ready = self.inputs.with(|inputs| {
      *inputs = signal(*inputs);
      inputs.is_ready()
    });
    if ready {
      self.push_all(cx)?;
    }
    Ok(())
  }

  /// `pushAll` (`ZipWithApply.scala.template:53-76`).
  fn push_all(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elements = I::grab(cx)?;
    match StreamError::catching(|| (self.zipper)(elements)).unwrap_or_else(Err) {
      | Ok(result) => {
        push_element(cx, OUT, result)?;
        self.go_on(cx, ZipInputs::on_emitted)
      },
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          Ok(())
        },
        | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => self.go_on(cx, ZipInputs::on_dropped),
      },
    }
  }

  fn go_on(&self, cx: &mut StageContext<'_>, next: fn(ZipInputs) -> Option<ZipInputs>) -> Result<(), StreamError> {
    if self.replace(next) {
      return pull_all::<I>(cx);
    }
    cx.complete_stage();
    Ok(())
  }

  /// Returns false when the stage has to complete.
  fn replace(&self, next: impl FnOnce(ZipInputs) -> Option<ZipInputs>) -> bool {
    let next = next(self.inputs.with(|inputs| *inputs));
    if let Some(next) = next {
      self.inputs.with(|inputs| *inputs = next);
    }
    next.is_some()
  }
}

struct ZipWithInHandler<I, O> {
  inlet: InletId,
  logic: Arc<ZipWithLogic<I, O>>,
}

impl<I: ElementTuple, O: Send + 'static> InHandler for ZipWithInHandler<I, O> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.logic.advance(cx, ZipInputs::on_push)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element_waits = cx.is_available_in(self.inlet);
    if !self.logic.replace(|inputs| inputs.on_upstream_finish(element_waits)) {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct ZipWithOutHandler<I, O> {
  logic: Arc<ZipWithLogic<I, O>>,
}

impl<I: ElementTuple, O: Send + 'static> OutHandler for ZipWithOutHandler<I, O> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.logic.advance(cx, ZipInputs::on_pull)
  }
}

impl<I: ElementTuple, O: Send + 'static> GraphStage for ZipWith<I, O> {
  type Shape = FanInTupleShape<I, O>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name(format!("ZipWith{}", I::PORTS))
  }

  fn inlet_count(&self) -> usize {
    usize::from(I::PORTS)
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanInTupleShape::new(I::inlets(stage), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let shared = Arc::new(ZipWithLogic {
      zipper: self.zipper.clone(),
      decider: cx.inherited().supervision_decider(),
      inputs: LockCell::new(ZipInputs::new(I::PORTS)),
    });
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label(format!("ZipWith{}", I::PORTS));
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(pull_all::<I>);
    for port in 0..self.inlet_count() {
      logic.set_in_handler(port, Box::new(ZipWithInHandler { inlet: InletId::new(port), logic: shared.clone() }));
    }
    logic.set_out_handler(0, Box::new(ZipWithOutHandler { logic: shared }));
    Ok((logic, NotUsed))
  }
}
