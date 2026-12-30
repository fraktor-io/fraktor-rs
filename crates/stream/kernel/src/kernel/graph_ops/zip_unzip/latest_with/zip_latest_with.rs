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

//! `ZipLatestWith` fan-in junction (`Graph.scala:1166-1187`, `ZipLatestWithApply.scala.template:20-136`).

use alloc::{boxed::Box, vec::Vec};
use core::{
  error::Error,
  mem::{replace, swap},
};

use fraktor_stream_domain::graph_ops::{
  latest_with::{LatestInputs, LatestRow},
  PortName,
};

use super::{LatestElements, ZipLatestWithShape};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element, try_pull_inlet},
    GraphStage,
  },
  shape::{InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const OUT: OutletId = OutletId::new(0);

type ZipperFn<I, O> = dyn Fn(I) -> Result<O, StreamError> + Send + Sync;

/// Combines the latest elements of 2 to 22 inputs with a function (`ZipLatestWith2` to `ZipLatestWith22`).
///
/// The function gets the latest element of every input as a tuple. No element is emitted until every input has
/// given one, and downstream never gets the same elements twice.
///
/// - **Emits when** all of the inputs have at least an element available, and then each time an element becomes available
///   on any of the inputs.
/// - **Backpressures when** downstream backpressures.
/// - **Completes when** any upstream completes if `eager_complete`, and otherwise when all of them have completed. An
///   upstream that completes without an element completes the stream in both cases.
/// - **Cancels when** downstream cancels.
///
/// The stream fails when the function fails, whatever the supervision strategy is.
pub struct ZipLatestWith<I, O> {
  zipper: Arc<ZipperFn<I, O>>,
  eager_complete: bool,
}

impl<I: LatestElements, O: Send + 'static> ZipLatestWith<I, O> {
  /// Creates a junction that emits what `zipper` returns (`ZipLatestWith.apply`,
  /// `ZipLatestWithApply.scala.template:38`).
  #[must_use]
  pub fn new(zipper: impl Fn(I) -> O + Send + Sync + 'static, eager_complete: bool) -> Self {
    Self::from_zipper(Box::new(move |elements| Ok(zipper(elements))), eager_complete)
  }

  /// Creates a junction whose `zipper` may return an error, which fails the stream like a panic.
  #[must_use]
  pub fn try_new<E: Error + Send + Sync + 'static>(
    zipper: impl Fn(I) -> Result<O, E> + Send + Sync + 'static,
    eager_complete: bool,
  ) -> Self {
    Self::from_zipper(Box::new(move |elements| zipper(elements).map_err(StreamError::from_error)), eager_complete)
  }

  fn from_zipper(zipper: Box<ZipperFn<I, O>>, eager_complete: bool) -> Self {
    Self { zipper: Arc::from(zipper), eager_complete }
  }
}

/// What the handlers of all ports share.
struct Zipping<I: LatestElements, O> {
  zipper: Arc<ZipperFn<I, O>>,
  latest: LockCell<I::Latest>,
  inputs: LockCell<LatestInputs>,
}

impl<I: LatestElements, O: Send + 'static> Zipping<I, O> {
  /// Lends the latest elements to `read` outside of the lock, because it clones or drops elements.
  fn with_latest<R>(&self, read: impl FnOnce(&mut I::Latest) -> R) -> R {
    let mut latest = I::none();
    self.latest.with(|shared| swap(shared, &mut latest));
    let result = read(&mut latest);
    self.latest.with(|shared| swap(shared, &mut latest));
    result
  }

  /// Records a signal and lets the row leave that it completes.
  fn signalled(
    &self,
    cx: &mut StageContext<'_>,
    record: impl FnOnce(LatestInputs) -> (LatestInputs, LatestRow),
  ) -> Result<LatestRow, StreamError> {
    let (inputs, row) = record(self.inputs.with(|inputs| *inputs));
    self.inputs.with(|shared| *shared = inputs);
    if row != LatestRow::Waits {
      self.push_row(cx)?;
    }
    if row == LatestRow::LeavesLast {
      cx.complete_stage();
    }
    Ok(row)
  }

  /// `pushOutput` (`ZipLatestWithApply.scala.template:95-100`).
  fn push_row(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elements = self.with_latest(|latest| I::row(latest));
    let elements = elements.ok_or_else(|| StreamError::from_message("a row left before every input had a value"))?;
    push_element(cx, OUT, (self.zipper)(elements)?)
  }
}

/// `tryPullAllIfNeeded` (`ZipLatestWithApply.scala.template:102-107`).
fn try_pull_all<I: LatestElements>(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  (0..usize::from(I::PORTS)).try_for_each(|port| try_pull_inlet(cx, InletId::new(port)))
}

/// `ZipLatestInlet` (`ZipLatestWithApply.scala.template:109-132`).
struct ZipLatestInlet<I: LatestElements, O> {
  inlet: InletId,
  has_value: bool,
  eager_complete: bool,
  zipping: Arc<Zipping<I, O>>,
}

impl<I: LatestElements, O: Send + 'static> InHandler for ZipLatestInlet<I, O> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.zipping.with_latest(|latest| I::grab(latest, cx, self.inlet))?;
    let is_first = !replace(&mut self.has_value, true);
    if self.zipping.signalled(cx, |inputs| inputs.on_push(is_first))? != LatestRow::Waits {
      try_pull_all::<I>(cx)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let goes_on = self.zipping.inputs.with(|inputs| {
      let next = inputs.on_upstream_finish(self.has_value, self.eager_complete);
      *inputs = next.unwrap_or(*inputs);
      next.is_some()
    });
    if !goes_on {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct ZipLatestOutlet<I: LatestElements, O> {
  zipping: Arc<Zipping<I, O>>,
}

impl<I: LatestElements, O: Send + 'static> OutHandler for ZipLatestOutlet<I, O> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.zipping.signalled(cx, LatestInputs::on_pull)?;
    try_pull_all::<I>(cx)
  }
}

impl<I: LatestElements, O: Send + 'static> GraphStage for ZipLatestWith<I, O> {
  type Shape = ZipLatestWithShape<I, O>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name(I::STAGE_NAME)
  }

  fn inlet_count(&self) -> usize {
    usize::from(I::PORTS)
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered(I::STAGE_NAME, "in", port)
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new(I::STAGE_NAME, "out")
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    ZipLatestWithShape::new(I::inlets(stage), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let zipping = Arc::new(Zipping {
      zipper: self.zipper.clone(),
      latest: LockCell::new(I::none()),
      inputs: LockCell::new(LatestInputs::new(I::PORTS)),
    });
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_static_label(I::STAGE_NAME);
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|cx| (0..usize::from(I::PORTS)).try_for_each(|port| pull_inlet(cx, InletId::new(port))));
    for port in 0..self.inlet_count() {
      logic.set_in_handler(
        port,
        Box::new(ZipLatestInlet {
          inlet: InletId::new(port),
          has_value: false,
          eager_complete: self.eager_complete,
          zipping: zipping.clone(),
        }),
      );
    }
    logic.set_out_handler(0, Box::new(ZipLatestOutlet { zipping }));
    Ok((logic, NotUsed))
  }
}
