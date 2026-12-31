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

//! Switching to the most recent inner source through a [`SubSinkInlet`] (`impl/fusing/Switch.scala`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use crate::kernel::{
  attributes::Attributes,
  buffer::release,
  dsl::{Sink, Source},
  error::StreamError,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
  traversal::{NotUsed, TraversalBuilder},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Emits the elements of the most recent inner [`Source`] and cancels the previous one
/// (`Flow.switchMap`, behind a `map` that creates the sources).
///
/// The stage runs each source fused into its own island, beneath its own attributes. A source that
/// cannot be materialized fails the stage. [`Source::empty`] only replaces the previous source and is
/// not run. Upstream is never backpressured. The stage completes once upstream has finished and the last
/// inner source has completed.
pub struct SwitchStage<T, M = NotUsed> {
  source: PhantomData<fn() -> Source<T, M>>,
}

impl<T, M> SwitchStage<T, M> {
  /// Creates the stage.
  #[must_use]
  pub const fn new() -> Self {
    Self { source: PhantomData }
  }
}

impl<T, M> Default for SwitchStage<T, M> {
  fn default() -> Self {
    Self::new()
  }
}

struct Switch<T> {
  /// The inlet behind the current inner source (`source`, `Switch.scala:52`).
  current: Option<SubSinkInlet<T>>,
}

impl<T: Send + 'static> Switch<T> {
  /// `cancelCurrentSource` with the removal that follows it (`Switch.scala:87-88,122-129`), and with the element
  /// that waited there.
  fn cancel_current(&mut self) {
    if let Some(current) = self.current.take() {
      current.cancel(None);
      release(current.grab().ok());
    }
  }

  /// `removeCurrentSource(completeIfClosed = true)` (`Switch.scala:117-120`).
  fn remove_current(&mut self, cx: &mut StageContext<'_>) {
    self.current = None;
    if cx.is_closed_in(IN) {
      cx.complete_stage();
    }
  }

  /// `tryPushOut` (`Switch.scala:73-84`).
  fn push_out(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(current) = self.current.as_ref().filter(|current| current.is_available()) else {
      return Ok(());
    };
    cx.push(OUT, current.grab()?).map_err(StreamError::from_protocol)?;
    if current.is_closed() {
      self.remove_current(cx);
      return Ok(());
    }
    current.pull()
  }
}

/// Handler of the inlet behind an inner source (`Switch.scala:99-110`). A failure of the source fails
/// the stage.
struct FromCurrent<T>(SharedCore<Switch<T>>);

impl<T: Send + 'static> SubSinkInletHandler<T> for FromCurrent<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(());
    }
    cx.push(OUT, inlet.grab()?).map_err(StreamError::from_protocol)?;
    inlet.pull()
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    if inlet.is_available() {
      return Ok(());
    }
    self.0.run(|switch| {
      switch.remove_current(cx);
      Ok(())
    })
  }
}

struct Input<T, M> {
  switch: SharedCore<Switch<T>>,
  attributes: Attributes,
  source: PhantomData<fn() -> Source<T, M>>,
}

impl<T: Send + 'static, M: Send + 'static> Input<T, M> {
  /// `switchTo` (`Switch.scala:97-115`). The inlet is current before user code of the source runs, so
  /// that the stage cancels it when the materialization fails.
  fn switch_to(&self, cx: &mut StageContext<'_>, source: Source<T, M>) -> Result<(), StreamError> {
    let inlet = SubSinkInlet::new(cx, "SwitchSink", FromCurrent(self.switch.clone()));
    inlet.pull()?;
    let sink = inlet.sink();
    self.switch.run(|switch| {
      switch.current = Some(inlet);
      Ok(())
    })?;
    self.materialize(cx, source, sink)
  }

  /// Runs `source` in the island of this stage, beneath its attributes (`Switch.scala:113-114`).
  fn materialize(&self, cx: &StageContext<'_>, source: Source<T, M>, sink: SubSink<T>) -> Result<(), StreamError> {
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("switchMap needs a materializer that runs its island"))?;
    let graph = source.to(Sink::from_stage(sink)).under(&self.attributes).closed()?;
    host.materialize_graph(&graph).map(drop)
  }
}

impl<T: Send + 'static, M: Send + 'static> InHandler for Input<T, M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab::<Source<T, M>>(IN)?;
    self.switch.run(|switch| {
      switch.cancel_current();
      Ok(())
    })?;
    // The one value `Source.empty` is ignored (`Switch.scala:90-91`).
    if !TraversalBuilder::is_empty_source(source.graph()) {
      self.switch_to(cx, source)?;
    }
    if !cx.has_been_pulled(IN) && !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.switch.run(|switch| {
      if switch.current.is_none() {
        cx.complete_stage();
      }
      Ok(())
    })
  }
}

struct Output<T>(SharedCore<Switch<T>>);

impl<T: Send + 'static> OutHandler for Output<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|switch| switch.push_out(cx))
  }
}

impl<T: Send + 'static, M: Send + 'static> TypedFlowStage for SwitchStage<T, M> {
  type In = Source<T, M>;
  type Out = T;
}

impl<T: Send + 'static, M: Send + 'static> FlowStage for SwitchStage<T, M> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let switch = SharedCore::new(Switch::<T> { current: None }, "switch");
    let input =
      Input { switch: switch.clone(), attributes: cx.inherited().clone(), source: PhantomData::<fn() -> Source<T, M>> };
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("switch");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(input));
    logic.set_out_handler(0, Box::new(Output(switch.clone())));
    logic.set_post_stop_fallible(move || {
      switch.run(|switch| {
        switch.cancel_current();
        Ok(())
      })
    });
    Ok((logic, NotUsed))
  }
}
