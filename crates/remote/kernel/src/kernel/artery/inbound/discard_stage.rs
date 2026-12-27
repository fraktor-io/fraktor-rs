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

//! The end of a connection that never answers (`ArteryTcpTransport.scala:365-366`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::StreamFrame;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Drops every frame and passes only the end on (`filter(_ => false)`).
pub(crate) struct DiscardStage;

struct Discard;

impl InHandler for Discard {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let frame: StreamFrame = cx.grab(IN)?;
    drop(frame);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl OutHandler for Discard {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl GraphStage for DiscardStage {
  type Mat = NotUsed;
  type Shape = FlowShape<StreamFrame, ByteString>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FlowShape::new(Inlet::new(stage, IN.index()), Outlet::new(stage, OUT.index()))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("Discard");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(Discard));
    logic.set_out_handler(OUT.index(), Box::new(Discard));
    Ok((logic, NotUsed))
  }
}
