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

//! `ZipLatest` fan-in junction (`Graph.scala:1111-1145`).

use alloc::vec::Vec;
use core::{convert::identity, marker::PhantomData};

use fraktor_stream_domain::graph_ops::PortName;

use super::{latest_with::ZipLatestWith, FanInShape2};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Emits the latest element of each input once both have produced one, then again whenever either
/// produces a new element (`ZipLatest`).
///
/// With `eager_complete` the stage completes when any input completes; otherwise it waits for all
/// inputs. An input that completes before producing anything completes the stage at once.
pub struct ZipLatest<A, B> {
  eager_complete: bool,
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> ZipLatest<A, B> {
  /// Creates a zip-latest (`ZipLatest.apply`, `Graph.scala:1116`).
  #[must_use]
  pub const fn new(eager_complete: bool) -> Self {
    Self { eager_complete, _marker: PhantomData }
  }
}

impl<A: Clone + Send + 'static, B: Clone + Send + 'static> ZipLatest<A, B> {
  /// `ZipLatest` is a `ZipLatestWith2` with `Tuple2.apply` (`Graph.scala:1140`).
  fn zip_latest_with(&self) -> ZipLatestWith<(A, B), (A, B)> {
    ZipLatestWith::new(identity, self.eager_complete)
  }
}

impl<A: Clone + Send + 'static, B: Clone + Send + 'static> GraphStage for ZipLatest<A, B> {
  type Shape = FanInShape2<A, B, (A, B)>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    self.zip_latest_with().initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    self.zip_latest_with().inlet_name(port)
  }

  fn outlet_name(&self, port: usize) -> PortName {
    self.zip_latest_with().outlet_name(port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanInShape2::new(Inlet::new(stage, 0), Inlet::new(stage, 1), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (mut logic, mat) =
      self.zip_latest_with().create_logic_and_materialized_value(in_connections, out_connections, cx)?;
    logic.set_static_label("ZipLatest");
    Ok((logic, mat))
  }
}
