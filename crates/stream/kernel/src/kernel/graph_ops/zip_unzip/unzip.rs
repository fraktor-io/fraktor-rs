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

//! `Unzip` fan-out junction (`Graph.scala:1202-1226`, `UnzipWithApply.scala.template:50-100`).

use alloc::vec::Vec;
use core::marker::PhantomData;

use super::{tuple_junction::UnzipWith, FanOutShape2};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Splits each pair into its two outputs, pulling upstream only once every running output pulled;
/// cancels upstream once every output cancelled (`Unzip`).
pub struct Unzip<A, B> {
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> Unzip<A, B> {
  /// Creates an unzip (`Unzip.apply`, `Graph.scala:1207`).
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<A, B> Default for Unzip<A, B> {
  fn default() -> Self {
    Self::new()
  }
}

impl<A: Send + 'static, B: Send + 'static> Unzip<A, B> {
  /// `Unzip` is an `UnzipWith2` with the identity function (`Graph.scala:1223`).
  fn unzip_with() -> UnzipWith<(A, B), (A, B)> {
    UnzipWith::new(|pair| pair)
  }
}

impl<A: Send + 'static, B: Send + 'static> GraphStage for Unzip<A, B> {
  type Shape = FanOutShape2<(A, B), A, B>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Self::unzip_with().initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanOutShape2::new(Inlet::new(stage, 0), Outlet::new(stage, 0), Outlet::new(stage, 1))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (mut logic, mat) =
      Self::unzip_with().create_logic_and_materialized_value(in_connections, out_connections, cx)?;
    logic.set_label("Unzip");
    Ok((logic, mat))
  }
}
