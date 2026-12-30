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

//! `Zip` fan-in junction (`Graph.scala:1086-1110`, `ZipWithApply.scala.template:38-109`).

use alloc::vec::Vec;
use core::marker::PhantomData;

use super::{tuple_junction::ZipWith, FanInShape2};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Emits a pair once both inputs have an element and downstream pulled; completes when any input
/// completes with no element waiting on it (`Zip`).
pub struct Zip<A, B> {
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> Zip<A, B> {
  /// Creates a zip (`Zip.apply`, `Graph.scala:1091`).
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<A, B> Default for Zip<A, B> {
  fn default() -> Self {
    Self::new()
  }
}

impl<A: Send + 'static, B: Send + 'static> Zip<A, B> {
  /// `Zip` is a `ZipWith2` with `Tuple2.apply` (`Graph.scala:1107`).
  fn zip_with() -> ZipWith<(A, B), (A, B)> {
    ZipWith::new(|pair| pair)
  }
}

impl<A: Send + 'static, B: Send + 'static> GraphStage for Zip<A, B> {
  type Shape = FanInShape2<A, B, (A, B)>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Self::zip_with().initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    1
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
    let (mut logic, mat) = Self::zip_with().create_logic_and_materialized_value(in_connections, out_connections, cx)?;
    logic.set_label("Zip");
    Ok((logic, mat))
  }
}
