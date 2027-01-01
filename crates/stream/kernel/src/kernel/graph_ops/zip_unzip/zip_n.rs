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

//! `ZipN` fan-in junction (`Graph.scala:1240-1264`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::PortName;

use super::ZipWithN;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{junction::JunctionConfigError, GraphStage},
  shape::UniformFanInShape,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Emits a row with one element of each input, in the order of the inputs, once every input has an element
/// and downstream pulled; completes when any input completes with no element waiting on it (`ZipN`).
///
/// It runs a [`ZipWithN`] whose zipper gives the row as it is. It holds no row itself.
pub struct ZipN<T> {
  input_ports: u32,
  _row: PhantomData<fn(T) -> T>,
}

impl<T: Send + 'static> ZipN<T> {
  /// Creates a zip with `input_ports` inputs (`ZipN.apply`, `Graph.scala:1245`).
  ///
  /// There may be no input at all, as in Pekko: then every pull gets an empty row.
  ///
  /// # Errors
  /// Returns an error if the port count exceeds `u32::MAX`.
  pub fn new(input_ports: usize) -> Result<Self, JunctionConfigError> {
    Ok(Self { input_ports: JunctionConfigError::any_port_count(input_ports)?, _row: PhantomData })
  }

  fn zip(&self) -> ZipWithN<T, Vec<T>> {
    ZipWithN::with_ports(self.input_ports, Box::new(Ok))
  }
}

impl<T: Send + 'static> GraphStage for ZipN<T> {
  type Shape = UniformFanInShape<T, Vec<T>>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("zipN")
  }

  fn inlet_count(&self) -> usize {
    self.zip().inlet_count()
  }

  fn outlet_count(&self) -> usize {
    self.zip().outlet_count()
  }

  fn inlet_name(&self, port: usize) -> PortName {
    self.zip().inlet_name(port)
  }

  fn outlet_name(&self, port: usize) -> PortName {
    self.zip().outlet_name(port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    self.zip().shape(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (mut logic, mat) = self.zip().create_logic_and_materialized_value(in_connections, out_connections, cx)?;
    logic.set_static_label("ZipN");
    Ok((logic, mat))
  }
}
