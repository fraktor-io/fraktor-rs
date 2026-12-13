// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Adapter from a linear stage factory to a GraphDSL stage.

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use super::{FlowShape, GraphStage, Inlet, Outlet};
use crate::kernel::{attributes::Attributes, operators::FlowStage, stage::StageLogic};

pub(crate) struct LinearGraphStage<I, O> {
  stage: Box<dyn FlowStage>,
  attributes: Attributes,
  ports: PhantomData<fn(I) -> O>,
}

impl<I, O> LinearGraphStage<I, O> {
  pub(crate) const fn new(stage: Box<dyn FlowStage>, attributes: Attributes) -> Self {
    Self { stage, attributes, ports: PhantomData }
  }
}

impl<I: 'static, O: 'static> GraphStage for LinearGraphStage<I, O> {
  type Shape = FlowShape<I, O>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
  }

  fn create_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    self.stage.create_logic(in_connections[0], out_connections[0], &self.attributes)
  }
}
