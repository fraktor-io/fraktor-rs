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

//! Built graph with exposed open ports (`GraphDSL.create` returning a non-closed shape).

use alloc::vec::Vec;

use super::{graph_edge::GraphEdge, stage_node::StageNode};

/// A finalized graph whose exposed ports stay open, ready to be added to another builder.
pub struct PartialGraph {
  pub(crate) nodes: Vec<StageNode>,
  pub(crate) edges: Vec<GraphEdge>,
  pub(crate) exposed_inlets: Vec<(usize, usize)>,
  pub(crate) exposed_outlets: Vec<(usize, usize)>,
}

impl PartialGraph {
  /// Returns the number of exposed inlets.
  #[must_use]
  pub fn inlet_count(&self) -> usize {
    self.exposed_inlets.len()
  }

  /// Returns the number of exposed outlets.
  #[must_use]
  pub fn outlet_count(&self) -> usize {
    self.exposed_outlets.len()
  }

  /// Returns the number of stages.
  #[must_use]
  pub fn stage_count(&self) -> usize {
    self.nodes.len()
  }
}
