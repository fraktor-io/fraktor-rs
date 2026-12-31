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

//! Traversal VM instructions (`TraversalBuilder.scala:51-205`).

use alloc::{boxed::Box, vec::Vec};
use core::fmt;

use fraktor_stream_domain::graph_ops::PortName;

use super::{IslandTag, MatValue, SinkModule, SourceModule};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

/// Creates the logic of an atomic module and its materialized value in one call
/// (`createLogicAndMaterializedValue`).
type AtomicFactory =
  Arc<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError> + Send + Sync>;
type TransformFn = Arc<dyn Fn(MatValue) -> Result<MatValue, StreamError> + Send + Sync>;
type ComposeFn = Arc<dyn Fn(MatValue, MatValue) -> Result<MatValue, StreamError> + Send + Sync>;

/// Single instruction executed by the materializer traversal stack machine.
#[derive(Clone)]
pub enum TraversalStep {
  /// Materialize an atomic module: its logic joins the current island, and its materialized value is
  /// pushed onto `matValueStack` (`PhasedFusingActorMaterializer.scala:532-543`).
  MaterializeAtomic {
    /// Module identifier for diagnostics.
    module_id: usize,
    /// Number of inlets exposed by this atomic module.
    inlets: usize,
    /// Number of outlets exposed by this atomic module.
    outlets: usize,
    /// The outlet that feeds the first inlet when no explicit wire does, relative to the number of
    /// outlets visited before this module: `-1`, the default linear wiring, is the outlet before it.
    input_offset: isize,
    /// The names of the inlets and then of the outlets, or nothing for a module without named ports.
    port_names: Arc<[PortName]>,
    /// Factory that takes the ids of the connections of the inlets and of the outlets, and the context
    /// with the effective attributes, and returns the logic together with the materialized value.
    factory: AtomicFactory,
  },
  /// Materialize a source module: an island of its own with one outlet, which no actor runs.
  MaterializeSource(SourceModule),
  /// Materialize a sink module: an island of its own with one inlet, which no actor runs. Without an
  /// explicit wire the outlet visited before it feeds the inlet.
  MaterializeSink(SinkModule),
  /// Pop and discard the top materialized value.
  Pop,
  /// Push [`NotUsed`](super::NotUsed) onto `matValueStack`.
  PushNotUsed,
  /// Transform the top materialized value in place (always evaluated for side effects).
  Transform(TransformFn),
  /// Pop two materialized values and push their combined result.
  Compose {
    /// Combiner function `(left, right) -> combined`.
    combine: ComposeFn,
    /// Whether the stack order is reversed (right on top, left below).
    reverse: bool,
  },
  /// Push a nested attribute scope.
  PushAttributes(Attributes),
  /// Pop the most recent attribute scope.
  PopAttributes,
  /// Enter an execution island, which is materialized as its tag says (`TraversalBuilder.scala:198`).
  EnterIsland(IslandTag),
  /// Exit the current asynchronous execution island.
  ExitIsland,
}

impl TraversalStep {
  pub(crate) fn transform(
    transform: impl Fn(MatValue) -> Result<MatValue, StreamError> + Send + Sync + 'static,
  ) -> Self {
    let boxed: Box<dyn Fn(MatValue) -> Result<MatValue, StreamError> + Send + Sync> = Box::new(transform);
    Self::Transform(Arc::from(boxed))
  }
}

impl fmt::Debug for TraversalStep {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::MaterializeAtomic { module_id, inlets, outlets, input_offset, .. } => f
        .debug_struct("MaterializeAtomic")
        .field("module_id", module_id)
        .field("inlets", inlets)
        .field("outlets", outlets)
        .field("input_offset", input_offset)
        .finish(),
      | Self::MaterializeSource(module) => f.debug_tuple("MaterializeSource").field(module).finish(),
      | Self::MaterializeSink(module) => f.debug_tuple("MaterializeSink").field(module).finish(),
      | Self::Pop => f.write_str("Pop"),
      | Self::PushNotUsed => f.write_str("PushNotUsed"),
      | Self::Transform(_) => f.write_str("Transform(..)"),
      | Self::Compose { reverse, .. } => f.debug_struct("Compose").field("reverse", reverse).finish(),
      | Self::PushAttributes(attrs) => f.debug_tuple("PushAttributes").field(attrs).finish(),
      | Self::PopAttributes => f.write_str("PopAttributes"),
      | Self::EnterIsland(tag) => f.debug_tuple("EnterIsland").field(tag).finish(),
      | Self::ExitIsland => f.write_str("ExitIsland"),
    }
  }
}
