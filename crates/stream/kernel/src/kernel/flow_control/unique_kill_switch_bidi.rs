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

//! Reusable bidirectional stage blueprint for `KillSwitches.singleBidi`
//! (`KillSwitch.scala:53-70,111-151`).

use alloc::{string::String, vec::Vec};
use core::{fmt, marker::PhantomData};

use super::{kill_switch_handler::build_bidi_kill_switch_logic, TerminationSignal, UniqueKillSwitch};
use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{BidiShape, FlowShape, Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

#[cfg(test)]
#[path = "unique_kill_switch_bidi_test.rs"]
mod tests;

/// A reusable bidirectional stage blueprint that materializes a fresh [`UniqueKillSwitch`] on
/// every materialization (`KillSwitches.singleBidi`).
///
/// The two directions pass elements independently until either both close naturally or the
/// materialized [`UniqueKillSwitch`] shuts down or aborts the stage.
pub struct UniqueKillSwitchBidi<T1, T2> {
  _elements: PhantomData<fn(T1) -> T2>,
}

impl<T1, T2> Clone for UniqueKillSwitchBidi<T1, T2> {
  fn clone(&self) -> Self {
    Self { _elements: PhantomData }
  }
}

impl<T1: Send + 'static, T2: Send + 'static> UniqueKillSwitchBidi<T1, T2> {
  pub(crate) const fn new() -> Self {
    Self { _elements: PhantomData }
  }
}

impl<T1, T2> fmt::Display for UniqueKillSwitchBidi<T1, T2> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("UniqueKillSwitchBidi")
  }
}

impl<T1: Send + 'static, T2: Send + 'static> GraphStage for UniqueKillSwitchBidi<T1, T2> {
  type Mat = UniqueKillSwitch;
  type Shape = BidiShape<T1, T1, T2, T2>;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("KillSwitchBidi", "in", port + 1)
  }

  fn outlet_name(&self, port: usize) -> PortName {
    PortName::numbered("KillSwitchBidi", "out", port + 1)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let signal = Arc::new(TerminationSignal::new());
    let switch = UniqueKillSwitch::new(signal.clone());
    let logic = build_bidi_kill_switch_logic::<T1, T2>(
      signal,
      String::from("breaker"),
      in_connections,
      out_connections,
      cx.inherited(),
    );
    Ok((logic, switch))
  }
}
