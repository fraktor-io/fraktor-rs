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

//! Reusable bidirectional stage blueprint for `SharedKillSwitch::flow_bidi`
//! (`KillSwitch.scala:111-151,286-320`).

use alloc::{format, vec::Vec};
use core::{fmt, marker::PhantomData};

use super::{kill_switch_handler::build_bidi_kill_switch_logic, SharedKillSwitch};
use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{BidiShape, FlowShape, Inlet, Outlet},
  stage::{CreateContext, StageLogic},
};

/// A reusable bidirectional stage blueprint controlled by an owning [`SharedKillSwitch`],
/// materializing that [`SharedKillSwitch`] on every materialization.
pub struct SharedKillSwitchBidi<T1, T2> {
  switch: SharedKillSwitch,
  _elements: PhantomData<fn(T1) -> T2>,
}

impl<T1, T2> Clone for SharedKillSwitchBidi<T1, T2> {
  fn clone(&self) -> Self {
    Self { switch: self.switch.clone(), _elements: PhantomData }
  }
}

impl<T1: Send + 'static, T2: Send + 'static> SharedKillSwitchBidi<T1, T2> {
  pub(crate) const fn new(switch: SharedKillSwitch) -> Self {
    Self { switch, _elements: PhantomData }
  }
}

impl<T1, T2> fmt::Display for SharedKillSwitchBidi<T1, T2> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "SharedKillSwitchBidi(switch: {})", self.switch.name())
  }
}

impl<T1: Send + 'static, T2: Send + 'static> GraphStage for SharedKillSwitchBidi<T1, T2> {
  type Mat = SharedKillSwitch;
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
    let label = format!("SharedKillSwitchBidi(switch: {})", self.switch.name());
    let logic = build_bidi_kill_switch_logic::<T1, T2>(
      self.switch.signal_arc(),
      label,
      in_connections,
      out_connections,
      cx.inherited(),
    );
    Ok((logic, self.switch.clone()))
  }
}
