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

//! Reusable stage blueprint for `SharedKillSwitch.flow` (`KillSwitch.scala:286-320`).

use alloc::format;
use core::{fmt, marker::PhantomData};

use super::{kill_switch_handler::build_kill_switch_logic, SharedKillSwitch};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
};

/// A reusable flow blueprint controlled by an owning [`SharedKillSwitch`], materializing that
/// [`SharedKillSwitch`] on every materialization (`SharedKillSwitch.flow`).
pub struct SharedKillSwitchFlow<T> {
  switch: SharedKillSwitch,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for SharedKillSwitchFlow<T> {
  fn clone(&self) -> Self {
    Self { switch: self.switch.clone(), _element: PhantomData }
  }
}

impl<T: Send + 'static> SharedKillSwitchFlow<T> {
  pub(crate) const fn new(switch: SharedKillSwitch) -> Self {
    Self { switch, _element: PhantomData }
  }
}

impl<T> fmt::Display for SharedKillSwitchFlow<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "SharedKillSwitchFlow(switch: {})", self.switch.name())
  }
}

impl<T: Send + 'static> TypedFlowStage for SharedKillSwitchFlow<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for SharedKillSwitchFlow<T> {
  type Mat = SharedKillSwitch;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let label = format!("SharedKillSwitchFlow(switch: {})", self.switch.name());
    let logic = build_kill_switch_logic::<T>(self.switch.signal_arc(), label, in_conn, out_conn, cx.inherited());
    Ok((logic, self.switch.clone()))
  }
}
