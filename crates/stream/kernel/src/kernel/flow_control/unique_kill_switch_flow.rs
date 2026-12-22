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

//! Reusable stage blueprint for `KillSwitches.single` (`KillSwitch.scala:53-54,89`).

use alloc::string::String;
use core::marker::PhantomData;

use super::{kill_switch_handler::build_kill_switch_logic, TerminationSignal, UniqueKillSwitch};
use crate::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  sync::Arc,
};

/// A reusable flow blueprint that materializes a fresh [`UniqueKillSwitch`] on every
/// materialization, so stopping one run never affects another (`KillSwitches.single`).
pub struct UniqueKillSwitchFlow<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for UniqueKillSwitchFlow<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T: Send + 'static> UniqueKillSwitchFlow<T> {
  pub(crate) const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

impl<T: Send + 'static> TypedFlowStage for UniqueKillSwitchFlow<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for UniqueKillSwitchFlow<T> {
  type Mat = UniqueKillSwitch;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let signal = Arc::new(TerminationSignal::new());
    let switch = UniqueKillSwitch::new(signal.clone());
    let logic = build_kill_switch_logic::<T>(signal, String::from("breaker"), in_conn, out_conn, cx.inherited());
    Ok((logic, switch))
  }
}
