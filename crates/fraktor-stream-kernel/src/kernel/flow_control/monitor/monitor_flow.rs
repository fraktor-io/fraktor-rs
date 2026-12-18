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

//! Reusable stage blueprint for `Flow.monitor` (`MonitorFlow`, `GraphStages.scala:182-242`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use super::{FlowMonitor, FlowMonitorState};
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "monitorFlow";

/// A pass-through flow whose materialized [`FlowMonitor`] reports the last element and how the
/// stream ended (`Flow.monitor`).
pub struct MonitorFlow<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for MonitorFlow<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for MonitorFlow<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> MonitorFlow<T> {
  /// Creates a reusable `Flow.monitor` blueprint; every materialization gets a fresh monitor.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct MonitorHandler<T> {
  monitor: FlowMonitor<T>,
}

impl<T: Clone + Send + 'static> InHandler for MonitorHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    let seen = element.clone();
    cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    self.monitor.set(FlowMonitorState::Received(seen));
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    self.monitor.set(FlowMonitorState::Finished);
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error.clone());
    self.monitor.set(FlowMonitorState::Failed(error));
    Ok(())
  }
}

impl<T: Clone + Send + 'static> OutHandler for MonitorHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel_stage(cause);
    self.monitor.set(FlowMonitorState::Finished);
    Ok(())
  }
}

impl<T: Clone + Send + 'static> TypedFlowStage for MonitorFlow<T> {
  type In = T;
  type Out = T;
}

impl<T: Clone + Send + 'static> FlowStage for MonitorFlow<T> {
  type Mat = FlowMonitor<T>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let monitor = FlowMonitor::new();
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(MonitorHandler { monitor: monitor.clone() }));
    logic.set_out_handler(0, Box::new(MonitorHandler { monitor: monitor.clone() }));
    let stop_monitor = monitor.clone();
    logic.set_post_stop(move || {
      stop_monitor.fail_unless_terminal(StreamError::from_error(AbruptStageTerminationError::new(LABEL)));
    });
    Ok((logic, monitor))
  }
}
