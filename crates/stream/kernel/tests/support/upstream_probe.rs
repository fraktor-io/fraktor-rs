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

//! A source stage that a test drives and whose demand it sees (`TestSource.probe`).

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, OutHandler, StageContext, StageLogic},
};

const OUT: OutletId = OutletId::new(0);

/// What the test makes the stage do.
enum Command {
  Push(i32),
  Complete,
  Fail(StreamError),
}

/// Blueprint of the driven source; it materializes to its [`UpstreamControl`].
pub(crate) struct UpstreamProbe;

/// Drives one running [`UpstreamProbe`].
pub(crate) struct UpstreamControl {
  commands: AsyncCallback<Command>,
  pulled: Arc<AtomicBool>,
  cancelled: Arc<AtomicBool>,
}

impl UpstreamControl {
  pub(crate) fn push(&self, element: i32) {
    self.commands.invoke(Command::Push(element));
  }

  pub(crate) fn complete(&self) {
    self.commands.invoke(Command::Complete);
  }

  pub(crate) fn fail(&self, error: StreamError) {
    self.commands.invoke(Command::Fail(error));
  }

  /// Whether the next stage waits for an element.
  pub(crate) fn is_pulled(&self) -> bool {
    self.pulled.load(Ordering::SeqCst)
  }

  pub(crate) fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::SeqCst)
  }
}

struct Demand {
  pulled: Arc<AtomicBool>,
  cancelled: Arc<AtomicBool>,
}

impl OutHandler for Demand {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.pulled.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.cancelled.store(true, Ordering::SeqCst);
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for UpstreamProbe {
  type Mat = UpstreamControl;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (pulled, cancelled) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_label("upstream");
    logic.set_out_handler(0, Box::new(Demand { pulled: pulled.clone(), cancelled: cancelled.clone() }));
    let demand = pulled.clone();
    let commands = logic.async_callback(move |cx, command| {
      demand.store(false, Ordering::SeqCst);
      match command {
        | Command::Push(element) => cx.push(OUT, element).map_err(StreamError::from_protocol),
        | Command::Complete => {
          cx.complete(OUT);
          Ok(())
        },
        | Command::Fail(error) => {
          cx.fail(OUT, error);
          Ok(())
        },
      }
    });
    Ok((logic, UpstreamControl { commands, pulled, cancelled }))
  }
}
