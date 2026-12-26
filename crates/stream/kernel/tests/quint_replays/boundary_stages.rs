// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A source and a sink for the two sides of an async boundary, both commanded from outside.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);

/// What a command does to its stage: the source emits or fails, the sink pulls or cancels.
#[derive(Clone, Copy)]
pub(crate) enum Command {
  Emit(usize),
  Fail,
  Pull,
  Cancel,
  /// Records `MARK` among what the sink got.
  Mark,
}

/// Stands for a callback among the elements, which count from 100.
pub(crate) const MARK: u32 = 0;

/// What crossed the boundary, as the two stages saw it.
#[derive(Default)]
pub(crate) struct Crossing {
  pub(crate) sent: u32,
  pub(crate) delivered: Vec<u32>,
  pub(crate) cancelled: bool,
  pub(crate) failed: bool,
  waiting: VecDeque<u32>,
  offered: u32,
  source: Option<AsyncCallback<Command>>,
  sink: Option<AsyncCallback<Command>>,
}

pub(crate) type Shared = Arc<Mutex<Crossing>>;

/// Sends `command` to the stage that runs it.
pub(crate) fn command(shared: &Shared, command: Command) {
  let callback = {
    let crossing = shared.lock().unwrap();
    match command {
      | Command::Emit(_) | Command::Fail => crossing.source.clone(),
      | Command::Pull | Command::Cancel | Command::Mark => crossing.sink.clone(),
    }
  };
  callback.expect("the stage was created").invoke(command);
}

/// Numbers its elements from 100.
#[derive(Clone)]
pub(crate) struct CommandedSource(pub(crate) Shared);

impl CommandedSource {
  fn push_next(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = if cx.is_available_out(OUT0) { self.0.lock().unwrap().waiting.pop_front() } else { None };
    if let Some(element) = next {
      self.0.lock().unwrap().sent += 1;
      cx.push(OUT0, element).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

impl OutHandler for CommandedSource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.push_next(cx)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancelled = true;
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for CommandedSource {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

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
    _: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outlets);
    logic.set_out_handler(0, Box::new(self.clone()));
    let source = self.clone();
    let callback = logic.async_callback(move |cx, command| {
      match command {
        | Command::Emit(count) => {
          {
            let mut crossing = source.0.lock().unwrap();
            for _ in 0..count {
              let element = 100 + crossing.offered;
              crossing.offered += 1;
              crossing.waiting.push_back(element);
            }
          }
          source.push_next(cx)?;
        },
        | _ => cx.fail_stage(StreamError::from_message("the source failed")),
      }
      Ok(())
    });
    self.0.lock().unwrap().source = Some(callback);
    Ok((logic, NotUsed))
  }
}

/// Pulls again after every element when `eager`, and only on [`Command::Pull`] otherwise.
#[derive(Clone)]
pub(crate) struct CommandedSink {
  pub(crate) shared: Shared,
  pub(crate) eager: bool,
}

impl InHandler for CommandedSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN0)?;
    self.shared.lock().unwrap().delivered.push(element);
    if self.eager {
      cx.pull(IN0).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.shared.lock().unwrap().failed = true;
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for CommandedSink {
  type Mat = NotUsed;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, Vec::new());
    logic.set_in_handler(0, Box::new(self.clone()));
    let eager = self.eager;
    logic.set_pre_start(move |cx| if eager { cx.pull(IN0).map_err(StreamError::from_protocol) } else { Ok(()) });
    let shared = self.shared.clone();
    let callback = logic.async_callback(move |cx, command| match command {
      | Command::Cancel => {
        cx.cancel(IN0, None);
        Ok(())
      },
      | Command::Mark => {
        shared.lock().unwrap().delivered.push(MARK);
        Ok(())
      },
      | _ => cx.pull(IN0).map_err(StreamError::from_protocol),
    });
    self.shared.lock().unwrap().sink = Some(callback);
    Ok((logic, NotUsed))
  }
}
