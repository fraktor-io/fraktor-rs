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

use alloc::{
  format,
  string::{String, ToString},
};
use std::{
  mem::take,
  sync::{Arc as StdArc, Mutex},
};

use super::*;
use crate::kernel::{
  boundary::IslandOutputBoundary,
  interpreter::{Connection, GraphInterpreter},
  stage::InHandler,
};

const LIMIT: usize = 100;

type Log = StdArc<Mutex<Vec<String>>>;

struct Upstream(Log);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(format!("cancelled {:?}", cause.map(|cause| cause.to_string())));
    cx.complete_stage();
    Ok(())
  }
}

struct Downstream(Log);

impl InHandler for Downstream {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push("completed".into());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(format!("failed {error}"));
    cx.complete_stage();
    Ok(())
  }
}

/// `upstream ~> (output boundary | input boundary) ~> downstream` on two started interpreters.
fn islands() -> ([GraphInterpreter; 2], [Log; 2]) {
  let logs = [Log::default(), Log::default()];
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream(logs[0].clone())));
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(Downstream(logs[1].clone())));
  let (output, output_logic, to_up) = IslandOutputBoundary::build(0);
  let (input, input_logic, to_down) = IslandInputBoundary::build(0, 2);
  output.connect_downstream(to_down);
  input.connect_upstream(to_up);
  let wire = || vec![Connection::new(Some((0, 0)), Some((1, 0)))];
  let mut islands = [
    GraphInterpreter::new(vec![upstream, output_logic], wire()),
    GraphInterpreter::new(vec![input_logic, downstream], wire()),
  ];
  islands.iter_mut().for_each(GraphInterpreter::init);
  islands.iter_mut().for_each(run);
  (islands, logs)
}

fn run(island: &mut GraphInterpreter) {
  island.run_async_inputs(LIMIT, LIMIT);
  island.execute(LIMIT);
}

fn taken(log: &Log) -> Vec<String> {
  take(&mut log.lock().unwrap())
}

fn reason() -> StreamError {
  StreamError::from_message("the actor stopped")
}

#[test]
fn an_abort_fails_downstream_and_cancels_a_running_upstream_without_a_cause() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  down.try_abort(reason());
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  run(&mut up);
  assert_eq!(taken(&up_log), ["cancelled None"]);
  assert!(up.is_completed());
}

#[test]
fn an_abort_fails_an_input_that_holds_elements_of_a_completed_upstream() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  up.with_stage_context(0, |cx| {
    cx.push(OutletId::new(0), 1).expect("the prefetch");
    cx.complete(OutletId::new(0));
  });
  run(&mut up);
  run(&mut down);
  assert_eq!(taken(&down_log), [""; 0], "the element waits for demand");
  down.try_abort(reason());
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  run(&mut up);
  assert_eq!(taken(&up_log), [""; 0], "a completed upstream is not cancelled");
}

#[test]
fn the_next_island_fails_with_the_reason_of_an_aborted_one() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  up.try_abort(reason());
  assert_eq!(taken(&up_log), [""; 0]);
  run(&mut down);
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  assert!(down.is_completed());
}

struct PushThenSignal(usize, AsyncCallback<DownstreamBoundaryEvent>);

impl OutHandler for PushThenSignal {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0 += 1;
    if self.0 <= 2 {
      cx.push(OutletId::new(0), self.0).expect("requested");
    } else {
      self.1.invoke_boundary(DownstreamBoundaryEvent::Complete);
    }
    Ok(())
  }
}

#[test]
fn unbatched_singles_precede_the_next_pull_signal_before_the_turn_flushes() {
  let events = Log::default();
  let seen = events.clone();
  let mut observer = StageLogic::new(vec![], vec![]);
  observer.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let wire = observer.async_callback(move |_, event| {
    let message = match event {
      | DownstreamBoundaryEvent::Next(elem) => format!("next {}", elem.downcast::<usize>().unwrap()),
      | DownstreamBoundaryEvent::NextBatch(_) => "batch".into(),
      | DownstreamBoundaryEvent::Complete => "signal".into(),
      | DownstreamBoundaryEvent::Subscribed => "subscribed".into(),
      | DownstreamBoundaryEvent::Error(error) => format!("failed {error}"),
    };
    seen.lock().unwrap().push(message);
    Ok(())
  });
  let mut receiver = GraphInterpreter::new(vec![observer], vec![]);
  receiver.init();
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(PushThenSignal(0, wire.clone())));
  let (output, logic, request) = IslandOutputBoundary::build_with_batching(0, true);
  output.connect_downstream(wire);
  let mut sender = GraphInterpreter::new(vec![source, logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sender.init();
  request.invoke_boundary(UpstreamBoundaryEvent::RequestMore(3));
  run(&mut sender);
  run(&mut receiver);
  assert_eq!(taken(&events), ["next 1", "next 2", "signal"]);
}
