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

//! SCN-SSC-004 of io_stream_converters.qnt. Adapter queues are tracked in #702.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::{InputStreamSourceStage, IoResultFuture, OutputStreamSinkStage},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::{BlockingByteSinkPort, BlockingByteSourcePort, IoErrorKind, PortIoError};
use serde::Deserialize;

#[derive(Default, Clone)]
struct Reader {
  fail:   Arc<AtomicBool>,
  closes: Arc<AtomicUsize>,
}

impl BlockingByteSourcePort for Reader {
  fn read(&mut self, _: &mut [u8]) -> Result<usize, PortIoError> {
    if self.fail.load(Ordering::SeqCst) {
      return Err(PortIoError::new(IoErrorKind::Other, "read failed"));
    }
    Ok(0)
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct Writer(Arc<AtomicUsize>);

impl BlockingByteSinkPort for Writer {
  fn write_all(&mut self, _: &[u8]) -> Result<(), PortIoError> {
    panic!("unexpected write")
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct Peer;

impl InHandler for Peer {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    panic!("unexpected input")
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn start(stages: Vec<StageLogic>) -> GraphInterpreter {
  let mut interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interpreter.init();
  interpreter.execute(100);
  interpreter
}

struct Streams {
  input:         GraphInterpreter,
  output:        GraphInterpreter,
  reader:        Reader,
  writer_closes: Arc<AtomicUsize>,
  read_result:   IoResultFuture,
  write_result:  IoResultFuture,
}

impl Streams {
  fn new() -> Self {
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(&attrs, &env);
    let reader = Reader::default();
    let port = reader.clone();
    let stage = InputStreamSourceStage::new(move || Ok(Box::new(port.clone())), 8);
    let (source, read_result) = stage.create_logic_and_materialized_value(0, &cx).unwrap();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Peer));
    let input = start(vec![source, downstream]);

    let writer_closes = Arc::new(AtomicUsize::new(0));
    let closes = writer_closes.clone();
    let stage = OutputStreamSinkStage::new(move || Ok(Box::new(Writer(closes.clone()))), false);
    let (sink, write_result) = stage.create_logic_and_materialized_value(0, &cx).unwrap();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Peer));
    let output = start(vec![upstream, sink]);
    Self { input, output, reader, writer_closes, read_result, write_result }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "issReadEnd" | "issReadFails" => {
        self.reader.fail.store(action == "issReadFails", Ordering::SeqCst);
        self.input.with_stage_context(1, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
        self.input.execute(100);
      },
      | "issCancel" => {
        self.input.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None)).unwrap();
        self.input.execute(100);
      },
      | "issAbruptStop" | "bugCloseStreamTwice" => self.input.finish(),
      | "ossFails" => {
        // Keep postStop separate so the failed future is observable before close.
        self.output.with_stage_context(1, |cx| cx.set_keep_going(true)).unwrap();
        self
          .output
          .with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream")))
          .unwrap();
        self.output.execute(100);
      },
      | "ossPostStop" | "bugPostStopOverridesFailure" => self.output.finish(),
      | _ => panic!("unknown action {action}"),
    }
  }

  fn observe(&self, previous: &State) -> State {
    let input = outcome(&self.read_result);
    let output = outcome(&self.write_result);
    State {
      iss_closes:          self.reader.closes.load(Ordering::SeqCst),
      iss_mat:             input,
      iss_mat_completions: previous.iss_mat_completions + usize::from(input != 0 && previous.iss_mat != input),
      iss_stopped:         self.input.stage(0).is_finalized(),
      oss_closes:          self.writer_closes.load(Ordering::SeqCst),
      oss_mat:             output,
      oss_mat_completions: previous.oss_mat_completions + usize::from(output != 0 && previous.oss_mat != output),
      oss_stopped:         self.output.stage(1).is_finalized(),
    }
  }
}

fn outcome(result: &IoResultFuture) -> u8 {
  match result.value() {
    | None => 0,
    | Some(Ok(io)) if io.was_successful() => 1,
    | Some(_) => 2,
  }
}

#[derive(Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct State {
  iss_closes:          usize,
  iss_mat:             u8,
  iss_mat_completions: usize,
  iss_stopped:         bool,
  oss_closes:          usize,
  oss_mat:             u8,
  oss_mat_completions: usize,
  oss_stopped:         bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  st:     State,
}

#[derive(Debug)]
struct Divergence {
  action:   String,
  expected: State,
  actual:   State,
}

fn replay(json: &str, count: usize) -> Result<(), Divergence> {
  let traces: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  assert_eq!(traces.len(), count);
  for steps in traces.into_values() {
    assert!(steps.len() > 1);
    let mut streams = Streams::new();
    let mut previous = State::default();
    for Step { action, st } in steps {
      streams.apply(&action);
      let actual = streams.observe(&previous);
      if actual != st {
        return Err(Divergence { action, expected: st, actual });
      }
      previous = actual;
    }
  }
  Ok(())
}

#[test]
fn blocking_streams_replay_resource_lifecycles() {
  replay(include_str!("io_stream_converters_traces.json"), 4).unwrap();
}

#[test]
fn blocking_streams_reject_double_close_and_overwritten_failure() {
  let double = replay(include_str!("io_stream_converters_double_close_traces.json"), 1).unwrap_err();
  assert_eq!(double.action, "bugCloseStreamTwice");
  assert_eq!((double.expected.iss_closes, double.actual.iss_closes), (2, 1));
  let overwrite = replay(include_str!("io_stream_converters_overwrite_failure_traces.json"), 1).unwrap_err();
  assert_eq!(overwrite.action, "bugPostStopOverridesFailure");
  assert_eq!((overwrite.expected.oss_mat, overwrite.actual.oss_mat), (1, 2));
  assert_eq!((overwrite.expected.oss_mat_completions, overwrite.actual.oss_mat_completions), (2, 1));
}
