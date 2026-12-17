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

//! Replay take and drop boundaries through live FlowWithContext stages.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const TRACES: &str = include_str!("window_limit_ops_traces.json");

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action:        String,
  op_mode:       u8,
  limit_left:    usize,
  phase:         u8,
  emitted_count: usize,
  dropped_count: usize,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Output {
  values:    Vec<usize>,
  completed: bool,
}

struct Sink(Arc<Mutex<Output>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (value, ()) = cx.grab::<(usize, ())>(IN)?;
    self.0.lock().unwrap().values.push(value);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    panic!("unexpected stream failure: {error}");
  }
}

struct Source;

impl OutHandler for Source {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn replay(fixture: &str, run: &str) -> Result<(), (usize, Output, Output)> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(fixture).unwrap();
  let rows = &traces[run];
  let initial = &rows[0];
  let flow = FlowWithContext::<usize, usize, ()>::as_source_with_context(|_| ());
  let (operator, push) = match initial.op_mode {
    | 4 => (flow.take(initial.limit_left), "takePush"),
    | 5 => (flow.drop(initial.limit_left), "dropPush"),
    | mode => panic!("unexpected operator {mode}"),
  };
  let output = Arc::new(Mutex::new(Output::default()));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Source));
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(Sink(output.clone())));
  let mut graph = GraphInterpreter::new(vec![source, operator.build_stage_logic(0, 1), sink], vec![
    Connection::new(Some((0, 0)), Some((1, 0))),
    Connection::new(Some((1, 0)), Some((2, 0))),
  ]);
  graph.init();
  for (step, row) in rows.iter().enumerate() {
    if step == 0 {
      assert_eq!(row.action, "all");
      graph.with_stage_context(2, |cx| cx.pull(IN).unwrap()).unwrap();
    } else {
      assert_eq!(row.action, push);
      graph.with_stage_context(0, |cx| cx.push(OUT, step).unwrap()).unwrap();
    }
    graph.execute(100);
    assert!(!graph.is_suspended());
    assert_eq!(row.emitted_count + row.dropped_count, step);
    assert!(row.phase <= 1);
    let expected = Output { values: (1..=step).skip(row.dropped_count).collect(), completed: row.phase == 1 };
    let mut actual = output.lock().unwrap();
    if *actual != expected {
      return Err((step, std::mem::take(&mut *actual), expected));
    }
  }
  Ok(())
}

#[test]
fn window_limit_ops_runs_replay() {
  replay(TRACES, "takeCompletesOnNthTest").unwrap();
  replay(TRACES, "dropTest").unwrap();
}

#[test]
fn window_limit_ops_rejects_late_take() {
  let mutant = include_str!("window_limit_ops_late_take_traces.json");
  assert_eq!(replay(TRACES, "takeCompletesOnNthTest"), Ok(()));
  let (step, actual, expected) = replay(mutant, "takeCompletesOnNthTest").unwrap_err();
  assert_eq!(step, 2);
  assert!(actual.completed && !expected.completed);
  assert_eq!(actual.values, expected.values);
}

#[test]
fn window_limit_ops_rejects_early_drop() {
  let mutant = include_str!("window_limit_ops_early_drop_traces.json");
  assert_eq!(replay(TRACES, "dropTest"), Ok(()));
  let (step, actual, expected) = replay(mutant, "dropTest").unwrap_err();
  assert_eq!(step, 1);
  assert!(actual.values.is_empty());
  assert_eq!(expected.values, [1]);
}
