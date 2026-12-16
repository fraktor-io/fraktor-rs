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

//! Replays basic source demand and terminal signals through the graph interpreter.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::{
  iter::from_fn,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{RecoverSource, SourceStage},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{load, mismatch};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  All,
  SingleSourcePull,
  IteratorPull,
  UnknownIteratorPull,
  ObserveIteratorEnd,
  FailedSourcePreStart,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot {
  phase: u8,
  emitted_count: usize,
  iter_remaining: usize,
}

#[derive(Default)]
struct Signals {
  items: Vec<i32>,
  terminal: Option<Result<(), StreamError>>,
}

struct Probe(Arc<Mutex<Signals>>);

impl InHandler for Probe {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<i32>(InletId::new(0))?;
    self.0.lock().unwrap().items.push(item);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    assert!(self.0.lock().unwrap().terminal.replace(Ok(())).is_none());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    assert!(self.0.lock().unwrap().terminal.replace(Err(error)).is_none());
    cx.complete_stage();
    Ok(())
  }
}

fn filtered_tail() -> impl Iterator<Item = i32> {
  [11, 23, 0].into_iter().filter(|&item| item != 0)
}

fn driver(run: &str) -> impl FnMut(Action) -> Snapshot {
  let failure = StreamError::from_message("source failed");
  let (source, input): (_, &[i32]) = match run {
    | "singleAndIteratorSourceTest" => (RecoverSource::single(11), &[11]),
    | "iteratorExhaustionTest" => (RecoverSource::from_iterator(|| [11, 23].into_iter()), &[11, 23]),
    | "positiveIteratorBoundTest" => (RecoverSource::from_iterator(filtered_tail), &[11, 23]),
    | "unknownIteratorBoundTest" => {
      let source = RecoverSource::from_iterator(|| {
        let mut values = [11, 23].into_iter();
        from_fn(move || values.next())
      });
      (source, &[11, 23])
    },
    | "failedSourceEmitsErrorImmediatelyTest" => (RecoverSource::failed(failure.clone()), &[]),
    | _ => panic!("unknown run {run}"),
  };
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let (logic, _) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
  let signals = Arc::new(Mutex::new(Signals::default()));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Probe(signals.clone())));
  let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  move |action| {
    match action {
      | Action::All => {
        if !input.is_empty() {
          graph.init();
        }
      },
      | Action::FailedSourcePreStart => graph.init(),
      | Action::SingleSourcePull | Action::IteratorPull | Action::UnknownIteratorPull | Action::ObserveIteratorEnd => {
        graph.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
      },
    }
    graph.execute(32);
    assert!(!graph.is_suspended());
    let observed = signals.lock().unwrap();
    let phase = match &observed.terminal {
      | None => 0,
      | Some(Ok(())) => 1,
      | Some(Err(error)) => {
        assert!(error.same_instance(&failure));
        2
      },
    };
    assert_eq!(graph.is_completed(), phase != 0);
    let emitted_count = observed.items.len();
    assert_eq!(observed.items, input[..emitted_count]);
    Snapshot { phase, emitted_count, iter_remaining: input.len() - emitted_count }
  }
}

#[test]
fn basic_sources_replay() {
  let runs = load(include_str!("basic_sources_sinks_traces.json"));
  assert_eq!(runs.len(), 5);
  for run in [
    "singleAndIteratorSourceTest",
    "iteratorExhaustionTest",
    "unknownIteratorBoundTest",
    "positiveIteratorBoundTest",
    "failedSourceEmitsErrorImmediatelyTest",
  ] {
    let rows = &runs[run];
    assert_eq!(mismatch(rows, driver(run)), None, "{run}");
  }
}

#[test]
fn rejects_double_emission() {
  let runs = load(include_str!("basic_sources_sinks_double_emit_traces.json"));
  let run = "singleAndIteratorSourceTest";
  let diff = mismatch(&runs[run], driver(run)).expect("two emissions must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.emitted_count), (1, Action::SingleSourcePull, 1));
  assert_eq!(diff.expected, Snapshot { emitted_count: 2, ..diff.actual });
}

#[test]
fn rejects_false_success() {
  let runs = load(include_str!("basic_sources_sinks_false_success_traces.json"));
  let run = "failedSourceEmitsErrorImmediatelyTest";
  let diff = mismatch(&runs[run], driver(run)).expect("a successful failed source must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.phase), (1, Action::FailedSourcePreStart, 2));
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_delayed_completion() {
  let runs = load(include_str!("basic_sources_sinks_delayed_completion_traces.json"));
  let run = "iteratorExhaustionTest";
  let diff = mismatch(&runs[run], driver(run)).expect("waiting for another pull must diverge");
  assert_eq!((diff.step, diff.action), (2, Action::IteratorPull));
  assert_eq!(diff.actual, Snapshot { phase: 1, emitted_count: 2, iter_remaining: 0 });
  assert_eq!(diff.expected, Snapshot { phase: 0, ..diff.actual });
}

#[test]
fn rejects_premature_completion() {
  let runs = load(include_str!("basic_sources_sinks_premature_completion_traces.json"));
  let run = "unknownIteratorBoundTest";
  let diff = mismatch(&runs[run], driver(run)).expect("an unknown bound cannot establish exhaustion");
  assert_eq!((diff.step, diff.action), (2, Action::UnknownIteratorPull));
  assert_eq!(diff.actual, Snapshot { phase: 0, emitted_count: 2, iter_remaining: 0 });
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}

#[test]
fn rejects_positive_bound_completion() {
  let mut input = filtered_tail();
  assert_eq!((input.next(), input.next()), (Some(11), Some(23)));
  assert_eq!(input.size_hint().1, Some(1));
  assert_eq!(input.next(), None);

  let runs = load(include_str!("basic_sources_sinks_positive_bound_completion_traces.json"));
  let run = "positiveIteratorBoundTest";
  let diff = mismatch(&runs[run], driver(run)).expect("a positive upper bound cannot establish exhaustion");
  assert_eq!((diff.step, diff.action), (2, Action::IteratorPull));
  assert_eq!(diff.actual, Snapshot { phase: 0, emitted_count: 2, iter_remaining: 0 });
  assert_eq!(diff.expected, Snapshot { phase: 1, ..diff.actual });
}
