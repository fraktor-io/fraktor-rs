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

//! Real-runtime 1:1 MBT replay for `crates/stream/kernel/specs/interface/materialized_future_wake_contract.qnt`.
//!
//! Every trace runs three times, once per materialized handle: `SinkValue` from `HeadSink`,
//! `SinkCompletion` from `ForeachSink` and `IoResultFuture` from `OutputStreamSinkStage`, each on
//! a real `GraphInterpreter` behind a hand-driven upstream. Task A polls the original handle (and
//! the clone on `repollA`), task B polls the clone. A woken task polls its handle again from inside
//! the wake and records what it saw.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::OutputStreamSinkStage,
  operators::{basic_sources_sinks::HeadSink, sink::ForeachSink, SinkStage},
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::{BlockingByteSinkPort, PortIoError};
use serde::Deserialize;

const UPSTREAM: usize = 0;
const OUT: OutletId = OutletId::new(0);

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Step {
  action: String,
  outcome: String,
  wakes_a: usize,
  wakes_b: usize,
  seen_a: String,
  seen_b: String,
  polled: String,
}

#[derive(Clone, Copy, Debug)]
enum Kind {
  Head,
  Foreach,
  OutputStream,
}

const KINDS: [Kind; 3] = [Kind::Head, Kind::Foreach, Kind::OutputStream];

fn text<X>(outcome: Option<&Result<X, StreamError>>) -> String {
  match outcome {
    | None => "pending".into(),
    | Some(Ok(_)) => "ok".into(),
    | Some(Err(_)) => "failed".into(),
  }
}

type PollFn = dyn Fn(&mut Context<'_>) -> Poll<String> + Send + Sync;
type ValueFn = dyn Fn() -> String + Send + Sync;

/// One clone of a materialized handle, erased to the outcome text the spec uses.
struct Handle {
  poll: Box<PollFn>,
  value: Box<ValueFn>,
}

impl Handle {
  fn of<X: 'static, H>(handle: &H, value: fn(&H) -> Option<Result<X, StreamError>>) -> Self
  where
    H: Future<Output = Result<X, StreamError>> + Clone + Unpin + Send + Sync + 'static,
  {
    let polled = Mutex::new(handle.clone());
    let read = handle.clone();
    Self {
      poll: Box::new(move |cx| Pin::new(&mut *polled.lock().expect("handle")).poll(cx).map(|r| text(Some(&r)))),
      value: Box::new(move || text(value(&read).as_ref())),
    }
  }
}

/// A task that, when woken, polls its own clone again and records what that poll returned.
struct Task {
  handle: Handle,
  seen: Mutex<Vec<String>>,
}

impl Wake for Task {
  fn wake(self: Arc<Self>) {
    let seen = match (self.handle.poll)(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(outcome) => outcome,
      | Poll::Pending => "pending".into(),
    };
    self.seen.lock().expect("seen").push(seen);
  }
}

impl Task {
  fn observed(&self) -> (usize, String) {
    let seen = self.seen.lock().expect("seen");
    (seen.len(), seen.first().cloned().unwrap_or_else(|| "none".into()))
  }
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Writer;

impl BlockingByteSinkPort for Writer {
  fn write_all(&mut self, _: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

/// Materializes the sink of `kind` and returns its logic with clones for the original handle,
/// the clone, and the two tasks.
fn materialize(kind: Kind) -> (StageLogic, [Handle; 4]) {
  let attrs = Attributes::none();
  let env = MaterializationEnv::empty();
  let cx = CreateContext::new(&attrs, &env);
  match kind {
    | Kind::Head => {
      let (logic, handle) = HeadSink::<u32>::new().create_logic_and_materialized_value(0, &cx).expect("head");
      (logic, [(); 4].map(|()| Handle::of(&handle, |h| h.value())))
    },
    | Kind::Foreach => {
      let (logic, handle) =
        ForeachSink::<u32>::new(|_| {}).create_logic_and_materialized_value(0, &cx).expect("foreach");
      (logic, [(); 4].map(|()| Handle::of(&handle, |h| h.value())))
    },
    | Kind::OutputStream => {
      let stage = OutputStreamSinkStage::new(|| Ok(Box::new(Writer)), false);
      let (logic, handle) = stage.create_logic_and_materialized_value(0, &cx).expect("output stream");
      (logic, [(); 4].map(|()| Handle::of(&handle, |h| h.value())))
    },
  }
}

struct Harness {
  kind: Kind,
  graph: GraphInterpreter,
  original: Handle,
  clone: Handle,
  tasks: [Arc<Task>; 2],
  polled: String,
}

impl Harness {
  fn new(kind: Kind) -> Self {
    let (sink, [original, clone, own_a, own_b]) = materialize(kind);
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut graph =
      GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((UPSTREAM, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(32);
    let task = |handle| Arc::new(Task { handle, seen: Mutex::default() });
    Self { kind, graph, original, clone, tasks: [task(own_a), task(own_b)], polled: "none".into() }
  }

  fn drive(&mut self, signal: impl FnOnce(&mut StageContext<'_>)) -> Result<(), String> {
    self.graph.with_stage_context(UPSTREAM, signal).ok_or("upstream already stopped")?;
    self.graph.execute(32);
    self.polled = "none".into();
    Ok(())
  }

  fn poll(&mut self, via_clone: bool, task: usize) {
    let handle = if via_clone { &self.clone } else { &self.original };
    let waker = Waker::from(self.tasks[task].clone());
    self.polled = match (handle.poll)(&mut Context::from_waker(&waker)) {
      | Poll::Ready(outcome) => outcome,
      | Poll::Pending => "pending".into(),
    };
  }

  fn step(&mut self, action: &str) -> Result<(), String> {
    match action {
      | "init" => {},
      | "pollA" => self.poll(false, 0),
      | "pollB" => self.poll(true, 1),
      | "repollA" => self.poll(true, 0),
      | "finish" => match self.kind {
        | Kind::Head => self.drive(|cx| cx.push(OUT, 7_u32).expect("push"))?,
        | Kind::Foreach | Kind::OutputStream => self.drive(|cx| cx.complete(OUT))?,
      },
      | "failure" => self.drive(|cx| cx.fail(OUT, StreamError::from_message("upstream boom")))?,
      | "lateAbort" => {
        self.graph.try_abort(StreamError::from_error(AbruptTerminationError::new("late abort")));
        self.graph.execute(32);
        self.polled = "none".into();
      },
      | other => return Err(format!("unsupported action {other}")),
    }
    Ok(())
  }

  fn observe(&self) -> [(&'static str, String); 6] {
    let (wakes_a, seen_a) = self.tasks[0].observed();
    let (wakes_b, seen_b) = self.tasks[1].observed();
    [
      ("outcome", (self.original.value)()),
      ("wakesA", wakes_a.to_string()),
      ("wakesB", wakes_b.to_string()),
      ("seenA", seen_a),
      ("seenB", seen_b),
      ("polled", self.polled.clone()),
    ]
  }
}

fn expected(step: &Step) -> [String; 6] {
  [
    step.outcome.clone(),
    step.wakes_a.to_string(),
    step.wakes_b.to_string(),
    step.seen_a.clone(),
    step.seen_b.clone(),
    step.polled.clone(),
  ]
}

/// Replays every run of `json` against `kind` and returns the first divergence.
fn replay(json: &str, kind: Kind) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).expect("trace JSON");
  if runs.is_empty() {
    return Err("missing runs".into());
  }
  for (name, steps) in runs {
    let mut harness = Harness::new(kind);
    for (index, step) in steps.iter().enumerate() {
      harness.step(&step.action).map_err(|error| format!("{name} step {index} {}: {error}", step.action))?;
      for ((field, actual), want) in harness.observe().into_iter().zip(expected(step)) {
        if actual != want {
          return Err(format!("{name} step {index} {} {field} (expected {want}, actual {actual})", step.action));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn materialized_future_wake_replays_real_handles() {
  for kind in KINDS {
    replay(include_str!("materialized_future_wake_traces.json"), kind).unwrap_or_else(|d| panic!("{kind:?}: {d}"));
  }
}

#[test]
fn materialized_future_wake_rejects_lost_wakes() {
  for (json, divergence) in [
    (
      include_str!("materialized_future_wake_wake_last_only_traces.json"),
      "twoClonesFinishTest step 4 finish wakesA (expected 0, actual 1)",
    ),
    (
      include_str!("materialized_future_wake_late_waker_lost_traces.json"),
      "pollAfterFinishTest step 2 pollA polled (expected pending, actual ok)",
    ),
    (
      include_str!("materialized_future_wake_wake_before_store_traces.json"),
      "twoClonesFinishTest step 4 finish seenA (expected pending, actual ok)",
    ),
    (
      include_str!("materialized_future_wake_duplicate_wake_traces.json"),
      "twoClonesFinishTest step 4 finish wakesA (expected 2, actual 1)",
    ),
  ] {
    for kind in KINDS {
      assert_eq!(replay(json, kind), Err(divergence.to_owned()), "{kind:?}");
    }
  }
}
