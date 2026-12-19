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

//! One interpreter turn per Quint action, including the interval between wake and dispatch.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{lazy_future_unfold::FutureSource, SourceStage},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::TestPromise;
use serde::Deserialize;

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
struct State {
  result:    String,
  requested: bool,
  cancelled: bool,
  delivered: bool,
  signals:   String,
}

#[derive(Deserialize)]
struct Step {
  event: String,
  #[serde(flatten)]
  state: State,
}

struct Sink(Arc<Mutex<Vec<String>>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab::<i32>(InletId::new(0))?;
    self.0.lock().unwrap().push(value.to_string());
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push("complete".into());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(error.to_string());
    cx.fail_stage(error);
    Ok(())
  }
}

struct Driver {
  graph:    GraphInterpreter,
  promise:  TestPromise<Option<i32>>,
  received: Arc<Mutex<Vec<String>>>,
  observed: State,
}

impl Driver {
  fn new(optional: bool) -> Self {
    let promise = TestPromise::<Option<i32>>::new();
    let sender = promise.clone();
    let stage = if optional {
      FutureSource::new_optional(move || sender.future())
    } else {
      FutureSource::new(move || {
        let future = sender.future();
        async move { future.await.map(|value| value.expect("a non-null outcome")) }
      })
    };
    let env = MaterializationEnv::empty();
    let attributes = Attributes::none();
    let (source, _) = stage.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).unwrap();
    let received = Arc::default();
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Sink(Arc::clone(&received))));
    let graph = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { graph, promise, received, observed: State { result: "pending".into(), ..State::default() } }
  }

  fn apply(&mut self, event: &str) -> &State {
    let inlet = InletId::new(0);
    match event {
      | "subscribe" => self.graph.init(),
      | "request" => {
        self.graph.with_stage_context(1, |cx| cx.pull(inlet)).unwrap().unwrap();
        self.observed.requested = true;
      },
      | "cancel" => {
        self.graph.with_stage_context(1, |cx| cx.cancel(inlet, None)).unwrap();
        self.graph.execute(64);
        self.observed.cancelled = self.graph.stage(0).is_finalized();
      },
      | "value" | "empty" | "failure" => {
        match event {
          | "failure" => self.promise.failure(StreamError::from_message("error")),
          | "empty" => self.promise.success(None),
          | _ => self.promise.success(Some(7)),
        }
        self.observed.result = event.to_owned();
      },
      | "dispatch" => self.observed.delivered = self.graph.run_async_inputs(8, 64) == 1,
      | other => panic!("unexpected action {other}"),
    }
    self.graph.execute(64);
    self.observed.signals = self.received.lock().unwrap().join(",");
    &self.observed
  }
}

fn replay(steps: &[Step]) -> Result<(), String> {
  let mut driver = Driver::new(steps.iter().any(|step| step.event == "empty"));
  for (index, step) in steps.iter().enumerate() {
    let actual = driver.apply(&step.event);
    if actual.signals != step.state.signals {
      return Err(format!(
        "step {index} {} signals: expected {:?}, got {:?}",
        step.event, step.state.signals, actual.signals
      ));
    }
    if actual != &step.state {
      return Err(format!("step {index} {} expected {:?}, got {actual:?}", step.event, step.state));
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(json).unwrap()
}

#[test]
fn replays_future_source() {
  let runs = traces(include_str!("stream_future_source_traces.json"));
  assert_eq!(runs.len(), 7);
  for (run, steps) in runs {
    assert!(!steps.is_empty(), "{run} has no actions");
    replay(&steps).unwrap_or_else(|error| panic!("{run} {error}"));
  }
}

#[test]
fn rejects_incorrect_dispatch_signals() {
  let runs = traces(include_str!("stream_future_source_mutant.json"));
  assert_eq!(
    replay(&runs["bugEarlyValueTest"]).unwrap_err(),
    r#"step 2 dispatch signals: expected "7,complete", got """#
  );
  assert_eq!(
    replay(&runs["bugSilentFailureTest"]).unwrap_err(),
    r#"step 2 dispatch signals: expected "", got "error""#
  );
  assert_eq!(replay(&runs["bugAfterCancelTest"]).unwrap_err(), r#"step 3 dispatch signals: expected "error", got """#);
}
