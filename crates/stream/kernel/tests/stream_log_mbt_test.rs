// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the Quint log and logWithMarker runs through the Flow and Source DSLs.

extern crate fraktor_actor;

#[expect(dead_code, reason = "shared probes expose helpers used by sibling specs")]
mod support {
  mod log_probe;
  mod test_system;
  mod test_time;
  mod upstream_probe;

  pub(super) use log_probe::{CapturedLog, LogProbe};
  pub(super) use test_system::TestSystem;
  pub(super) use upstream_probe::{UpstreamControl, UpstreamProbe};
}

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker, LogPublisher},
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  materializer::StreamMaterializer,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use serde::Deserialize;
use serde_json::{json, Value};
use support::{CapturedLog, LogProbe, TestSystem, UpstreamControl, UpstreamProbe};

#[derive(Deserialize)]
struct Row {
  action: String,
  s: Value,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  actual: Value,
  expected: Value,
}

#[derive(Default)]
struct Output {
  sub: Mutex<Option<Arc<dyn Subscription>>>,
  items: Mutex<Vec<i32>>,
  terminal: Mutex<Option<Result<(), String>>>,
}

impl Subscriber<i32> for Output {
  fn on_subscribe(&self, sub: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.sub.lock().unwrap() = Some(sub);
    Ok(())
  }

  fn on_next(&self, item: i32) -> Result<(), StreamError> {
    self.items.lock().unwrap().push(item);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    *self.terminal.lock().unwrap() = Some(Err(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    *self.terminal.lock().unwrap() = Some(Ok(()));
    Ok(())
  }
}

#[derive(Clone, Copy, Debug)]
enum Path {
  Flow,
  Source,
}

const LEVELS: [LogLevel; 5] = [LogLevel::Off, LogLevel::Debug, LogLevel::Info, LogLevel::Warning, LogLevel::Error];

fn level(value: &Value) -> LogLevel {
  LEVELS[usize::try_from(value.as_u64().unwrap()).unwrap()]
}

struct Harness {
  _system: ActorSystem,
  _mat: StreamMaterializer,
  probe: LogProbe,
  origin: String,
  with_marker: bool,
  upstream: UpstreamControl,
  output: Arc<Output>,
  calls: Arc<AtomicUsize>,
  next: i32,
  config: Value,
  stopped_at: Option<usize>,
}

impl Harness {
  fn start(path: Path, config: &Value) -> Self {
    let with_marker = config["withMarker"].as_bool().unwrap();
    let (mut system, supervisor) = TestSystem::start("LogReplay");
    let probe = LogProbe::attach(&mut system);
    let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let default_name =
      if with_marker { "org.apache.pekko.stream.LogWithMarker" } else { "org.apache.pekko.stream.Log" };
    let origin = format!("{default_name}({})", supervisor.actor_ref().path());
    let source = Source::from_graph(GraphFragment::from_stage(UpstreamProbe));
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let throws = config["extractThrows"].as_bool().unwrap();
    let extract = move |item: &i32| {
      count.fetch_add(1, Ordering::SeqCst);
      assert!(!throws, "extract failed");
      *item
    };
    let marker = |_: &i32| LogMarker::new("probe-marker");
    let adapter = || LogPublisher::new(&system.event_stream(), "custom", LogClass::new(0));
    let marker_adapter = || LogMarkerAdapter::new(system.event_stream(), "custom", LogClass::new(0));
    type Logging = Flow<i32, i32, NotUsed>;
    let logged = match (path, with_marker, config["source"] == 1) {
      | (Path::Flow, false, false) => source.via_stage(Logging::log_with_extract("probe", extract)),
      | (Path::Flow, false, true) => {
        source.via_stage(Logging::log_with_extract_and_adapter("probe", extract, adapter()))
      },
      | (Path::Flow, true, false) => source.via_stage(Logging::log_with_marker_and_extract("probe", marker, extract)),
      | (Path::Flow, true, true) => {
        source.via_stage(Logging::log_with_marker_and_extract_and_adapter("probe", marker, extract, marker_adapter()))
      },
      | (Path::Source, false, false) => source.log_with_extract("probe", extract),
      | (Path::Source, false, true) => source.log_with_extract_and_adapter("probe", extract, adapter()),
      | (Path::Source, true, false) => source.log_with_marker_and_extract("probe", marker, extract),
      | (Path::Source, true, true) => {
        source.log_with_marker_and_extract_and_adapter("probe", marker, extract, marker_adapter())
      },
    };
    let levels = &config["levels"];
    let mut attrs =
      Attributes::log_levels(level(&levels["onElement"]), level(&levels["onFinish"]), level(&levels["onFailure"]));
    if config["decider"] == 1 {
      attrs = attrs.and(&Attributes::supervision_strategy(SupervisionDecider::resuming()));
    }
    let output = Arc::new(Output::default());
    let graph = logged.with_attributes(attrs).to(Sink::from_subscriber(output.clone()));
    let upstream = graph.run(&mat).expect("the stream runs");
    Self {
      _system: system,
      _mat: mat,
      probe,
      origin,
      with_marker,
      upstream,
      output,
      calls,
      next: 1,
      config: config.clone(),
      stopped_at: None,
    }
  }

  fn apply(&mut self, action: &str) {
    let sub = self.output.sub.lock().unwrap().clone().expect("on_subscribe");
    match action {
      | "downstreamPull" => sub.request(1).expect("request"),
      | "upstreamPush" => {
        self.upstream.push(self.next);
        self.next += 1;
      },
      | "upstreamFinish" => self.upstream.complete(),
      | "upstreamFail" => self.upstream.fail(StreamError::from_message("boom")),
      | "downstreamCancel" => sub.cancel().expect("cancel"),
      | other => panic!("unexpected action {other}"),
    }
  }

  fn record(&self, captured: &CapturedLog) -> Value {
    let source = if captured.source == "custom" {
      1
    } else {
      assert_eq!(captured.source, self.origin);
      0
    };
    let level = LEVELS.iter().position(|l| *l == captured.level).unwrap();
    let message = captured.message.strip_prefix("[probe] ").unwrap();
    let (kind, form) = if message.starts_with("Element: ") {
      (1, 0)
    } else if message == "Upstream finished." {
      (2, 0)
    } else if message == "Upstream failed." && captured.has_cause {
      assert_eq!(captured.cause_message.as_deref(), Some("boom"));
      (3, 1)
    } else if message.starts_with("Upstream failed, cause: ") && message.ends_with("boom") && !captured.has_cause {
      (3, 2)
    } else if message.starts_with("Downstream finished, cause: ") {
      (4, 0)
    } else {
      panic!("unexpected log {captured:?}")
    };
    if let Some(marker) = &captured.marker {
      assert_eq!(marker.name(), "probe-marker");
    }
    let marker = captured.marker.is_some();
    json!({"kind":kind,"level":level,"form":form,"source":source,"marker":marker})
  }

  fn observe(&mut self, expected_logs: usize) -> Value {
    let logs = self.probe.wait_for(expected_logs);
    let records: Vec<_> = logs.iter().map(|l| self.record(l)).collect();
    let elements = records.iter().filter(|r| r["kind"] == 1).count();
    let terminal = self.output.terminal.lock().unwrap().clone();
    let (phase, failed_by) = match terminal {
      | Some(Ok(())) => (1, 0),
      | Some(Err(error)) if error == "boom" => (2, 2),
      | Some(Err(error)) => {
        assert!(error.contains("extract failed"), "{error}");
        (2, 1)
      },
      | None if self.upstream.is_cancelled() => (3, 0),
      | None => (0, 0),
    };
    if phase != 0 {
      self.stopped_at.get_or_insert(records.len());
    }
    let items = self.output.items.lock().unwrap().clone();
    assert_eq!(items, (1..=i32::try_from(items.len()).unwrap()).collect::<Vec<_>>());
    let calls = self.calls.load(Ordering::SeqCst);
    let skipped = if self.config["decider"] == 1 { calls - items.len() } else { 0 };
    json!({
      "levels":self.config["levels"], "source":self.config["source"], "withMarker":self.with_marker,
      "decider":self.config["decider"], "extractThrows":self.config["extractThrows"],
      "nextElem":self.next, "pulled":phase == 0 && self.upstream.is_pulled(),
      "emitted":items.len(), "extractCalls":calls, "resumedSkips":skipped,
      "phase":phase, "failedBy":failed_by, "recordsAtStop":self.stopped_at.unwrap_or(0),
      "elementRecords":elements, "terminationRecords":records.len()-elements, "records":records,
    })
  }
}

fn replay(path: Path, rows: &[Row]) -> Option<Divergence> {
  assert!(rows.len() > 1);
  let mut harness = None;
  for (step, row) in rows.iter().enumerate() {
    if row.action.starts_with("initWith(") {
      harness = Some(Harness::start(path, &row.s));
    } else {
      harness.as_mut().expect("initial state").apply(&row.action);
    }
    let actual = harness.as_mut().unwrap().observe(row.s["records"].as_array().unwrap().len());
    if actual != row.s {
      return Some(Divergence { step, action: row.action.clone(), actual, expected: row.s.clone() });
    }
  }
  None
}

fn traces(data: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(data).expect("Quint runs")
}

#[test]
fn stream_log_runs_replay_on_interpreter() {
  let runs = traces(include_str!("stream_log_traces.json"));
  assert_eq!(runs.len(), 10);
  for (name, rows) in runs {
    for path in [Path::Flow, Path::Source] {
      assert_eq!(replay(path, &rows), None, "{path:?} {name}");
    }
  }
}

#[test]
fn stream_log_rejects_extract_when_off() {
  let mutant = traces(include_str!("stream_log_extract_when_off_traces.json"));
  let valid = traces(include_str!("stream_log_traces.json"));
  for name in ["plainLogDisabledElementTest", "disabledElementLoggingSkipsExtractTest"] {
    let actual = valid[name][2].s.clone();
    assert_eq!(actual["extractCalls"], 0);
    let mut expected = actual.clone();
    expected["extractCalls"] = json!(1);
    for path in [Path::Flow, Path::Source] {
      let diff = replay(path, &mutant[name]).expect("disabled extraction must diverge");
      assert_eq!(
        diff,
        Divergence { step: 2, action: "upstreamPush".into(), actual: actual.clone(), expected: expected.clone() },
        "{path:?} {name}"
      );
    }
  }
}

#[test]
fn stream_log_rejects_marker_on_finish() {
  let mutant = traces(include_str!("stream_log_marker_on_finish_traces.json"));
  let valid = traces(include_str!("stream_log_traces.json"));
  let name = "attributeLevelsAndMarkerTest";
  let actual = valid[name][3].s.clone();
  assert_eq!(actual["records"][1]["marker"], false);
  let mut expected = actual.clone();
  expected["records"][1]["marker"] = json!(true);
  for path in [Path::Flow, Path::Source] {
    let diff = replay(path, &mutant[name]).expect("marker on finish must diverge");
    assert_eq!(
      diff,
      Divergence { step: 3, action: "upstreamFinish".into(), actual: actual.clone(), expected: expected.clone() },
      "{path:?}"
    );
  }
}
