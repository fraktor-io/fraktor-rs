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

//! Port of `FlowLogWithMarkerSpec.scala` (10 cases) (#256).

extern crate fraktor_actor;

#[expect(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod log_probe;
  mod test_system;
  mod test_time;

  pub(super) use log_probe::{CapturedLog, LogProbe};
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  error, fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker},
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use support::{CapturedLog, LogProbe, TestSystem, TestTime};

#[derive(Debug, Clone)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Boom!")
  }
}

impl error::Error for TestError {}

fn setup(name: &str) -> (ActorSystem, StreamSupervisor, StreamMaterializer, LogProbe) {
  let (mut system, supervisor) = TestSystem::start(name);
  let probe = LogProbe::attach(&mut system);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, supervisor, materializer, probe)
}

fn log_src(supervisor: &StreamSupervisor) -> String {
  format!("org.apache.pekko.stream.LogWithMarker({})", supervisor.actor_ref().path())
}

type DrainAcc<T> = Arc<Mutex<(Result<Vec<T>, StreamError>, bool)>>;

struct DrainSub<T>(Option<DrainAcc<T>>);

impl<T: Send + 'static> Subscriber<T> for DrainSub<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: T) -> Result<(), StreamError> {
    if let Some(acc) = &self.0 {
      if let Ok(items) = acc.lock().expect("drain").0.as_mut() {
        items.push(element);
      }
    }
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    if let Some(acc) = &self.0 {
      acc.lock().expect("drain").0 = Err(error);
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    if let Some(acc) = &self.0 {
      acc.lock().expect("drain").1 = true;
    }
    Ok(())
  }
}

fn ignore_sink<T: Send + 'static>() -> Sink<T, NotUsed> {
  Sink::from_subscriber(Arc::new(DrainSub(None)))
}

fn assert_javadsl_counts(probe: &LogProbe) {
  let logs = probe.wait_for(8);
  let elem = logs
    .iter()
    .filter(|l| l.level == LogLevel::Debug && l.message.contains("Element: 1") && l.marker.is_some())
    .count();
  let finish = logs
    .iter()
    .filter(|l| l.level == LogLevel::Debug && l.message.contains("Upstream finished.") && l.marker.is_none())
    .count();
  assert_eq!((elem, finish), (4, 4));
}

#[test]
fn flow_log_with_marker_on_flow_debug_each_element() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-1");
  let debugging = Flow::<i32, i32, NotUsed>::log_with_marker("my-debug", |_| LogMarker::new("my-marker"));
  Source::from_vec(vec![1, 2]).via_stage(debugging).run_with(&ignore_sink(), &mat).expect("materialized");
  let src = log_src(&sup);
  assert_eq!(
    probe.wait_for(3),
    vec![
      CapturedLog::with_marker(LogLevel::Debug, &src, "[my-debug] Element: 1", LogMarker::new("my-marker")),
      CapturedLog::with_marker(LogLevel::Debug, &src, "[my-debug] Element: 2", LogMarker::new("my-marker")),
      CapturedLog::plain(LogLevel::Debug, &src, "[my-debug] Upstream finished."),
    ]
  );
}

#[test]
fn flow_log_with_marker_on_flow_allow_disabling_element_logging() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-2");
  let disable = Attributes::log_levels(LogLevelsAttribute::OFF, LogLevel::Debug, LogLevel::Debug);
  let marker_calls = Arc::new(AtomicUsize::new(0));
  let calls = marker_calls.clone();
  let debugging = Flow::<i32, i32, NotUsed>::log_with_marker("my-debug", move |_| {
    calls.fetch_add(1, Ordering::SeqCst);
    LogMarker::new("my-marker")
  });
  Source::from_vec(vec![1, 2])
    .via_stage(debugging)
    .with_attributes(disable)
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  assert_eq!(
    probe.wait_for(1),
    vec![CapturedLog::plain(LogLevel::Debug, log_src(&sup), "[my-debug] Upstream finished.")]
  );
  assert_eq!(marker_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn flow_log_with_marker_on_javadsl_flow_debug_each_element() {
  let (sys, _sup, mat, probe) = setup("FlowLogWithMarkerSpec-3");
  let custom = LogMarkerAdapter::new(sys.event_stream(), "com.example.ImportantLogger", LogClass::new(0));
  Source::single(1_i32)
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_marker("log-1", |_| LogMarker::new("marker-1")))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_marker_and_extract("log-2", |_| LogMarker::new("marker-2"), |i| *i))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_marker_and_extract_and_adapter(
      "log-3",
      |_| LogMarker::new("marker-3"),
      |i| *i,
      custom.clone(),
    ))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_marker_and_adapter("log-4", |_| LogMarker::new("marker-4"), custom))
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  assert_javadsl_counts(&probe);
}

#[test]
fn flow_log_with_marker_on_source_debug_each_element() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-4");
  Source::from_vec(vec![1, 2])
    .log_with_marker("flow-s2", |_| LogMarker::new("marker-s2"))
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  let src = log_src(&sup);
  assert_eq!(
    probe.wait_for(3),
    vec![
      CapturedLog::with_marker(LogLevel::Debug, &src, "[flow-s2] Element: 1", LogMarker::new("marker-s2")),
      CapturedLog::with_marker(LogLevel::Debug, &src, "[flow-s2] Element: 2", LogMarker::new("marker-s2")),
      CapturedLog::plain(LogLevel::Debug, &src, "[flow-s2] Upstream finished."),
    ]
  );
}

#[test]
fn flow_log_with_marker_on_source_allow_extracting_value_to_be_logged() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-5");
  Source::single((1_i32, "42".to_string()))
    .log_with_marker_and_extract("flow-s3", |_| LogMarker::new("marker-s3"), |c| c.1.clone())
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  let src = log_src(&sup);
  assert_eq!(
    probe.wait_for(2),
    vec![
      CapturedLog::with_marker(LogLevel::Debug, &src, "[flow-s3] Element: 42", LogMarker::new("marker-s3")),
      CapturedLog::plain(LogLevel::Debug, &src, "[flow-s3] Upstream finished."),
    ]
  );
}

#[test]
fn flow_log_with_marker_on_source_log_upstream_failure() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-6");
  Source::<i32>::failed(StreamError::from_error(TestError))
    .log_with_marker("flow-4", |_| LogMarker::new("marker-4"))
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");

  assert_eq!(
    probe.wait_for(1),
    vec![CapturedLog {
      level: LogLevel::Error,
      source: log_src(&sup),
      message: "[flow-4] Upstream failed.".into(),
      has_cause: true,
      cause_message: Some("Boom!".into()),
      marker: None,
    }]
  );
}

#[test]
fn flow_log_with_marker_on_source_allow_passing_in_custom_logging_adapter() {
  let (sys, _sup, mat, probe) = setup("FlowLogWithMarkerSpec-7");
  let custom_src = "com.example.ImportantLogger(pekko://FlowLogWithMarkerSpec-7)";
  let custom = LogMarkerAdapter::new(sys.event_stream(), custom_src, LogClass::new(0));
  let marker = LogMarker::new("marker-5");
  let expected_marker = marker.clone();
  Source::single(42)
    .log_with_marker_and_adapter("flow-5", move |_| marker.clone(), custom)
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");

  assert_eq!(
    probe.wait_for(2),
    vec![
      CapturedLog::with_marker(LogLevel::Debug, custom_src, "[flow-5] Element: 42", expected_marker),
      CapturedLog::plain(LogLevel::Debug, custom_src, "[flow-5] Upstream finished."),
    ]
  );
}

#[test]
fn flow_log_with_marker_on_source_allow_configuring_log_levels_via_attributes() {
  let (_sys, sup, mat, probe) = setup("FlowLogWithMarkerSpec-8");
  let attrs = Attributes::log_levels(LogLevel::Warning, LogLevel::Info, LogLevel::Debug);
  Source::single(42)
    .log_with_marker("flow-6", |_| LogMarker::new("marker-6"))
    .with_attributes(attrs.clone())
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");

  let src = log_src(&sup);
  assert_eq!(
    probe.wait_for(2),
    vec![
      CapturedLog::with_marker(LogLevel::Warning, &src, "[flow-6] Element: 42", LogMarker::new("marker-6")),
      CapturedLog::plain(LogLevel::Info, &src, "[flow-6] Upstream finished."),
    ]
  );
  probe.clear();
  Source::<i32>::failed(StreamError::from_error(TestError))
    .log_with_marker("flow-6e", |_| LogMarker::new("marker-6e"))
    .with_attributes(attrs)
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  assert_eq!(
    probe.wait_for(1),
    vec![CapturedLog::plain(LogLevel::Debug, &src, "[flow-6e] Upstream failed, cause: TestError: Boom!")]
  );
}

#[test]
fn flow_log_with_marker_on_source_follow_supervision_strategy_when_exception_thrown() {
  let (mut sys, _sup, mat, _probe) = setup("FlowLogWithMarkerSpec-9");
  let src = Source::from_vec(vec![1, 2, 3, 4, 5])
    .log_with_marker_and_extract("hi", |_| LogMarker::new("marker-hi"), |_| -> String { panic!("boom") })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let acc = Arc::new(Mutex::new((Ok(Vec::new()), false)));
  src.run_with(&Sink::from_subscriber(Arc::new(DrainSub(Some(acc.clone())))), &mat).expect("materialized");
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while !acc.lock().expect("drain").1 && Instant::now() < deadline {
    sys.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  let (items, completed) = acc.lock().expect("drain").clone();
  assert!(completed);
  assert!(items.expect("resumed").is_empty());
}

#[test]
fn flow_log_with_marker_on_javadsl_source_debug_each_element() {
  let (sys, _sup, mat, probe) = setup("FlowLogWithMarkerSpec-10");
  let custom = LogMarkerAdapter::new(sys.event_stream(), "com.example.ImportantLogger", LogClass::new(0));
  Source::single(1_i32)
    .log_with_marker("log-1", |_| LogMarker::new("marker-1"))
    .log_with_marker_and_extract("log-2", |_| LogMarker::new("marker-2"), |i| *i)
    .log_with_marker_and_extract_and_adapter("log-3", |_| LogMarker::new("marker-3"), |i| *i, custom.clone())
    .log_with_marker_and_adapter("log-4", |_| LogMarker::new("marker-4"), custom)
    .run_with(&ignore_sink(), &mat)
    .expect("materialized");
  assert_javadsl_counts(&probe);
}
