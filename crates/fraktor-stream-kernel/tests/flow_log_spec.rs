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

//! Port of `FlowLogSpec.scala` (10 cases) (#256).

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod test_system;
  mod test_time;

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

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    logging::{Debug, Error, Info, LogClass, LogEvent, LogLevel, LogPublisher, Warning},
  },
  event::EventClass,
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
use support::{TestSystem, TestTime};

#[derive(Debug, Clone)]
struct TestException;

impl fmt::Display for TestException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Boom!")
  }
}

impl error::Error for TestException {}

#[derive(Debug, Clone, PartialEq)]
struct CapturedLog {
  level: LogLevel,
  source: String,
  message: String,
  has_cause: bool,
  cause_message: Option<String>,
}

impl CapturedLog {
  fn plain(level: LogLevel, source: impl Into<String>, message: impl Into<String>) -> Self {
    Self { level, source: source.into(), message: message.into(), has_cause: false, cause_message: None }
  }

  fn from_event<E: LogEvent>(level: LogLevel, ev: &E) -> Self {
    Self::plain(level, ev.log_source(), ev.message().unwrap_or_default())
  }
}

struct LogProbe {
  records: Arc<Mutex<Vec<CapturedLog>>>,
  system: WeakActorSystem,
}

static PROBE_COUNTER: AtomicUsize = AtomicUsize::new(0);

impl LogProbe {
  fn attach(system: &mut ActorSystem) -> Self {
    let stream = system.event_stream();
    stream.set_log_level(LogLevel::Debug);
    let records = Arc::new(Mutex::new(Vec::new()));
    let sink = records.clone();
    let name = format!("logProbe-{}", PROBE_COUNTER.fetch_add(1, Ordering::Relaxed));
    let reference = system.function_ref(&name, move |_sender, message| {
      let captured = message
        .downcast_ref::<Debug>()
        .map(|ev| CapturedLog::from_event(LogLevel::Debug, ev))
        .or_else(|| message.downcast_ref::<Info>().map(|ev| CapturedLog::from_event(LogLevel::Info, ev)))
        .or_else(|| message.downcast_ref::<Warning>().map(|ev| CapturedLog::from_event(LogLevel::Warning, ev)))
        .or_else(|| {
          message.downcast_ref::<Error>().map(|ev| {
            let mut log = CapturedLog::from_event(LogLevel::Error, ev);
            log.has_cause = ev.cause().is_some();
            log.cause_message = ev.cause_message().map(str::to_string);
            log
          })
        });
      if let Some(entry) = captured {
        sink.lock().expect("log probe records").push(entry);
      }
    });
    for class in
      [EventClass::of::<Debug>(), EventClass::of::<Info>(), EventClass::of::<Warning>(), EventClass::of::<Error>()]
    {
      stream.subscribe(Some(reference.clone()), class);
    }
    Self { records, system: system.downgrade() }
  }

  fn wait_for(&self, expected_count: usize) -> Vec<CapturedLog> {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    loop {
      self.system.run_until_idle();
      let len = self.records.lock().expect("log probe").len();
      if len >= expected_count || Instant::now() >= deadline {
        break;
      }
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    self.records.lock().expect("log probe").clone()
  }

  fn clear(&self) {
    self.system.run_until_idle();
    self.records.lock().expect("log probe").clear();
  }
}

fn setup(name: &str) -> (ActorSystem, StreamSupervisor, StreamMaterializer, LogProbe) {
  let (mut system, supervisor) = TestSystem::start(name);
  let probe = LogProbe::attach(&mut system);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, supervisor, materializer, probe)
}

fn log_src(supervisor: &StreamSupervisor) -> String {
  format!("org.apache.pekko.stream.Log({})", supervisor.actor_ref().path())
}

type DrainAcc<T> = Arc<Mutex<(Result<Vec<T>, StreamError>, bool)>>;

struct DrainSub<T>(Option<DrainAcc<T>>);

impl<T: Send + 'static> Subscriber<T> for DrainSub<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    subscription.request(i64::MAX);
  }

  fn on_next(&self, element: T) {
    if let Some(acc) = &self.0 {
      if let Ok(items) = acc.lock().expect("drain").0.as_mut() {
        items.push(element);
      }
    }
  }

  fn on_error(&self, error: StreamError) {
    if let Some(acc) = &self.0 {
      acc.lock().expect("drain").0 = Err(error);
    }
  }

  fn on_complete(&self) {
    if let Some(acc) = &self.0 {
      acc.lock().expect("drain").1 = true;
    }
  }
}

fn ignore_sink<T: Send + 'static>() -> Sink<T, ()> {
  Sink::from_subscriber(Arc::new(DrainSub(None)))
}

fn assert_plain(probe: &LogProbe, src: &str, expected: &[(LogLevel, &str)]) {
  let want: Vec<_> = expected.iter().map(|(lvl, msg)| CapturedLog::plain(*lvl, src, *msg)).collect();
  assert_eq!(probe.wait_for(want.len()), want);
}

#[test]
fn flow_log_on_flow_debug_each_element() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-1");
  let debugging = Flow::<i32, i32, NotUsed>::log("my-debug");
  let () = Source::from_vec(vec![1, 2]).via_stage(debugging).run_with(&ignore_sink(), &mat);
  assert_plain(
    &probe,
    &log_src(&sup),
    &[
      (LogLevel::Debug, "[my-debug] Element: 1"),
      (LogLevel::Debug, "[my-debug] Element: 2"),
      (LogLevel::Debug, "[my-debug] Upstream finished."),
    ],
  );
}

#[test]
fn flow_log_on_flow_allow_disabling_element_logging() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-2");
  let disable = Attributes::log_levels(LogLevelsAttribute::OFF, LogLevel::Debug, LogLevel::Debug);
  let debugging = Flow::<i32, i32, NotUsed>::log("my-debug");
  let () = Source::from_vec(vec![1, 2]).via_stage(debugging).with_attributes(disable).run_with(&ignore_sink(), &mat);
  assert_plain(&probe, &log_src(&sup), &[(LogLevel::Debug, "[my-debug] Upstream finished.")]);
}

fn assert_javadsl_counts(probe: &LogProbe) {
  let logs = probe.wait_for(8);
  let elem = logs.iter().filter(|l| l.level == LogLevel::Debug && l.message.contains("Element: 1")).count();
  let finish = logs.iter().filter(|l| l.level == LogLevel::Debug && l.message.contains("Upstream finished.")).count();
  assert_eq!((elem, finish), (4, 4));
}

#[test]
fn flow_log_on_javadsl_flow_debug_each_element() {
  let (sys, _sup, mat, probe) = setup("FlowLogSpec-3");
  let custom = LogPublisher::new(&sys.event_stream(), "com.example.ImportantLogger", LogClass::new(0));
  let () = Source::single(1_i32)
    .via_stage(Flow::<i32, i32, NotUsed>::log("log-1"))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_extract("log-2", |i| *i))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_extract_and_adapter("log-3", |i| *i, custom.clone()))
    .via_stage(Flow::<i32, i32, NotUsed>::log_with_adapter("log-4", custom))
    .run_with(&ignore_sink(), &mat);
  assert_javadsl_counts(&probe);
}

#[test]
fn flow_log_on_source_debug_each_element() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-4");
  let () = Source::from_vec(vec![1, 2]).log("flow-s2").run_with(&ignore_sink(), &mat);

  assert_plain(
    &probe,
    &log_src(&sup),
    &[
      (LogLevel::Debug, "[flow-s2] Element: 1"),
      (LogLevel::Debug, "[flow-s2] Element: 2"),
      (LogLevel::Debug, "[flow-s2] Upstream finished."),
    ],
  );
}

#[test]
fn flow_log_on_source_allow_extracting_value_to_be_logged() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-5");
  let () = Source::single((1_i32, "42".to_string()))
    .log_with_extract("flow-s3", |c| c.1.clone())
    .run_with(&ignore_sink(), &mat);

  assert_plain(
    &probe,
    &log_src(&sup),
    &[(LogLevel::Debug, "[flow-s3] Element: 42"), (LogLevel::Debug, "[flow-s3] Upstream finished.")],
  );
}

#[test]
fn flow_log_on_source_log_upstream_failure() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-6");
  let () = Source::<i32>::failed(StreamError::from_error(TestException)).log("flow-4").run_with(&ignore_sink(), &mat);

  assert_eq!(
    probe.wait_for(1),
    vec![CapturedLog {
      level: LogLevel::Error,
      source: log_src(&sup),
      message: "[flow-4] Upstream failed.".into(),
      has_cause: true,
      cause_message: Some("Boom!".into()),
    }]
  );
}

#[test]
fn flow_log_on_source_allow_passing_in_custom_logging_adapter() {
  let (sys, _sup, mat, probe) = setup("FlowLogSpec-7");
  let custom_src = "com.example.ImportantLogger(pekko://FlowLogSpec-7)";
  let custom = LogPublisher::new(&sys.event_stream(), custom_src, LogClass::new(0));
  let () = Source::single(42).log_with_adapter("flow-5", custom).run_with(&ignore_sink(), &mat);

  assert_plain(
    &probe,
    custom_src,
    &[(LogLevel::Debug, "[flow-5] Element: 42"), (LogLevel::Debug, "[flow-5] Upstream finished.")],
  );
}

#[test]
fn flow_log_on_source_allow_configuring_log_levels_via_attributes() {
  let (_sys, sup, mat, probe) = setup("FlowLogSpec-8");
  let attrs = Attributes::log_levels(LogLevel::Warning, LogLevel::Info, LogLevel::Debug);
  let () = Source::single(42).log("flow-6").with_attributes(attrs.clone()).run_with(&ignore_sink(), &mat);

  let src = log_src(&sup);
  assert_plain(
    &probe,
    &src,
    &[(LogLevel::Warning, "[flow-6] Element: 42"), (LogLevel::Info, "[flow-6] Upstream finished.")],
  );
  probe.clear();
  let () = Source::<i32>::failed(StreamError::from_error(TestException))
    .log("flow-6e")
    .with_attributes(attrs)
    .run_with(&ignore_sink(), &mat);
  assert_plain(&probe, &src, &[(LogLevel::Debug, "[flow-6e] Upstream failed, cause: TestException: Boom!")]);
}

#[test]
fn flow_log_on_source_follow_supervision_strategy_when_exception_thrown() {
  let (_sys, _sup, mat, _probe) = setup("FlowLogSpec-9");
  let src = Source::from_vec(vec![1, 2, 3, 4, 5])
    .log_with_extract("hi", |_| -> String { panic!("boom") })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let acc = Arc::new(Mutex::new((Ok(Vec::new()), false)));
  let () = src.run_with(&Sink::from_subscriber(Arc::new(DrainSub(Some(acc.clone())))), &mat);
  let (items, completed) = acc.lock().expect("drain").clone();
  assert!(completed);
  assert!(items.expect("resumed").is_empty());
}

#[test]
fn flow_log_on_javadsl_source_debug_each_element() {
  let (sys, _sup, mat, probe) = setup("FlowLogSpec-10");
  let custom = LogPublisher::new(&sys.event_stream(), "com.example.ImportantLogger", LogClass::new(0));
  let () = Source::single(1_i32)
    .log("log-1")
    .log_with_extract("log-2", |i| *i)
    .log_with_extract_and_adapter("log-3", |i| *i, custom.clone())
    .log_with_adapter("log-4", custom)
    .run_with(&ignore_sink(), &mat);
  assert_javadsl_counts(&probe);
}
