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

//! Port of `stream-tests/.../scaladsl/RestartSpec.scala`: `RestartSource` (`:66-394`), `RestartSink`
//! (`:398-663`) and `RestartFlow` (`:729-1027`).

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::{
  async_time::restart::{CancellationDelayAttribute, RestartFlow, RestartSettings, RestartSink, RestartSource},
  kernel::{
    attributes::{Attributes, NameAttribute},
    dsl::{Flow, Source},
    error::StreamError,
    operators::{DoOnCancelStage, FlowStage, MapStage, TypedFlowStage},
    stage::{CreateContext, StageLogic},
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::{StreamTestKit, TestPublisher, TestSink, TestSubscriber};

use crate::{
  restart_streams::{
    all_but_failed, expect_cancellation, min_backoff, request_next, request_next_within, settings, short_settings,
    test_source, RestartLogs, Te, Whatever, Wrapped, SHORT_MIN_BACKOFF,
  },
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
};

type Probe = Arc<TestSubscriber<&'static str>>;

fn run(streams: &StreamSystem, source: Source<&'static str>) -> Probe {
  source.run_with(&TestSink::probe(), streams).expect("a running stream")
}

/// Runs a source that is made of `elements` anew after each end.
fn restarted(
  streams: &StreamSystem,
  settings: RestartSettings,
  elements: &'static [&'static str],
  fails: bool,
) -> (Wrapped, Probe) {
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let probe = run(streams, RestartSource::with_backoff(settings, move || factory.source_of(elements, fails)));
  (wrapped, probe)
}

#[test]
fn a_source_should_run_normally() {
  let streams = StreamSystem::start();
  let (wrapped, probe) = restarted(&streams, short_settings(), &["a"; 100], false);
  for _ in 0..5 {
    request_next(&probe, "a");
  }
  assert_eq!(wrapped.made(), 1);
  probe.cancel();
}

#[test]
fn a_source_should_restart_on_completion() {
  let mut streams = StreamSystem::start();
  let logs = RestartLogs::attach(&mut streams);
  let (wrapped, probe) = restarted(&streams, short_settings(), &["a", "b"], false);
  for word in ["a", "b", "a", "b", "a"] {
    request_next(&probe, word);
  }
  logs.hold(&mut streams, LogLevel::Info, "Restarting stream due to completion", 2);
  assert_eq!(wrapped.made(), 3);
  probe.cancel();
}

#[test]
fn a_source_should_restart_on_failure() {
  let mut streams = StreamSystem::start();
  let logs = RestartLogs::attach(&mut streams);
  let (wrapped, probe) = restarted(&streams, short_settings(), &["a", "b"], true);
  for word in ["a", "b", "a", "b", "a"] {
    request_next(&probe, word);
  }
  logs.hold(&mut streams, LogLevel::Info, "Restarting stream due to failure", 2);
  // The critical level is used after two restarts.
  for word in ["b", "a"] {
    request_next(&probe, word);
  }
  logs.hold(&mut streams, LogLevel::Warning, "Restarting stream due to failure [3]", 1);
  assert_eq!(wrapped.made(), 4);
  probe.cancel();
}

#[test]
fn a_source_should_backoff_before_restart() {
  let streams = StreamSystem::start();
  let (wrapped, probe) = restarted(&streams, settings(), &["a", "b"], false);
  request_next(&probe, "a");
  let last = Instant::now();
  request_next(&probe, "b");
  request_next(&probe, "a");
  assert!(last.elapsed() >= min_backoff() - Duration::from_millis(1), "restarted after {:?}", last.elapsed());
  assert_eq!(wrapped.made(), 2);
  probe.cancel();
}

#[test]
fn a_source_should_reset_exponential_backoff_back_to_minimum_when_source_runs_for_at_least_minimum_backoff_without_completing(
) {
  let streams = StreamSystem::start();
  let (wrapped, probe) = restarted(&streams, settings(), &["a", "b"], false);
  for word in ["a", "b", "a", "b"] {
    request_next(&probe, word);
  }
  probe.request(1);
  // The second wait is twice as long. The third source has to run for longer than the shortest wait.
  sleep(min_backoff() * 4 + dilated(Duration::from_millis(500)));
  probe.expect_next("a");
  request_next(&probe, "b");
  request_next_within(&probe, min_backoff() * 2 - Duration::from_millis(10), "a");
  assert_eq!(wrapped.made(), 4);
  probe.cancel();
}

#[test]
fn a_source_should_cancel_the_currently_running_source_when_cancelled() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let probe = run(&streams, RestartSource::with_backoff(short_settings(), move || factory.source()));
  wrapped.emits("a");
  request_next(&probe, "a");
  probe.cancel();
  wrapped.hears("out complete");
  sleep(dilated(SHORT_MIN_BACKOFF));
  assert_eq!(wrapped.made(), 1);
}

#[test]
fn a_source_should_not_restart_the_source_when_cancelled_while_backing_off() {
  let streams = StreamSystem::start();
  let (wrapped, probe) = restarted(&streams, settings(), &["a"], false);
  request_next(&probe, "a");
  probe.request(1);
  probe.cancel();
  sleep(min_backoff() + dilated(Duration::from_millis(100)));
  assert_eq!(wrapped.made(), 1);
}

#[test]
fn a_source_should_stop_on_completion_if_it_should_only_be_restarted_in_failures() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let source = RestartSource::on_failures_with_backoff(short_settings(), move || {
    if factory.made() == 0 {
      factory.source_of(&["a", "b"], true)
    } else {
      factory.source_of(&["a", "b", "c"], false)
    }
  });
  let probe = run(&streams, source);
  for word in ["a", "b", "a", "b", "c"] {
    request_next(&probe, word);
  }
  probe.expect_complete();
  assert_eq!(wrapped.made(), 2);
}

#[test]
fn a_source_should_restart_on_failure_when_only_due_to_failures_should_be_restarted() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let source = RestartSource::on_failures_with_backoff(short_settings(), move || factory.source_of(&["a", "b"], true));
  let probe = run(&streams, source);
  for word in ["a", "b", "a", "b", "a"] {
    request_next(&probe, word);
  }
  assert_eq!(wrapped.made(), 3);
  probe.cancel();
}

#[test]
fn a_source_should_not_restart_the_source_when_max_restarts_is_reached() {
  let streams = StreamSystem::start();
  let limited = short_settings().with_max_restarts(1, SHORT_MIN_BACKOFF);
  let (wrapped, probe) = restarted(&streams, limited, &["a"], false);
  request_next(&probe, "a");
  request_next(&probe, "a");
  probe.expect_complete();
  assert_eq!(wrapped.made(), 2);
}

#[test]
fn a_source_should_reset_max_restarts_when_source_runs_for_at_least_minimum_backoff_without_completing() {
  let streams = StreamSystem::start();
  let limited = settings().with_max_restarts(2, min_backoff());
  let (wrapped, probe) = restarted(&streams, limited, &["a"], false);
  request_next(&probe, "a");
  request_next(&probe, "a");
  // The second wait, and more than the shortest one for the third source.
  sleep(min_backoff() * 4 + dilated(Duration::from_millis(500)));
  request_next(&probe, "a");
  request_next(&probe, "a");
  assert_eq!(wrapped.made(), 4);
  probe.cancel();
}

#[test]
fn a_source_should_allow_using_with_max_restarts_instead_of_min_backoff_to_determine_the_max_restarts_reset_time() {
  let streams = StreamSystem::start();
  let limited = short_settings().with_max_restarts(2, dilated(Duration::from_secs(1)));
  let (wrapped, probe) = restarted(&streams, limited, &["a"], false);
  request_next(&probe, "a");
  request_next(&probe, "a");
  // Long enough for a reset if the shortest wait decided it.
  sleep(SHORT_MIN_BACKOFF * 4);
  request_next(&probe, "a");
  probe.request(1);
  probe.expect_complete();
  assert_eq!(wrapped.made(), 3);
}

#[test]
fn a_source_should_provide_attributes_to_inner_source() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let source = RestartSource::with_backoff(settings(), move || factory.source().named("inner-name"))
    .with_attributes(Attributes::from_attribute(Whatever("other-thing")))
    .named("outer-name");
  run(&streams, source).cancel();
  let attributes = wrapped.attributes();
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("inner-name"));
  assert_eq!(attributes.get::<Whatever>(), Some(&Whatever("other-thing")));
}

#[test]
fn a_source_should_fail_the_stream_when_restart_on_returns_false() {
  let streams = StreamSystem::start();
  let choosy = short_settings().with_restart_on(all_but_failed);
  let (wrapped, probe) = restarted(&streams, choosy, &["a", "b"], true);
  request_next(&probe, "a");
  request_next(&probe, "b");
  probe.request(1);
  assert_eq!(probe.expect_error().downcast_ref::<Te>(), Some(&Te("failed")));
  assert_eq!(wrapped.made(), 1);
}

/// Not in the original: neither the operator nor a wait for a restart keeps the factory alive.
#[test]
fn a_source_should_release_the_factory_when_the_stream_has_ended() {
  let streams = StreamSystem::start();
  let held = Arc::new(());
  let seen = Arc::downgrade(&held);
  StreamTestKit::assert_all_stages_stopped(&streams, || {
    let source = RestartSource::with_backoff(settings(), move || {
      assert_eq!(Arc::strong_count(&held), 1);
      Source::from_vec(vec!["a"])
    });
    let probe = run(&streams, source);
    request_next(&probe, "a");
    probe.request(1);
    probe.cancel();
  });
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while seen.upgrade().is_some() {
    assert!(Instant::now() < deadline, "the factory outlives its stream");
    sleep(dilated(Duration::from_millis(2)));
  }
}

/// A sender, and the sinks that take its words until "cancel".
struct SinkBench {
  wrapped: Wrapped,
  probe: Arc<TestPublisher<&'static str>>,
  _streams: StreamSystem,
}

impl SinkBench {
  fn start(settings: RestartSettings) -> Self {
    let streams = StreamSystem::start();
    let wrapped = Wrapped::default();
    let factory = wrapped.clone();
    let (probe, source) = test_source();
    let sink = RestartSink::with_backoff(settings, move || factory.sink());
    source.run_with(&sink, &streams).expect("a running stream");
    Self { wrapped, probe, _streams: streams }
  }

  fn passes(&self, word: &'static str) {
    self.probe.send_next(word);
    self.wrapped.hears(word);
  }
}

/// Tells the cause of a cancellation, which a publisher does not hear.
struct Watched(DoOnCancelStage<&'static str>);

impl TypedFlowStage for Watched {
  type In = &'static str;
  type Out = &'static str;
}

impl FlowStage for Watched {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    inlet: usize,
    outlet: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(inlet, outlet, cx)
  }
}

#[test]
fn a_sink_should_run_normally() {
  let bench = SinkBench::start(short_settings());
  for word in ["a", "b", "c"] {
    bench.passes(word);
  }
  bench.probe.send_complete();
  bench.wrapped.hears("in complete");
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_sink_should_restart_on_cancellation() {
  let bench = SinkBench::start(short_settings());
  for word in ["a", "b", "cancel", "c"] {
    bench.passes(word);
  }
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_sink_should_backoff_before_restart() {
  let bench = SinkBench::start(settings());
  bench.passes("a");
  let last = Instant::now();
  bench.passes("cancel");
  bench.passes("b");
  assert!(last.elapsed() >= min_backoff() - Duration::from_millis(1), "restarted after {:?}", last.elapsed());
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_sink_should_reset_exponential_backoff_back_to_minimum_when_sink_runs_for_at_least_minimum_backoff_without_completing(
) {
  let bench = SinkBench::start(settings());
  for word in ["a", "cancel", "b", "cancel"] {
    bench.passes(word);
  }
  // The second wait is twice as long. The third sink has to run for longer than the shortest wait.
  sleep(min_backoff() * 4 + dilated(Duration::from_millis(500)));
  bench.passes("cancel");
  let last = Instant::now();
  bench.passes("c");
  assert!(last.elapsed() < min_backoff() * 2 - Duration::from_millis(10), "restarted after {:?}", last.elapsed());
  assert_eq!(bench.wrapped.made(), 4);
}

#[test]
fn a_sink_should_not_restart_the_sink_when_completed_while_backing_off() {
  let bench = SinkBench::start(settings());
  bench.passes("a");
  bench.passes("cancel");
  bench.probe.send_complete();
  sleep(min_backoff() + dilated(Duration::from_millis(100)));
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_sink_should_not_restart_the_sink_when_max_restarts_is_reached() {
  let bench = SinkBench::start(short_settings().with_max_restarts(1, SHORT_MIN_BACKOFF));
  bench.passes("cancel");
  bench.passes("cancel");
  expect_cancellation(&bench.probe);
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_sink_should_reset_max_restarts_when_sink_runs_for_at_least_minimum_backoff_without_completing() {
  let bench = SinkBench::start(settings().with_max_restarts(2, min_backoff()));
  bench.passes("cancel");
  bench.passes("cancel");
  // The second wait, and more than the shortest one for the third sink.
  sleep(min_backoff() * 4 + dilated(Duration::from_millis(500)));
  bench.passes("cancel");
  bench.passes("cancel");
  assert_eq!(bench.wrapped.made(), 4);
}

#[test]
fn a_sink_should_allow_using_with_max_restarts_instead_of_min_backoff_to_determine_the_max_restarts_reset_time() {
  // The third sink runs for less than `within` here, whatever the load is: it is cancelled as soon as
  // it runs. The original sleeps until it has run for longer than the shortest wait.
  let bench = SinkBench::start(short_settings().with_max_restarts(2, dilated(Duration::from_secs(30))));
  bench.passes("cancel");
  bench.passes("cancel");
  sleep(SHORT_MIN_BACKOFF * 3 + min_backoff());
  bench.passes("cancel");
  expect_cancellation(&bench.probe);
  bench.wrapped.hears_nothing(SHORT_MIN_BACKOFF * 2);
  assert_eq!(bench.wrapped.made(), 3);
}

#[test]
fn a_sink_should_provide_attributes_to_inner_sink() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let sink = RestartSink::with_backoff(settings(), move || factory.sink().named("inner-name"))
    .with_attributes(Attributes::from_attribute(Whatever("other-thing")))
    .named("outer-name");
  Source::from_vec(vec![]).run_with(&sink, &streams).expect("a running stream");
  let attributes = wrapped.attributes();
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("inner-name"));
  assert_eq!(attributes.get::<Whatever>(), Some(&Whatever("other-thing")));
}

#[test]
fn a_sink_should_fail_the_stream_when_restart_on_returns_false() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let choosy = short_settings().with_restart_on(all_but_failed);
  let sink = RestartSink::with_backoff(choosy, move || factory.sink());
  let (probe, source) = test_source();
  let cause = Arc::new(Mutex::new(None));
  let seen = cause.clone();
  let watched = source.via_stage(Watched(DoOnCancelStage::new(move |cause, _| {
    *seen.lock().expect("cause") = cause.cloned();
  })));
  watched.run_with(&sink, &streams).expect("a running stream");
  for word in ["a", "b"] {
    probe.send_next(word);
    wrapped.hears(word);
  }
  probe.send_next("fail");
  expect_cancellation(&probe);
  let cause = cause.lock().expect("cause").take().expect("a cause");
  assert_eq!(cause.downcast_ref::<Te>(), Some(&Te("failed")));
  assert_eq!(wrapped.made(), 1);
}

/// `setupFlow`
struct FlowBench {
  wrapped: Wrapped,
  source: Arc<TestPublisher<&'static str>>,
  sink: Arc<TestSubscriber<&'static str>>,
  streams: StreamSystem,
  logs: RestartLogs,
}

impl FlowBench {
  fn start(settings: RestartSettings, only_on_failures: bool) -> Self {
    let mut streams = StreamSystem::start();
    let logs = RestartLogs::attach(&mut streams);
    let wrapped = Wrapped::default();
    let factory = wrapped.clone();
    let factory = move || factory.flow();
    let flow = if only_on_failures {
      RestartFlow::on_failures_with_backoff(settings, factory)
    } else {
      RestartFlow::with_backoff(settings, factory)
    };
    let (source, words) = test_source();
    let sink = words.via(flow).run_with(&TestSink::probe(), &streams).expect("a running stream");
    Self { wrapped, source, sink, streams, logs }
  }

  /// `word` goes into the wrapped flow and `answer` comes out of it.
  fn passes(&self, word: &'static str, answer: &'static str) {
    self.source.send_next(word);
    self.wrapped.hears(word);
    self.wrapped.emits(answer);
    request_next(&self.sink, answer);
  }
}

#[test]
fn a_flow_should_run_normally() {
  let streams = StreamSystem::start();
  let made = Arc::new(AtomicUsize::new(0));
  let factory = made.clone();
  let flow = RestartFlow::with_backoff(short_settings(), move || {
    factory.fetch_add(1, Ordering::SeqCst);
    Flow::from_function(|word: &'static str| word)
  });
  let (source, words) = test_source();
  let sink = words.via(flow).run_with(&TestSink::probe(), &streams).expect("a running stream");
  for word in ["a", "b"] {
    source.send_next(word);
    request_next(&sink, word);
  }
  assert_eq!(made.load(Ordering::SeqCst), 1);
  source.send_complete();
}

#[test]
fn a_flow_should_restart_on_cancellation() {
  let bench = FlowBench::start(short_settings(), false);
  bench.passes("a", "b");
  bench.source.send_next("cancel");
  bench.wrapped.hears_both(["in complete", "out complete"]);
  bench.passes("c", "d");
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_restart_on_completion() {
  let mut bench = FlowBench::start(short_settings(), false);
  bench.passes("a", "b");
  bench.sink.request(1);
  bench.wrapped.emits("complete");
  bench.wrapped.hears_both(["in complete", "out complete"]);
  bench.logs.hold(&mut bench.streams, LogLevel::Info, "Restarting stream due to completion", 1);
  bench.source.send_next("c");
  bench.wrapped.hears("c");
  bench.wrapped.emits("d");
  bench.sink.expect_next("d");
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_restart_on_failure() {
  let mut bench = FlowBench::start(short_settings(), false);
  bench.passes("a", "b");
  bench.sink.request(1);
  bench.wrapped.emits("error");
  bench.wrapped.hears("in complete");
  bench.logs.hold(&mut bench.streams, LogLevel::Info, "Restarting stream due to failure", 1);
  bench.passes("c", "d");
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_backoff_before_restart() {
  let bench = FlowBench::start(settings(), false);
  bench.passes("a", "b");
  let last = Instant::now();
  bench.source.send_next("cancel");
  bench.wrapped.hears_both(["in complete", "out complete"]);
  bench.source.send_next("c");
  bench.wrapped.hears("c");
  assert!(last.elapsed() >= min_backoff(), "restarted after {:?}", last.elapsed());
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_continue_running_flow_out_port_after_in_has_been_sent_completion() {
  let bench = FlowBench::start(short_settings(), false);
  bench.passes("a", "b");
  bench.source.send_complete();
  bench.wrapped.hears("in complete");
  for word in ["c", "d"] {
    bench.wrapped.emits(word);
    request_next(&bench.sink, word);
  }
  bench.sink.request(1);
  bench.wrapped.emits("complete");
  bench.wrapped.hears("out complete");
  bench.sink.expect_complete();
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_flow_should_continue_running_flow_in_port_after_out_has_been_cancelled() {
  let bench = FlowBench::start(short_settings(), false);
  bench.passes("a", "b");
  bench.sink.cancel();
  bench.wrapped.hears("out complete");
  for word in ["c", "d"] {
    bench.source.send_next(word);
    bench.wrapped.hears(word);
  }
  bench.source.send_next("cancel");
  bench.wrapped.hears("in complete");
  expect_cancellation(&bench.source);
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_flow_should_not_restart_on_completion_when_max_restarts_is_reached() {
  let bench = FlowBench::start(short_settings().with_max_restarts(1, SHORT_MIN_BACKOFF), false);
  bench.sink.request(1);
  bench.wrapped.emits("complete");
  bench.wrapped.hears_both(["in complete", "out complete"]);
  bench.sink.request(1);
  bench.wrapped.emits("complete");
  bench.wrapped.hears("out complete");
  bench.wrapped.hears_nothing(SHORT_MIN_BACKOFF * 3);
  bench.sink.expect_complete();
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_stop_on_cancellation_when_using_only_on_failures_with_backoff() {
  let bench = FlowBench::start(short_settings(), true);
  bench.passes("a", "b");
  bench.source.send_next("cancel");
  bench.wrapped.hears("in complete");
  expect_cancellation(&bench.source);
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_flow_should_stop_on_completion_when_using_only_on_failures_with_backoff() {
  let bench = FlowBench::start(short_settings(), true);
  bench.passes("a", "b");
  bench.wrapped.emits("complete");
  bench.sink.request(1);
  bench.sink.expect_complete();
  assert_eq!(bench.wrapped.made(), 1);
}

#[test]
fn a_flow_should_restart_on_failure_when_using_only_on_failures_with_backoff() {
  let bench = FlowBench::start(short_settings(), true);
  bench.passes("a", "b");
  bench.sink.request(1);
  bench.wrapped.emits("error");
  bench.wrapped.hears("in complete");
  bench.passes("c", "d");
  assert_eq!(bench.wrapped.made(), 2);
}

#[test]
fn a_flow_should_on_failures_with_backoff_wrapped_flow_exception_should_restart_configured_times() {
  let streams = StreamSystem::start();
  let made = Arc::new(AtomicUsize::new(0));
  let factory = made.clone();
  let second = dilated(Duration::from_secs(1));
  let limited = RestartSettings::new(second, second * 2, 0.2).with_max_restarts(2, second);
  let flow = RestartFlow::on_failures_with_backoff(limited, move || {
    factory.fetch_add(1, Ordering::SeqCst);
    Flow::from_function(|number: i32| number).via_stage(MapStage::try_new(|number| {
      if number % 3 == 0 {
        Err(Te("fail"))
      } else {
        Ok(number)
      }
    }))
  });
  let delay = CancellationDelayAttribute::new(dilated(Duration::from_millis(100)));
  let sink = Source::from_vec((1..=7).collect())
    .via(flow.add_attributes(Attributes::from_attribute(delay)))
    .run_with(&TestSink::probe(), &streams)
    .expect("a running stream");
  assert_eq!(sink.to_strict(dilated(Duration::from_secs(20))), [1, 2, 4, 5, 7]);
  assert_eq!(made.load(Ordering::SeqCst), 3);
}

#[test]
fn a_flow_should_provide_attributes_to_inner_flow() {
  let streams = StreamSystem::start();
  let wrapped = Wrapped::default();
  let factory = wrapped.clone();
  let flow = RestartFlow::with_backoff(settings(), move || factory.flow().named("inner-name"))
    .with_attributes(Attributes::from_attribute(Whatever("other-thing")))
    .named("outer-name");
  let sink = Source::from_vec(vec![]).via(flow).run_with(&TestSink::probe(), &streams).expect("a running stream");
  let attributes = wrapped.attributes();
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("inner-name"));
  assert_eq!(attributes.get::<Whatever>(), Some(&Whatever("other-thing")));
  sink.cancel();
}

#[test]
fn a_flow_should_fail_the_stream_when_restart_on_returns_false() {
  let streams = StreamSystem::start();
  let made = Arc::new(AtomicUsize::new(0));
  let factory = made.clone();
  let choosy = short_settings().with_restart_on(all_but_failed);
  let flow = RestartFlow::on_failures_with_backoff(choosy, move || {
    factory.fetch_add(1, Ordering::SeqCst);
    Flow::from_function(|word: &'static str| word).via_stage(MapStage::try_new(|word| {
      if word == "c" {
        Err(Te("failed"))
      } else {
        Ok(word)
      }
    }))
  });
  let sink = Source::from_vec(vec!["a", "b", "c", "d"])
    .via(flow)
    .run_with(&TestSink::probe(), &streams)
    .expect("a running stream");
  request_next(&sink, "a");
  request_next(&sink, "b");
  sink.request(1);
  assert_eq!(sink.expect_error().downcast_ref::<Te>(), Some(&Te("failed")));
  assert_eq!(made.load(Ordering::SeqCst), 1);
}
