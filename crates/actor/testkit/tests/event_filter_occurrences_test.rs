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

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, Error, EventSink, Info, LogClass, LogEvent, LogLevel, LogPublisher, Warning,
};
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Kill, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::fraktorspec::FraktorSpec;

struct SpecHarness {
  spec: FraktorSpec,
}

impl SpecHarness {
  fn new(name: &str) -> Self {
    Self { spec: FraktorSpec::new(name) }
  }
}

impl Drop for SpecHarness {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

struct RecordingSink {
  registry: Arc<EventSinkRegistry>,
  filter: EventFilter,
  received: Arc<AtomicUsize>,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    if self.filter.apply(event) {
      self.received.fetch_add(1, Ordering::Relaxed);
    }
    self.registry.publish(event);
  }

  fn handles_routed_dead_letters(&self) -> bool {
    self.registry.handles_routed_dead_letters()
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self.registry.as_ref()
  }
}

fn record_sink(spec: &FraktorSpec, filter: &EventFilter) -> Arc<AtomicUsize> {
  let system = spec.system();
  let sink = system.event_sink().expect("the spec has a sink");
  let registry =
    Arc::new(sink.as_any().downcast_ref::<EventSinkRegistry>().expect("the spec sink is a filter registry").clone());
  let received = Arc::new(AtomicUsize::new(0));
  system.set_event_sink(Arc::new(RecordingSink { registry, filter: filter.clone(), received: received.clone() }));
  received
}

fn run_event_filter_intercept(system_name: &str, filter: &EventFilter, warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  filter.intercept(harness.spec.system_mut(), || {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn run_spec_intercept(system_name: &str, filter: &EventFilter, warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  harness.spec.intercept(filter, |_| {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn run_spec_filter_events(system_name: &str, filters: &[EventFilter], warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  harness.spec.filter_events(filters, |_| {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn assert_all_three_paths_pass(prefix: &str, filter: &EventFilter, warning_count: usize) {
  run_event_filter_intercept(&format!("{prefix}EventFilterIntercept"), filter, warning_count);
  run_spec_intercept(&format!("{prefix}SpecIntercept"), filter, warning_count);
  run_spec_filter_events(&format!("{prefix}SpecFilterEvents"), slice::from_ref(filter), warning_count);
}

fn assert_all_three_paths_panic(prefix: &str, filter: &EventFilter, warning_count: usize) {
  let event_filter_result = catch_unwind(AssertUnwindSafe(|| {
    run_event_filter_intercept(&format!("{prefix}EventFilterIntercept"), filter, warning_count);
  }));
  assert!(
    event_filter_result.is_err(),
    "EventFilter::intercept should panic for {filter:?} with {warning_count} warning(s)"
  );

  let spec_intercept_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_intercept(&format!("{prefix}SpecIntercept"), filter, warning_count);
  }));
  assert!(
    spec_intercept_result.is_err(),
    "FraktorSpec::intercept should panic for {filter:?} with {warning_count} warning(s)"
  );

  let filter_events_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events(&format!("{prefix}SpecFilterEvents"), slice::from_ref(filter), warning_count);
  }));
  assert!(
    filter_events_result.is_err(),
    "FraktorSpec::filter_events should panic for {filter:?} with {warning_count} warning(s)"
  );
}

#[test]
fn default_occurrences_is_usize_max_for_all_constructors() {
  assert_eq!(EventFilter::error().occurrences(), usize::MAX);
  assert_eq!(EventFilter::warning().occurrences(), usize::MAX);
  assert_eq!(EventFilter::info().occurrences(), usize::MAX);
  assert_eq!(EventFilter::typed(core::any::type_name::<&str>()).occurrences(), usize::MAX);
}

#[test]
fn default_intercept_passes_with_zero_matches() {
  let filter = EventFilter::warning();
  assert_all_three_paths_pass("DefaultZero", &filter, 0);
}

#[test]
fn default_intercept_passes_with_multiple_matches() {
  let filter = EventFilter::warning();
  assert_all_three_paths_pass("DefaultMultiple", &filter, 2);
}

#[test]
fn explicit_usize_max_passes_with_zero_and_multiple_matches() {
  let filter = EventFilter::warning().with_occurrences(usize::MAX);
  assert_all_three_paths_pass("ExplicitMaxZero", &filter, 0);
  assert_all_three_paths_pass("ExplicitMaxMultiple", &filter, 2);
}

#[test]
fn spec_intercept_counts_log_publisher_warnings() {
  let mut harness = SpecHarness::new("InterceptLogPublisher");
  let filter = EventFilter::warning().start("hello").with_occurrences(1);
  harness.spec.intercept(&filter, |spec| {
    LogPublisher::new(&spec.system().event_stream(), "repro", LogClass::new(0)).log(
      LogLevel::Warning,
      "hello {}",
      &["world"],
    );
  });
}

#[test]
fn intercept_counts_stream_warnings_in_a_standalone_system() {
  let mut system = ActorSystem::new("StandaloneIntercept", Arc::new(ChannelBoundary::new()));
  system.set_event_sink(Arc::new(EventSinkRegistry::new()));
  let stream = system.event_stream();
  let filter = EventFilter::warning().with_message("standalone warning").with_occurrences(1);

  for _ in 0..2 {
    filter.intercept(&mut system, || {
      stream.publish(Warning::new("standalone".into(), 0, "standalone warning"));
    });
  }
  system.terminate_and_run();
}

#[test]
fn spec_intercept_ignores_a_warning_flushed_from_a_stopped_logger() {
  let mut harness = SpecHarness::new("InterceptLoggerFlush");
  let system = harness.spec.system_mut();
  let parent = system.actor_of(Props::empty());
  let logger = system
    .downgrade()
    .try_spawn_child(
      &parent,
      Props::empty().with_mailbox("pekko.actor.mailbox.logger-queue"),
      Some("logger"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("logger mailbox");
  system.run_until_idle();
  let filter = EventFilter::warning().with_message("warning flushed from logger").with_occurrences(0);
  let sink = record_sink(&harness.spec, &filter);

  harness.spec.intercept(&filter, |spec| {
    logger.tell(Warning::new("logger mailbox".into(), 0, "warning flushed from logger"), logger.no_sender());
    spec.system_mut().stop(&logger);
  });
  assert_eq!(sink.load(Ordering::Relaxed), 1);
}

#[test]
fn spec_intercept_ignores_a_scheduler_error_after_the_listener_stops() {
  let mut harness = SpecHarness::new("InterceptSchedulerClose");
  let delay = harness.spec.test_kit_settings().dilated(Duration::from_secs(60));
  let filter = EventFilter::error().with_message("exception while executing timer task").with_occurrences(0);
  let sink = record_sink(&harness.spec, &filter);
  let system = harness.spec.system();
  system
    .scheduler()
    .schedule_once(
      delay,
      Arc::new(FnSchedulerTask::run_on_close(|| panic!("scheduler close task panicked"))),
      system.default_task_executor(),
    )
    .expect("schedule the close task");

  harness.spec.intercept(&filter, FraktorSpec::terminate);
  assert_eq!(sink.load(Ordering::Relaxed), 1);
}

#[test]
fn spec_intercept_ignores_a_log_when_a_subscriber_panics_before_delivery() {
  let mut harness = SpecHarness::new("InterceptInterruptedDelivery");
  let filter = EventFilter::typed("ActorKilledException").with_occurrences(0);
  let sink = record_sink(&harness.spec, &filter);
  let system = harness.spec.system_mut();
  let actor = system.actor_of(Props::empty());
  let throwing_filter = filter.clone();
  let throwing = system.function_ref("AbortingErrorSubscriber", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<Error>().is_some_and(|error| throwing_filter.apply(error)),
      "the earlier subscriber failed to deliver the log"
    );
  });
  system.event_stream().subscribe(Some(throwing), EventClass::of::<Error>());

  harness.spec.intercept(&filter, |_| actor.tell(Kill, actor.no_sender()));
  assert_eq!(sink.load(Ordering::Relaxed), 1);
}

#[test]
fn filter_events_counts_each_direct_log_publication() {
  let mut harness = SpecHarness::new("FilterDirectLogs");
  let filters = [
    EventFilter::warning().with_message("matching warning").with_occurrences(2),
    EventFilter::error().with_message("matching error").with_occurrences(1),
    EventFilter::info().with_message("matching info").with_occurrences(1),
    EventFilter::debug().with_message("matching debug").with_occurrences(1),
  ];
  harness.spec.filter_events(&filters, |spec| {
    let stream = spec.system().event_stream();
    let warning = Warning::new("direct".into(), 0, "matching warning");
    stream.publish(warning.clone());
    stream.publish(warning);
    stream.publish(Warning::new("direct".into(), 0, "unmatched warning"));
    stream.publish(Error::new("direct".into(), 0, "matching error"));
    stream.publish(Info::new("direct".into(), 0, "matching info"));
    stream.publish(Debug::new("direct".into(), 0, "matching debug"));
  });
}

#[test]
fn event_filter_intercept_counts_an_executor_log_once() {
  let mut harness = SpecHarness::new("InterceptExecutorLog");
  let actor = harness.spec.system_mut().actor_of(Props::empty());
  EventFilter::typed("ActorKilledException")
    .with_occurrences(1)
    .intercept(harness.spec.system_mut(), || actor.tell(Kill, actor.no_sender()));
}

#[test]
fn spec_intercept_rejects_stream_warning_at_zero_and_disarms() {
  let mut harness = SpecHarness::new("RejectUnexpectedStreamWarning");
  let outer = EventFilter::warning().with_message("scope warning").with_occurrences(1);
  let inner = outer.clone().with_occurrences(0);
  let stream = harness.spec.system().event_stream();
  let publish = || stream.publish(Warning::new("direct".into(), 0, "scope warning"));

  harness.spec.intercept(&outer, |spec| {
    let panic = catch_unwind(AssertUnwindSafe(|| spec.intercept(&inner, |_| publish())))
      .expect_err("a matching warning must fail a zero-occurrence intercept");
    assert!(panic.downcast_ref::<String>().is_some_and(|message| message.contains("but found 1")));

    publish();
  });
}

#[test]
fn event_filter_intercept_any_disarms_when_its_body_panics() {
  let mut harness = SpecHarness::new("InterceptUnwind");
  let outer = EventFilter::warning().with_message("scope warning").with_occurrences(1);
  let inner = outer.clone().with_occurrences(0);
  let stream = harness.spec.system().event_stream();
  let publish = || stream.publish(Warning::new("direct".into(), 0, "scope warning"));

  harness.spec.intercept(&outer, |spec| {
    inner.intercept_any(spec.system_mut(), publish);
    let panic = catch_unwind(AssertUnwindSafe(|| {
      inner.intercept_any(spec.system_mut(), || {
        publish();
        panic!("body aborted");
      });
    }))
    .expect_err("intercept must propagate the body panic");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"body aborted"));

    publish();
  });
}

fn intercept_while_replacing_sink(abort: bool) {
  let mut harness = SpecHarness::new("InterceptSinkReplacement");
  let outer = EventFilter::warning().with_message("outer warning").with_occurrences(1);
  let inner = EventFilter::warning().with_message("inner warning").with_occurrences(1);
  harness.spec.intercept(&outer, |spec| {
    let original = spec.system().event_sink().expect("the spec has a sink");
    let stream = spec.system().event_stream();
    spec.system().set_event_sink(Arc::new(EventSinkRegistry::new()));
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      inner.intercept(spec.system_mut(), || {
        stream.publish(Warning::new("replacement sink".into(), 0, "inner warning"));
        assert!(!abort, "inner intercept aborted");
      });
    }));
    spec.system().set_event_sink(original);
    if abort {
      let panic = outcome.expect_err("the inner intercept propagates the body panic");
      assert_eq!(panic.downcast_ref::<&str>(), Some(&"inner intercept aborted"));
    } else {
      outcome.expect("the inner intercept counts its warning");
    }
    stream.publish(Warning::new("restored sink".into(), 0, "outer warning"));
  });
}

#[test]
fn outer_intercept_counts_after_the_sink_is_restored() {
  intercept_while_replacing_sink(false);
}

#[test]
fn outer_intercept_counts_after_the_sink_is_restored_on_unwind() {
  intercept_while_replacing_sink(true);
}

#[test]
fn explicit_occurrences_one_requires_exact_match() {
  let filter = EventFilter::warning().with_occurrences(1);
  assert_all_three_paths_pass("ExplicitOneMatch", &filter, 1);
  assert_all_three_paths_panic("ExplicitOneZero", &filter, 0);
  assert_all_three_paths_panic("ExplicitOneTwo", &filter, 2);
}

#[test]
fn explicit_occurrences_zero_requires_zero_matches() {
  let filter = EventFilter::warning().with_occurrences(0);
  assert_all_three_paths_pass("ExplicitZeroMatch", &filter, 0);
  assert_all_three_paths_panic("ExplicitZeroOne", &filter, 1);
}

#[test]
fn filter_events_mixes_default_unchecked_and_explicit_count() {
  let filters = [EventFilter::error(), EventFilter::warning().with_occurrences(2)];

  run_spec_filter_events("MixedPassTwoWarnings", &filters, 2);

  let one_warning_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events("MixedFailOneWarning", &filters, 1);
  }));
  assert!(
    one_warning_result.is_err(),
    "FraktorSpec::filter_events should panic when explicit occurrences(2) receives 1 warning"
  );

  let three_warnings_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events("MixedFailThreeWarnings", &filters, 3);
  }));
  assert!(
    three_warnings_result.is_err(),
    "FraktorSpec::filter_events should panic when explicit occurrences(2) receives 3 warnings"
  );
}
