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

//! #382 regression tests for `EventFilter` `isInstance` cause hierarchy
//! matching and LIFO first-match single-counting in `EventSinkRegistry`
//! (Pekko `TestEventListener.scala:332-338,567,593-599`,
//! `SupervisorMiscSpec.scala:46`).

use fraktor_actor_domain::event::CauseClass;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause, NoStackTrace};
use fraktor_actor_kernel::kernel::actor::{logging, Kill, Props};
use fraktor_testkit::event_filter::CauseHierarchy;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::event_filter::EventSinkRegistry;
use fraktor_testkit::fraktorspec::FraktorSpec;

use std::fmt;

const LOG_SOURCE: &str = "pekko://EventFilterSubclassTest/user/test";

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

fn error_with_cause(cause_name: &str) -> logging::Error {
  logging::Error::with_cause_name(cause_name, LOG_SOURCE.to_string(), 3, "failure")
}

fn publish_error(spec: &FraktorSpec, cause_name: &str) {
  spec.system().event_stream().publish(error_with_cause(cause_name));
}

#[test]
fn r1_builtin_hierarchy_matches_supertype_filters() {
  let cases: &[(&str, &[&str])] = &[
    (
      "PreRestartException",
      &[
        "PreRestartException",
        "ActorInitializationException",
        "PekkoException",
        "RuntimeException",
        "Exception",
        "Throwable",
      ],
    ),
    (
      "PostRestartException",
      &[
        "PostRestartException",
        "ActorInitializationException",
        "PekkoException",
        "RuntimeException",
        "Exception",
        "Throwable",
      ],
    ),
    (
      "ActorKilledException",
      &["ActorKilledException", "PekkoException", "NoStackTrace", "RuntimeException", "Exception", "Throwable"],
    ),
    ("IllegalStateException", &["IllegalStateException", "RuntimeException", "Exception", "Throwable"]),
    ("ResolveFailedException", &["ResolveFailedException", "Exception", "Throwable"]),
    ("Error", &["Error", "Throwable"]),
  ];

  for (actual_cause, expected_supertypes) in cases {
    let event = error_with_cause(actual_cause);
    for expected in *expected_supertypes {
      let filter = EventFilter::typed(expected);
      assert!(filter.apply(&event), "EventFilter::typed({expected:?}) must match cause {actual_cause:?}");
    }
  }
}

#[test]
fn r2_reverse_and_sibling_exception_types_do_not_match() {
  let non_matches: &[(&str, &str)] = &[
    ("RuntimeException", "PreRestartException"),
    ("RuntimeException", "PekkoException"),
    ("RuntimeException", "IllegalStateException"),
    ("PreRestartException", "PostRestartException"),
    ("IllegalStateException", "PekkoException"),
    ("ResolveFailedException", "RuntimeException"),
    ("Error", "Exception"),
    ("Error", "RuntimeException"),
  ];

  for (actual_cause, unrelated_or_subtype) in non_matches {
    let event = error_with_cause(actual_cause);
    let filter = EventFilter::typed(unrelated_or_subtype);
    assert!(
      !filter.apply(&event),
      "EventFilter::typed({unrelated_or_subtype:?}) must not match cause {actual_cause:?}"
    );
  }
}

#[test]
fn r3_no_cause_matches_throwable_and_no_stack_trace_but_not_exception() {
  let event = logging::Error::new(LOG_SOURCE.to_string(), 3, "no cause error");

  assert!(EventFilter::typed("Throwable").apply(&event));
  assert!(EventFilter::typed("NoStackTrace").apply(&event));
  assert!(EventFilter::error().apply(&event));
  assert!(!EventFilter::typed("Exception").apply(&event));
  assert!(!EventFilter::typed("RuntimeException").apply(&event));

  assert!(EventFilter::typed("Throwable").with_source(LOG_SOURCE).with_message("no cause error").apply(&event));
  assert!(!EventFilter::typed("Throwable").with_source(LOG_SOURCE).with_message("other message").apply(&event));
  assert!(!EventFilter::typed("Throwable").with_source("other-source").with_message("no cause error").apply(&event));
}

// TestEventListener.scala:334: a filter for `Error.NoCause` accepts any cause,
// told by the identity of the class. A cause that is only called `NoCause` is
// another class, so its filter accepts that cause alone (#3939).
#[test]
fn a_cause_called_no_cause_is_a_class_of_its_own() {
  let called_no_cause = error_with_cause("NoCause");

  assert!(EventFilter::error().apply(&called_no_cause));
  assert!(EventFilter::typed("NoCause").apply(&called_no_cause));
  assert!(!EventFilter::typed("NoStackTrace").apply(&called_no_cause));
  assert!(!EventFilter::typed("NoCause").apply(&error_with_cause("IllegalStateException")));
  assert!(!EventFilter::typed("NoCause").apply(&logging::Error::new(LOG_SOURCE.to_string(), 3, "no cause error")));
}

#[test]
fn r6_filter_events_lifo_single_count_same_type_prevents_double_counting() {
  let mut harness = SpecHarness::new("EventFilterLifoSameType");
  let filters = [
    EventFilter::typed("RuntimeException").with_occurrences(0),
    EventFilter::typed("RuntimeException").with_occurrences(1),
  ];

  harness.spec.filter_events(&filters, |spec| {
    publish_error(spec, "RuntimeException");
  });
}

#[test]
fn r6_filter_events_lifo_single_count_subtype_and_supertype() {
  let mut harness = SpecHarness::new("EventFilterLifoSubtypeAndSupertype");
  let filters = [
    EventFilter::typed("RuntimeException").with_occurrences(1),
    EventFilter::typed("PreRestartException").with_occurrences(1),
  ];

  harness.spec.filter_events(&filters, |spec| {
    publish_error(spec, "PreRestartException");
    publish_error(spec, "RuntimeException");
  });
}

#[test]
fn r7_filter_events_reversed_order_supertype_last_wins() {
  let mut harness = SpecHarness::new("EventFilterLifoSupertypeLast");
  let filters = [
    EventFilter::typed("PreRestartException").with_occurrences(0),
    EventFilter::typed("RuntimeException").with_occurrences(1),
  ];

  harness.spec.filter_events(&filters, |spec| {
    publish_error(spec, "PreRestartException");
  });
}

#[test]
fn r8_nested_intercept_inner_same_type_consumes_before_outer() {
  let mut harness = SpecHarness::new("EventFilterNestedSameType");
  let outer = EventFilter::typed("RuntimeException").with_occurrences(0);
  let inner = EventFilter::typed("RuntimeException").with_occurrences(1);

  harness.spec.intercept(&outer, |spec| {
    spec.intercept(&inner, |spec| {
      publish_error(spec, "RuntimeException");
    });
  });
}

#[test]
fn r8_nested_intercept_inner_subtype_consumes_before_outer_supertype() {
  let mut harness = SpecHarness::new("EventFilterNestedSubtypeSupertype");
  let outer = EventFilter::typed("Exception").with_occurrences(1);
  let inner = EventFilter::typed("ActorKilledException").with_occurrences(1);

  harness.spec.intercept(&outer, |spec| {
    spec.intercept(&inner, |spec| {
      publish_error(spec, "ActorKilledException");
    });
    publish_error(spec, "RuntimeException");
  });
}

#[test]
fn r9_actor_kill_is_intercepted_by_supertype_exception_filter() {
  let mut harness = SpecHarness::new("EventFilterKillSupertype");
  let child = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();
  let filter = EventFilter::typed("Exception").with_message("Kill").with_occurrences(1);

  harness.spec.intercept(&filter, |_| {
    child.tell(Kill, sender.clone());
  });
}

#[test]
fn r4_custom_subclass_hierarchy_matches_transitively() {
  let mut hierarchy = CauseHierarchy::with_builtin();
  hierarchy.declare_subclass("SubError", "AnError");
  hierarchy.declare_subclass("AnError", "Exception");

  let event = error_with_cause("SubError");
  for expected in ["SubError", "AnError", "Exception", "Throwable"] {
    let filter = EventFilter::typed(expected);
    assert!(
      filter.apply_with_hierarchy(&event, &hierarchy),
      "EventFilter::typed({expected:?}) must match custom cause SubError"
    );
  }
  assert!(!EventFilter::typed("AnotherError").apply_with_hierarchy(&event, &hierarchy));
  assert!(!EventFilter::typed("RuntimeException").apply_with_hierarchy(&event, &hierarchy));

  let mut empty = CauseHierarchy::new();
  empty.declare_subclass("SubError", "AnError");
  assert!(empty.is_instance("SubError", "AnError"));
  assert!(!empty.is_instance("SubError", "Throwable"));

  let registry = EventSinkRegistry::new();
  registry.declare_cause_subclass("SubError", "AnError");
  registry.declare_cause_subclass("AnError", "Exception");
  let id = registry.arm(EventFilter::typed("Throwable").with_occurrences(1));
  registry.publish(&event);
  assert_eq!(registry.matched(id), 1);
  registry.disarm(id);

  let mut harness = SpecHarness::new("EventFilterCustomSubclass");
  harness.spec.declare_cause_subclass("SubError", "AnError");
  harness.spec.declare_cause_subclass("AnError", "Exception");

  let filters = [
    EventFilter::typed("AnotherError").with_occurrences(0),
    EventFilter::typed("Exception").with_occurrences(1),
    EventFilter::typed("AnError").with_occurrences(1),
  ];
  harness.spec.filter_events(&filters, |spec| {
    publish_error(spec, "SubError");
    publish_error(spec, "Exception");
  });
}

#[test]
fn r5_cycle_declarations_terminate_safely() {
  let mut hierarchy = CauseHierarchy::new();
  hierarchy.declare_subclass("CycleA", "CycleB");
  hierarchy.declare_subclass("CycleB", "CycleA");
  hierarchy.declare_subclass("SelfCycle", "SelfCycle");

  assert!(hierarchy.is_instance("CycleA", "CycleA"));
  assert!(hierarchy.is_instance("CycleA", "CycleB"));
  assert!(hierarchy.is_instance("CycleB", "CycleA"));
  assert!(!hierarchy.is_instance("CycleA", "Unrelated"));
  assert!(!hierarchy.is_instance("SelfCycle", "Unrelated"));

  let event = error_with_cause("CycleA");
  assert!(EventFilter::typed("CycleB").apply_with_hierarchy(&event, &hierarchy));
  assert!(!EventFilter::typed("Unrelated").apply_with_hierarchy(&event, &hierarchy));
}

#[test]
fn builtin_no_stack_trace_mixins_match_no_stack_trace_filter() {
  for cause in ["ActorKilledException", "DeathPactException", "JavaSerializationException", "NoMatchException"] {
    let event = error_with_cause(cause);
    assert!(
      EventFilter::typed("NoStackTrace").apply(&event),
      "EventFilter::typed(\"NoStackTrace\") must match {cause}"
    );
    assert!(EventFilter::typed("Throwable").apply(&event), "EventFilter::typed(\"Throwable\") must match {cause}");
  }

  for cause in ["InvalidMessageException", "IllegalActorStateException", "ActorInitializationException"] {
    let event = error_with_cause(cause);
    assert!(
      !EventFilter::typed("NoStackTrace").apply(&event),
      "EventFilter::typed(\"NoStackTrace\") must not match {cause}"
    );
  }
}

/// `class MyCause(msg: String) extends RuntimeException(msg) with NoStackTrace`
/// (LoggerSpec.scala:331).
#[derive(Debug)]
struct MyCause;

impl fmt::Display for MyCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("details")
  }
}

impl NoStackTrace for MyCause {}

// TestEventListener.scala:332-338: `throwable.isInstance(cause)`, which the event answers for a
// type that no hierarchy knows.
#[test]
fn an_application_error_is_a_no_stack_trace_exactly_when_it_is_logged_as_one() {
  for (error, is_no_stack_trace) in
    [(ActorError::custom_no_stack_trace(MyCause), true), (ActorError::custom(MyCause), false)]
  {
    let cause = FailureCause::from_actor_error(error);
    let event = logging::Error::with_failure_cause(&cause, LOG_SOURCE.to_string(), 3, "failure");
    assert_eq!(EventFilter::typed("NoStackTrace").apply(&event), is_no_stack_trace);
    assert_eq!(event.cause_stack_trace().is_none(), is_no_stack_trace);
    assert!(!EventFilter::typed("RuntimeException").apply(&event));
  }
}

/// `class AskTimeoutException(..) extends TimeoutException(message) with NoStackTrace`
/// (`pattern/AskSupport.scala:39`).
#[test]
fn an_ask_timeout_is_a_timeout_and_a_no_stack_trace() {
  let event = error_with_cause("AskTimeoutException");
  for expected in ["AskTimeoutException", "TimeoutException", "NoStackTrace", "Exception", "Throwable"] {
    assert!(EventFilter::typed(expected).apply(&event), "{expected}");
  }
  for unrelated in ["RuntimeException", "PekkoException"] {
    assert!(!EventFilter::typed(unrelated).apply(&event), "{unrelated}");
  }
}

#[test]
fn the_built_in_hierarchy_knows_each_class_of_a_failure_as_the_loggers_do() {
  for class in CauseClass::ALL {
    let event = error_with_cause(class.name());
    assert_eq!(EventFilter::typed("NoStackTrace").apply(&event), class.is_no_stack_trace(), "{}", class.name());
    assert!(EventFilter::typed("Exception").apply(&event), "{}", class.name());
  }
}
