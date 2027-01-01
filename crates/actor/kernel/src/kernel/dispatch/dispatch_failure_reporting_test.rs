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

use crate::kernel::tests::dilated;
use alloc::string::String;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::panic;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use super::{DispatchFailureReporting, REPORTING};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Error;
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// Reports twice on `context`, the second report from inside the delivery
/// of the first, and returns how many of the two reached the stream.
fn deliveries_of_a_nested_report_on(context: Option<usize>) -> usize {
  let mut system = ActorSystem::new("DispatchFailureReportingTest", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let subscriber = {
    let (deliveries, stream) = (Arc::clone(&deliveries), stream.clone());
    system.function_ref("reentrant", move |_: Option<&ActorRef>, _: Message| {
      if deliveries.fetch_add(1, Ordering::SeqCst) == 0 {
        DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "nested"));
      }
    })
  };
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
  DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "outer"));
  assert!(stream.unsubscribe(Some(subscriber), EventClass::of::<Error>()), "the subscription is removed");
  deliveries.load(Ordering::SeqCst)
}

#[test]
fn a_context_named_usize_max_is_no_context_and_publishes_every_report() {
  assert_eq!(deliveries_of_a_nested_report_on(Some(usize::MAX)), 2);
}

#[test]
fn a_named_context_sends_its_nested_report_to_the_standard_output() {
  assert_eq!(deliveries_of_a_nested_report_on(Some(7)), 1);
}

#[test]
fn a_named_context_sends_two_consecutive_nested_reports_to_the_standard_output() {
  let context = Some(13);
  let mut system = ActorSystem::new("DispatchFailureReportingTwoNestedTest", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let subscriber = {
    let (deliveries, stream) = (Arc::clone(&deliveries), stream.clone());
    system.function_ref("reentrant", move |_: Option<&ActorRef>, _: Message| {
      if deliveries.fetch_add(1, Ordering::SeqCst) == 0 {
        DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "nested-1"));
        DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "nested-2"));
      }
    })
  };
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
  DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "outer"));
  assert_eq!(deliveries.load(Ordering::SeqCst), 1, "both nested reports are diverted to stdout");
  DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "after"));
  assert_eq!(deliveries.load(Ordering::SeqCst), 2, "the outer guard is released once outer returns");
  assert!(stream.unsubscribe(Some(subscriber), EventClass::of::<Error>()), "the subscription is removed");
}

/// Work that a subscriber puts off runs when the report is over, and still counts as a part of it.
#[test]
fn work_that_a_report_has_left_behind_takes_its_guard_again() {
  let (context, other) = (Some(17), Some(19));
  let mut system = ActorSystem::new("DispatchFailureReportingResumeTest", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let subscriber = {
    let deliveries = Arc::clone(&deliveries);
    system.function_ref("reader", move |_: Option<&ActorRef>, _: Message| {
      deliveries.fetch_add(1, Ordering::SeqCst);
      assert!(DispatchFailureReporting::is_reporting(|| context), "the subscriber runs inside the report");
      assert!(!DispatchFailureReporting::is_reporting(|| other), "another context makes no report");
      assert!(!DispatchFailureReporting::is_reporting(|| None), "a context without a name is never known");
    })
  };
  let report =
    |event| DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, event));
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
  report("outer");
  assert_eq!(deliveries.load(Ordering::SeqCst), 1);
  assert!(!DispatchFailureReporting::is_reporting(|| context), "the report is over");

  DispatchFailureReporting::resume_with(context, || {
    assert!(DispatchFailureReporting::is_reporting(|| context));
    report("put off");
    DispatchFailureReporting::resume_with(context, || report("put off twice"));
    report("behind the inner work");
  });
  assert_eq!(deliveries.load(Ordering::SeqCst), 1, "the work is a part of the report, also behind inner work");
  assert!(!DispatchFailureReporting::is_reporting(|| context), "the work is over");

  report("after");
  assert_eq!(deliveries.load(Ordering::SeqCst), 2, "the next report reaches the stream again");
  assert!(stream.unsubscribe(Some(subscriber), EventClass::of::<Error>()), "the subscription is removed");
}

/// The guard cannot tell the nesting of a context without a name, so such work runs without it.
#[test]
fn work_on_a_context_named_usize_max_takes_no_guard() {
  DispatchFailureReporting::resume_with(Some(usize::MAX), || {
    assert!(!DispatchFailureReporting::is_reporting(|| Some(usize::MAX)));
  });
}

#[test]
fn work_that_panics_gives_the_guard_back() {
  let context = Some(23);
  let work = || DispatchFailureReporting::resume_with(context, || panic!("expected panic of the work"));
  assert!(panic::catch_unwind(work).is_err());
  assert!(!DispatchFailureReporting::is_reporting(|| context), "the unwind gives it back");
}

#[test]
fn reentering_reporting_panics_with_the_name_and_both_places() {
  let (done_tx, done_rx) = mpsc::channel();
  thread::spawn(move || {
    let outer_line = line!() + 1;
    let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| REPORTING.with(|_| REPORTING.with(|e| e.len()))));
    let message = unwound.map_err(|payload| {
      payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| String::from(*text)))
        .unwrap_or_default()
    });
    done_tx.send((message, outer_line)).expect("report the outcome");
  });

  let (message, line) =
    done_rx.recv_timeout(dilated(Duration::from_secs(10))).expect("the re-entry returned instead of hanging");
  let message = message.expect_err("the re-entry panicked");
  assert!(message.contains("lock `DispatchFailureReporting::reporting` taken again at"), "{message}");
  assert!(message.contains(&std::format!("dispatch_failure_reporting_test.rs:{line}:")), "{message}");
  assert_eq!(message.matches("dispatch_failure_reporting_test.rs:").count(), 2, "both places are named: {message}");
  assert_eq!(deliveries_of_a_nested_report_on(Some(11)), 1, "the unwind freed REPORTING");
}
