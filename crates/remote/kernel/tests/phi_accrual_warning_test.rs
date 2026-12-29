// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The warning of `PhiAccrualFailureDetector.scala:170-180`, which no test of Pekko covers.

extern crate fraktor_remote_testkit;

mod support {
  mod serializing_system;
  mod warnings;

  pub(super) use serializing_system::{start_system, start_system_with};
  pub(super) use warnings::Warnings;
}

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  logging::{LogEvent, MdcValue},
  setup::ActorSystemSetup,
};
use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  FailureDetector, FailureDetectorRegistry,
};
use fraktor_remote_port::RemoteClockPort;
use support::{start_system, start_system_with, Warnings};

#[derive(Clone, Default)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
  fn advance(&self, millis: u64) {
    self.0.set(self.0.get() + millis * 1_000_000);
  }
}

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

fn detector(pause: Duration, clock: &ManualClock) -> PhiAccrualFailureDetector<ManualClock> {
  let settings = PhiAccrualSettings::default().with_acceptable_heartbeat_pause(pause);
  PhiAccrualFailureDetector::new(settings, clock.clone()).expect("valid settings")
}

/// The intervals that are warned of when a heartbeat follows each of `intervals`.
fn warned_intervals(pause: Duration, intervals: &[u64]) -> Vec<u64> {
  let mut system = start_system_with(ActorSystemSetup::empty());
  let warnings = Warnings::of(&mut system);
  let clock = ManualClock::default();
  let detector = detector(pause, &clock).with_event_stream(system.event_stream());
  detector.heartbeat();
  for interval in intervals {
    clock.advance(*interval);
    detector.heartbeat();
  }
  warnings.take().iter().map(|warning| Warnings::address_and_interval(warning).1).collect()
}

#[test]
fn the_warning_has_the_text_and_the_marker_of_pekko() {
  let mut system = start_system();
  let warnings = Warnings::of(&mut system);
  let clock = ManualClock::default();
  let mut detector = detector(Duration::from_secs(3), &clock).with_event_stream(system.event_stream());
  detector.set_address("pekko://sys@host:25520");
  detector.heartbeat();
  clock.advance(2_000);
  detector.heartbeat();

  let warnings = warnings.take();
  let [warning] = warnings.as_slice() else { panic!("one warning, got {}", warnings.len()) };
  assert_eq!(
    warning.message(),
    Some("heartbeat interval is growing too large for address pekko://sys@host:25520: 2000 millis")
  );
  assert_eq!(warning.log_source(), detector.to_string());
  let hash = warning.log_source().strip_prefix("org.apache.pekko.remote.PhiAccrualFailureDetector@");
  assert!(hash.is_some_and(|hash| usize::from_str_radix(hash, 16).is_ok()), "{}", warning.log_source());
  let marker = warning.marker().expect("a marker");
  assert_eq!(marker.name(), "pekkoFailureDetectorGrowing");
  assert_eq!(marker.properties().len(), 1);
  assert_eq!(marker.properties()["pekkoRemoteAddress"], MdcValue::from("pekko://sys@host:25520"));
  assert!(warning.mdc().is_empty());
}

#[test]
fn the_source_of_a_warning_tells_detectors_apart_and_stays() {
  let clock = ManualClock::default();
  let (first, second) = (detector(Duration::ZERO, &clock), detector(Duration::ZERO, &clock));
  let source = first.to_string();
  assert_ne!(source, second.to_string());
  first.heartbeat();
  assert_eq!(Box::new(first).to_string(), source);
}

#[test]
fn an_interval_of_two_thirds_of_the_pause_warns() {
  assert_eq!(warned_intervals(Duration::from_secs(3), &[1_999, 2_000, 2_001]), [2_000, 2_001]);
}

#[test]
fn the_pause_is_divided_in_whole_milliseconds() {
  assert_eq!(warned_intervals(Duration::from_millis(3_002), &[1_999, 2_000]), [2_000]);
  // Pekko reads the pause with `toMillis`, so the limit is 0 here.
  assert_eq!(warned_intervals(Duration::from_micros(2_999), &[0, 1]), [0, 1]);
}

#[test]
fn a_pause_of_zero_warns_of_every_recorded_interval() {
  assert_eq!(warned_intervals(Duration::ZERO, &[1_000, 0]), [1_000, 0]);
}

#[test]
fn neither_the_first_heartbeat_nor_the_one_after_an_outage_warns() {
  assert_eq!(warned_intervals(Duration::from_secs(3), &[]), []);
  assert_eq!(warned_intervals(Duration::from_secs(3), &[60_000, 1_000]), []);
}

#[test]
fn a_detector_without_an_address_reports_that_it_has_none() {
  let mut system = start_system();
  let warnings = Warnings::of(&mut system);
  let detector = detector(Duration::ZERO, &ManualClock::default()).with_event_stream(system.event_stream());
  detector.heartbeat();
  detector.heartbeat();
  assert_eq!(warnings.take_named(), [("N/A".to_owned(), 0)]);
}

#[test]
fn a_registry_names_the_resource_of_each_detector() {
  let mut system = start_system();
  let warnings = Warnings::of(&mut system);
  let (clock, events) = (ManualClock::default(), system.event_stream());
  let factory_clock = clock.clone();
  let mut registry = FailureDetectorRegistry::new(move || {
    detector(Duration::from_secs(3), &factory_clock).with_event_stream(events.clone())
  })
  .with_resource_name(|node: &u32| format!("node-{node}"));
  registry.heartbeat(1);
  registry.heartbeat(2);
  clock.advance(2_000);
  registry.heartbeat(2);
  registry.heartbeat(1);
  assert_eq!(warnings.take_named(), [("node-2".to_owned(), 2_000), ("node-1".to_owned(), 2_000)]);
}
