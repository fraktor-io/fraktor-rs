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

// Rust regression tests for overlapping MetricsKit reports (#531).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  any::Any,
  io::{self, Write},
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Arc},
  thread,
  time::{Duration, Instant},
};

use fraktor_testkit::metrics_kit::{AveragingGauge, MetricKey, MetricsError, MetricsKit, MetricsKitSettings};

use std::mem;
const DEADLINE: Duration = Duration::from_secs(10);
const NL: &str = if cfg!(windows) { "\r\n" } else { "\n" };

enum PauseAction {
  Continue,
  Panic,
}

struct Pause {
  text: String,
  release: mpsc::Sender<PauseAction>,
}

impl Pause {
  fn resume(self) {
    self.release.send(PauseAction::Continue).expect("release the writer");
  }

  fn panic(self) {
    self.release.send(PauseAction::Panic).expect("panic the writer");
  }
}

struct Writer {
  bytes: Vec<u8>,
  pause_suffix: String,
  paused: mpsc::Sender<Pause>,
}

impl Writer {
  fn pause(&mut self) {
    let (release, action) = mpsc::channel();
    let text = String::from_utf8(mem::take(&mut self.bytes)).expect("UTF-8 output");
    self.paused.send(Pause { text, release }).expect("observe the writer");
    match action.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("test releases the writer") {
      | PauseAction::Continue => (),
      | PauseAction::Panic => panic!("injected writer panic"),
    }
  }
}

impl Write for Writer {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    self.bytes.extend_from_slice(bytes);
    if self.bytes.ends_with(self.pause_suffix.as_bytes()) {
      self.pause();
    }
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.pause();
    Ok(())
  }
}

struct Reports {
  kit: Arc<MetricsKit>,
  paused: mpsc::Receiver<Pause>,
}

impl Reports {
  fn new() -> Self {
    let (sender, paused) = mpsc::channel();
    let writer = Writer { bytes: Vec::new(), pause_suffix: format!("ops/s = -0.00{NL}"), paused: sender };
    let kit = Arc::new(MetricsKit::with_output(MetricsKitSettings::default(), Box::new(writer)));
    Self { kit, paused }
  }

  fn average(&self, name: &str) -> AveragingGauge {
    self.kit.average_gauge(&MetricKey::from_string(name)).expect("average gauge")
  }

  fn start(&self) -> mpsc::Receiver<thread::Result<()>> {
    let kit = Arc::clone(&self.kit);
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
      let result = catch_unwind(AssertUnwindSafe(|| kit.report_and_clear_metrics()));
      let _ = done.send(result);
    });
    result
  }

  fn start_failing(&self, timer_key: &str) -> mpsc::Receiver<thread::Result<()>> {
    let kit = Arc::clone(&self.kit);
    let key = MetricKey::from_string(timer_key);
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
      let result = catch_unwind(AssertUnwindSafe(|| {
        kit.timed_with_known_ops(&key, 0, || kit.report_and_clear_metrics()).expect("register failing timer");
      }));
      let _ = done.send(result);
    });
    result
  }

  fn next_pause(&self) -> Pause {
    self.paused.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("writer reached pause")
  }

  fn wait_until_taken(&self, key: &str) {
    let started = Instant::now();
    while self.kit.registered_metrics().contains_key(key) {
      assert!(
        started.elapsed() < TestTimeFactor::from_env().dilated(DEADLINE),
        "waiting for the second report to take {key}"
      );
      thread::yield_now();
    }
  }
}

fn finished(report: mpsc::Receiver<thread::Result<()>>) {
  report
    .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
    .expect("report returned")
    .expect("report did not panic");
}

fn panic_text(error: &(dyn Any + Send)) -> &str {
  error.downcast_ref::<String>().map(String::as_str).or_else(|| error.downcast_ref::<&str>().copied()).unwrap_or("")
}

fn line_value_in(text: &str, name: &str, prefix: &str) -> Option<f64> {
  text
    .lines()
    .map(str::trim)
    .zip(text.lines().map(str::trim).skip(1))
    .filter(|(key, _)| *key == name)
    .find_map(|(_, value)| value.strip_prefix(prefix))
    .map(|value| value.parse().expect("reported metric value"))
}

fn average_in(text: &str, name: &str) -> Option<f64> {
  line_value_in(text, name, "avg = ")
}

fn gauge_value_in(text: &str, name: &str) -> Option<f64> {
  line_value_in(text, name, "value = ")
}

#[test]
fn earlier_success_invalidates_waiting_report_lookup_but_keeps_its_snapshot() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  let first_done = reports.start();
  let first_pause = reports.next_pause();

  let second = reports.average("second");
  second.add(11);
  reports.average("second-only").add(44);
  let second_done = reports.start_failing("z-fail-second");
  reports.wait_until_taken("second");
  let first_again = reports.average("first");
  let second_again = reports.average("second");
  first_again.add(33);
  second_again.add(33);
  let visible_while_waiting = reports.kit.registered_metrics();
  let while_waiting = (first.value(), first_again.value(), second.value(), second_again.value());
  reports.average("current-only").add(55);

  assert_eq!(average_in(&first_pause.text, "first"), Some(11.0));
  first_pause.resume();
  let second_pause = reports.next_pause();
  finished(first_done);
  assert!(reports.kit.registered_metrics().is_empty());
  let replacement = reports.average("second");
  assert!(replacement.value().is_nan(), "the successful clear invalidates the second report's lookup");
  replacement.add(77);
  let reported_second = gauge_value_in(&second_pause.text, "second");
  assert_eq!(gauge_value_in(&second_pause.text, "second-only"), Some(44.0));
  assert_eq!(gauge_value_in(&second_pause.text, "first"), None);
  assert_eq!(gauge_value_in(&second_pause.text, "current-only"), None);
  second_pause.resume();
  finished(second_done);
  let registered = reports.kit.registered_metrics();
  assert_eq!(registered.keys().map(String::as_str).collect::<Vec<_>>(), ["second", "second-only", "z-fail-second"]);
  assert_eq!(reports.average("second").value(), 77.0);
  assert_eq!(reports.average("second-only").value(), 44.0);

  assert_eq!(while_waiting, (22.0, 22.0, 22.0, 22.0), "both reports publish while waiting for output");
  assert!(visible_while_waiting.is_empty(), "lookup adds no metric to the current registry");
  assert_eq!(reported_second, Some(22.0), "the second report reads its retained gauge before write");
  assert_eq!(second.value(), 22.0, "the replacement uses independent state");
}

#[test]
fn earlier_failure_leaves_the_later_reports_lookup_available() {
  let reports = Reports::new();
  reports.average("first").add(11);
  let first_done = reports.start_failing("z-fail-first");
  let first_pause = reports.next_pause();

  let second = reports.average("second");
  second.add(11);
  let second_done = reports.start_failing("z-fail-second");
  reports.wait_until_taken("second");
  first_pause.resume();
  let second_pause = reports.next_pause();
  finished(first_done);

  assert_eq!(reports.average("first").value(), 11.0);
  let second_again = reports.average("second");
  second_again.add(33);
  let during = (second.value(), second_again.value());
  assert_eq!(gauge_value_in(&second_pause.text, "first"), None);
  assert_eq!(gauge_value_in(&second_pause.text, "second"), Some(11.0));
  second_pause.resume();
  finished(second_done);
  let restored = reports.average("second").value();

  assert_eq!(during, (22.0, 22.0), "earlier failure leaves the second report's lookup available");
  assert_eq!(restored, 22.0);
}

#[test]
fn explicit_clear_invalidates_overlapping_lookups_but_both_failures_can_restore() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  reports.average("first-only").add(22);
  let first_done = reports.start_failing("z-fail-first");
  let first_pause = reports.next_pause();

  let second = reports.average("second");
  second.add(44);
  reports.average("second-only").add(55);
  let second_done = reports.start_failing("z-fail-second");
  reports.wait_until_taken("second");
  reports.average("current-only").add(99);
  reports.kit.clear_metrics();
  assert!(reports.kit.registered_metrics().is_empty());
  let new_first = reports.average("first");
  let new_second = reports.average("second");
  assert!(new_first.value().is_nan() && new_second.value().is_nan());
  new_first.add(33);
  new_second.add(66);

  first_pause.resume();
  let second_pause = reports.next_pause();
  finished(first_done);
  assert_eq!(gauge_value_in(&second_pause.text, "second"), Some(44.0));
  assert_eq!(gauge_value_in(&second_pause.text, "first"), None);
  second_pause.resume();
  finished(second_done);

  assert_eq!((first.value(), second.value()), (11.0, 44.0));
  assert_eq!(reports.average("first").value(), 33.0);
  assert_eq!(reports.average("first-only").value(), 22.0);
  assert_eq!(reports.average("second").value(), 66.0);
  assert_eq!(reports.average("second-only").value(), 55.0);
}

#[test]
fn a_newer_different_kind_does_not_expose_an_older_average_gauge() {
  let reports = Reports::new();
  let base = MetricKey::from_string("same");
  let key = base.child("hdr-histogram");
  let original = reports.kit.average_gauge(&key).expect("original gauge");
  original.add(11);
  let first_done = reports.start_failing("z-fail-first");
  let first_pause = reports.next_pause();

  let histogram = reports.kit.hdr_histogram(&base, 100, 2, "ms").expect("register a different metric kind");
  histogram.update(42).expect("record a histogram value");
  assert!(matches!(reports.kit.average_gauge(&key), Err(MetricsError::KindConflict { .. })));
  let second_done = reports.start_failing("z-fail-second");
  reports.wait_until_taken(key.as_str());

  let replacement = reports.kit.average_gauge(&key).expect("replacement gauge");
  assert!(replacement.value().is_nan(), "the newer histogram blocks lookup of the older average");
  replacement.add(33);
  first_pause.resume();
  let second_pause = reports.next_pause();
  finished(first_done);
  assert_eq!(gauge_value_in(&second_pause.text, key.as_str()), None);
  second_pause.resume();
  finished(second_done);

  assert_eq!(original.value(), 11.0);
  assert_eq!(reports.kit.average_gauge(&key).expect("restored gauge").value(), 33.0);
}

#[test]
fn a_structured_key_and_its_flattened_spelling_stay_independent_during_a_failed_report() {
  let reports = Reports::new();
  let structured_key = MetricKey::from_string("a").child("b");
  let flattened_key = MetricKey::from_string("a.b");
  assert_eq!((structured_key.as_str(), flattened_key.as_str()), ("a.b", "a-b"));
  let gauge = |key| reports.kit.average_gauge(key).expect("average gauge");

  let structured = gauge(&structured_key);
  let flattened = gauge(&flattened_key);
  structured.add(11);
  flattened.add(33);
  assert_eq!((structured.value(), flattened.value()), (11.0, 33.0), "the keys are independent outside a report");
  reports.kit.clear_metrics();

  let structured = gauge(&structured_key);
  structured.add(11);
  let done = reports.start_failing("z-fail");
  let pause = reports.next_pause();
  let structured_again = gauge(&structured_key);
  structured_again.add(33);
  let flattened = gauge(&flattened_key);
  flattened.add(55);
  let during = (structured.value(), structured_again.value(), flattened.value());

  assert_eq!(gauge_value_in(&pause.text, structured_key.as_str()), Some(11.0));
  assert_eq!(gauge_value_in(&pause.text, flattened_key.as_str()), None);
  pause.resume();
  finished(done);

  let keys: Vec<_> = reports.kit.registered_metrics().into_keys().collect();
  assert_eq!(
    (during, keys),
    ((22.0, 22.0, 55.0), vec!["a-b".to_owned(), "a.b".to_owned(), "z-fail".to_owned()]),
    "the exact lookup shares its gauge, and the distinct key registers and survives restoration"
  );
  assert_eq!((gauge(&structured_key).value(), gauge(&flattened_key).value()), (22.0, 55.0));
}

#[test]
fn a_later_report_with_a_distinct_key_does_not_hide_an_earlier_exact_match() {
  let reports = Reports::new();
  let structured_key = MetricKey::from_string("a").child("b");
  let flattened_key = MetricKey::from_string("a.b");
  let gauge = |key| reports.kit.average_gauge(key).expect("average gauge");
  let earlier = gauge(&flattened_key);
  earlier.add(11);
  let first_done = reports.start_failing("z-fail-first");
  let first_pause = reports.next_pause();

  let later = gauge(&structured_key);
  later.add(55);
  let second_done = reports.start_failing("z-fail-second");
  reports.wait_until_taken(structured_key.as_str());
  let earlier_again = gauge(&flattened_key);
  earlier_again.add(33);
  let during = (earlier.value(), earlier_again.value(), later.value());
  let registered_while_waiting = reports.kit.registered_metrics();

  assert_eq!(gauge_value_in(&first_pause.text, flattened_key.as_str()), Some(11.0));
  assert_eq!(gauge_value_in(&first_pause.text, structured_key.as_str()), None);
  first_pause.resume();
  let second_pause = reports.next_pause();
  finished(first_done);
  let second_value = gauge_value_in(&second_pause.text, structured_key.as_str());
  assert_eq!(gauge_value_in(&second_pause.text, flattened_key.as_str()), None);
  second_pause.resume();
  finished(second_done);

  assert_eq!(during, (22.0, 22.0, 55.0), "the later key does not shadow the earlier exact match");
  assert!(registered_while_waiting.is_empty(), "lookup adds no current registration");
  assert_eq!(second_value, Some(55.0));
  assert_eq!((gauge(&flattened_key).value(), gauge(&structured_key).value()), (22.0, 55.0));
}

#[test]
fn writer_unwind_and_waiting_report_poison_drop_their_lookups() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  let first_done = reports.start();
  let first_pause = reports.next_pause();

  let waiting = reports.average("waiting");
  waiting.add(22);
  let waiting_done = reports.start();
  reports.wait_until_taken("waiting");

  first_pause.panic();
  let writer_panic = first_done
    .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
    .expect("writer unwind")
    .expect_err("writer panicked");
  assert_eq!(panic_text(&*writer_panic), "injected writer panic");
  let poison = waiting_done
    .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
    .expect("waiting report unwind")
    .expect_err("output is poisoned");
  assert!(panic_text(&*poison).contains("PoisonError"), "{}", panic_text(&*poison));
  assert!(reports.kit.registered_metrics().is_empty());
  assert!(reports.average("first").value().is_nan());
  assert!(reports.average("waiting").value().is_nan());
  assert_eq!((first.value(), waiting.value()), (11.0, 22.0));
}
