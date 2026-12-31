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

// Regression tests for the review follow-up of the metrics kit: the total
// count overflow of a single record, the atomic reading of the averaging
// gauge, and the registry handling of report-and-clear.
//
// These are not ports of Pekko cases and are not counted in the ledger.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::io;
use std::io::Write;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_testkit::metrics_kit::{
  AveragingGauge, ConsoleReporterSettings, HdrHistogram, MetricKey, MetricsError, MetricsKit, MetricsKitSettings,
  MetricsReporterKind,
};

use std::mem;
fn ok<T>(result: Result<T, MetricsError>) -> T {
  result.unwrap_or_else(|error| panic!("unexpected metrics error: {error}"))
}

fn kit_key() -> MetricKey {
  MetricKey::from_string("metrics-kit")
}

fn settings(reporters: Vec<MetricsReporterKind>, interval: Duration) -> MetricsKitSettings {
  MetricsKitSettings {
    reporters,
    console: ConsoleReporterSettings { scheduled_report_interval: interval, verbose: false },
  }
}

/// An output whose writes always fail.
struct FailingOutput;

impl Write for FailingOutput {
  fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
    Err(io::Error::new(io::ErrorKind::BrokenPipe, "the output is broken"))
  }

  fn flush(&mut self) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::BrokenPipe, "the output is broken"))
  }
}

/// An output a test reads back.
#[derive(Clone, Default)]
struct CapturedOutput {
  bytes: Arc<Mutex<Vec<u8>>>,
}

impl CapturedOutput {
  fn len(&self) -> usize {
    self.bytes.lock().unwrap().len()
  }

  fn take_text(&self) -> String {
    let bytes = mem::take(&mut *self.bytes.lock().unwrap());
    String::from_utf8(bytes).expect("metrics output is UTF-8")
  }
}

impl Write for CapturedOutput {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.bytes.lock().unwrap().extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

struct PauseFirstFlush {
  output: CapturedOutput,
  first_flush: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
}

impl Write for PauseFirstFlush {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.output.write(buf)
  }

  fn flush(&mut self) -> io::Result<()> {
    if let Some((entered, release)) = self.first_flush.take() {
      match entered.send(()) {
        | Ok(()) | Err(_) => {},
      }
      // Closing the channel also releases this wait when the test unwinds.
      match release.recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    self.output.flush()
  }
}

#[test]
fn a_single_record_past_the_total_count_limit_fails_and_changes_nothing() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));
  ok(histogram.update_with_count(0, i64::MAX));
  ok(histogram.update_with_count(0, i64::MAX));
  ok(histogram.update(0));
  assert_eq!(histogram.count(), u64::MAX, "the total count is at its limit");

  assert!(histogram.update(1).is_err(), "one more record does not fit");
  assert_eq!(histogram.count(), u64::MAX, "the failed record changed nothing");
}

#[test]
fn recording_at_and_above_the_trackable_value_keeps_the_failure_atomic() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));
  ok(histogram.update_with_count(100_000_000, 3));
  // Above the trackable value but inside the highest bucket.
  ok(histogram.update_with_count(100_000_001, 2));
  assert_eq!(histogram.count(), 5);

  assert!(histogram.update_with_count(10_000_000_000, 4).is_err(), "outside every bucket");
  assert_eq!(histogram.count(), 5, "the failed bulk record changed nothing");
}

#[test]
fn the_averaging_gauge_reads_one_state_while_threads_add() {
  let gauge = AveragingGauge::new();
  let writers: Vec<_> = (0..4)
    .map(|_| {
      let gauge = gauge.clone();
      thread::spawn(move || {
        for _ in 0..1_000 {
          gauge.add(2);
        }
      })
    })
    .collect();
  // Every value ever added is 2, so any consistent reading is exactly 2,
  // and a reading that mixes the sum of one state with the count of
  // another is not.
  while writers.iter().any(|writer| !writer.is_finished()) {
    let value = gauge.value();
    assert!(value.is_nan() || value == 2.0, "a mixed reading gave {value}");
  }
  for writer in writers {
    writer.join().expect("the writer thread");
  }
  assert_eq!(gauge.value(), 2.0);
}

#[test]
fn report_and_clear_clears_the_metrics_when_the_output_fails() {
  let kit =
    MetricsKit::with_output(settings(vec![MetricsReporterKind::Console], Duration::ZERO), Box::new(FailingOutput));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.report_and_clear_metrics();

  assert!(kit.registered_metrics().is_empty(), "an output failure still clears the metrics");
}

#[test]
fn report_and_clear_removes_the_metrics_when_the_output_succeeds() {
  let output = CapturedOutput::default();
  let kit =
    MetricsKit::with_output(settings(vec![MetricsReporterKind::Console], Duration::ZERO), Box::new(output.clone()));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.report_and_clear_metrics();

  assert!(kit.registered_metrics().is_empty(), "a successful report clears the metrics");
  assert!(output.len() > 0, "the report was printed");
}

#[test]
fn successful_report_and_clear_removes_metrics_registered_during_flush() {
  const HANG_TIMEOUT: Duration = Duration::from_secs(10);

  let first_key = kit_key().child("before-flush");
  let late_key = kit_key().child("during-flush");
  let output = CapturedOutput::default();
  let (entered, flush_entered) = mpsc::channel();
  let (release, flush_release) = mpsc::channel();
  let writer = PauseFirstFlush { output: output.clone(), first_flush: Some((entered, flush_release)) };
  let kit =
    Arc::new(MetricsKit::with_output(settings(vec![MetricsReporterKind::Console], Duration::ZERO), Box::new(writer)));
  let release_writer = release;
  ok(kit.average_gauge(&first_key)).add(11);

  let (reported, report_done) = mpsc::channel();
  let reporting_kit = Arc::clone(&kit);
  let reporting = thread::spawn(move || {
    reporting_kit.report_and_clear_metrics();
    let keys: Vec<_> = reporting_kit.registered_metrics().into_keys().collect();
    drop(reported.send(keys));
  });
  flush_entered.recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT)).expect("first report entered flush");

  let (registered, registration_done) = mpsc::channel();
  let registering_kit = Arc::clone(&kit);
  let registering_key = late_key.clone();
  let registering = thread::spawn(move || {
    ok(registering_kit.average_gauge(&registering_key)).add(44);
    match registered.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });
  registration_done
    .recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT))
    .expect("a distinct key was registered while flush was held");
  drop(release_writer);

  let registered_after_clear =
    report_done.recv_timeout(TestTimeFactor::from_env().dilated(HANG_TIMEOUT)).expect("report-and-clear returned");
  reporting.join().expect("reporting thread");
  registering.join().expect("registering thread");
  let first_report = output.take_text();
  assert!(
    first_report.lines().any(|line| line.trim() == first_key.as_str()),
    "the first report lacked the original key\n{first_report}"
  );

  kit.report_metrics().expect("the next report succeeds");
  let next_report = output.take_text();
  let reported_again: Vec<_> = [first_key.as_str(), late_key.as_str()]
    .into_iter()
    .filter(|key| next_report.lines().any(|line| line.trim() == *key))
    .collect();
  assert!(
    registered_after_clear.is_empty() && reported_again.is_empty(),
    "successful report-and-clear left metrics\nregistry after clear = {registered_after_clear:?}\nkeys in next report = {reported_again:?}"
  );
}
