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

//! Regression tests of the metrics kit's file descriptor metrics and failed reports.

// #454 regressions through the public APIs and the operating system.
// The descriptor limit is changed only in isolated child processes.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  fmt,
  io::{self, Write},
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_testkit::metrics_kit::{
  file_descriptor::FileDescriptorMetricSet, ConsoleReporter, FileDescriptorGauge, FileDescriptorValue, Metric,
  MetricKey, MetricsKit, MetricsKitSettings,
};
use serde::Deserialize;

#[cfg(unix)]
use std::env;
use std::error;
#[cfg(unix)]
use std::fs;
use std::thread;
const NL: &str = if cfg!(windows) { "\r\n" } else { "\n" };
const DEADLINE: Duration = Duration::from_secs(10);
const FAULT_MESSAGE: &str = "file descriptor reading unavailable";

#[derive(Debug)]
struct WriterError<const FLUSH: bool>(u8);

impl<const FLUSH: bool> fmt::Display for WriterError<FLUSH> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(FAULT_MESSAGE)
  }
}

impl<const FLUSH: bool> error::Error for WriterError<FLUSH> {}

#[derive(Clone, Copy)]
enum FailOnce {
  WriteAt(usize),
  Flush,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
  WriteFailed,
  FlushFailed,
  Flushed,
}

#[derive(Default)]
struct Capture {
  bytes: Vec<u8>,
  flushes: usize,
}

struct PauseAfterLine {
  suffix: Vec<u8>,
  reached: mpsc::Sender<()>,
  resume: mpsc::Receiver<()>,
}

#[derive(Default)]
struct Output {
  capture: Arc<Mutex<Capture>>,
  fail_once: Option<FailOnce>,
  events: Option<mpsc::Sender<Event>>,
  on_write: Option<Box<dyn FnOnce() + Send>>,
  pause_after_line: Option<PauseAfterLine>,
}

impl Output {
  fn with_fault(fail_once: FailOnce) -> Self {
    Self { fail_once: Some(fail_once), ..Self::default() }
  }

  fn record(&self, event: Event) {
    if let Some(events) = &self.events {
      let _ = events.send(event);
    }
  }
}

impl Write for Output {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    if let Some(on_write) = self.on_write.take() {
      on_write();
    }
    let mut capture = self.capture.lock().expect("capture");
    if let Some(FailOnce::WriteAt(offset)) = self.fail_once {
      let remaining = offset - capture.bytes.len();
      if remaining == 0 {
        self.fail_once = None;
        self.record(Event::WriteFailed);
        return Err(io::Error::new(io::ErrorKind::Unsupported, WriterError::<false>(17)));
      }
      let count = remaining.min(bytes.len());
      capture.bytes.extend_from_slice(&bytes[..count]);
      return Ok(count);
    }
    capture.bytes.extend_from_slice(bytes);
    if self.pause_after_line.as_ref().is_some_and(|pause| capture.bytes.ends_with(&pause.suffix)) {
      let pause = self.pause_after_line.take().expect("pause at matching line");
      drop(capture);
      pause.reached.send(()).expect("failure line was written");
      pause
        .resume
        .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
        .expect("resume after preparing the next report");
    }
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.capture.lock().expect("capture").flushes += 1;
    if matches!(self.fail_once, Some(FailOnce::Flush)) {
      self.fail_once = None;
      self.record(Event::FlushFailed);
      return Err(io::Error::new(io::ErrorKind::Unsupported, WriterError::<true>(23)));
    }
    self.record(Event::Flushed);
    Ok(())
  }
}

fn register_average(kit: &MetricsKit, name: &str, value: i64) {
  kit.average_gauge(&MetricKey::from_string(name)).expect("register averaging gauge").add(value);
}

fn assert_average(kit: &MetricsKit, name: &str, value: f64) {
  let metrics = kit.registered_metrics();
  let Metric::AveragingGauge(gauge) = &metrics[name] else {
    panic!("{name} is not an averaging gauge");
  };
  assert_eq!(gauge.value(), value);
}

fn assert_writer_error<const FLUSH: bool>(error: io::Error, marker: u8) {
  assert_eq!(error.kind(), io::ErrorKind::Unsupported);
  assert_eq!(error.to_string(), FAULT_MESSAGE);
  let original = error.get_ref().and_then(|inner| inner.downcast_ref::<WriterError<FLUSH>>());
  assert_eq!(original.map(|original| original.0), Some(marker));
}

fn pause_at(suffix: String) -> (Output, mpsc::Receiver<()>, mpsc::Sender<()>, mpsc::Receiver<Event>) {
  let (reached, line) = mpsc::channel();
  let (resume, wait) = mpsc::channel();
  let (events, reported) = mpsc::channel();
  let pause = PauseAfterLine { suffix: suffix.into_bytes(), reached, resume: wait };
  (Output { pause_after_line: Some(pause), events: Some(events), ..Output::default() }, line, resume, reported)
}

fn scheduled_settings() -> MetricsKitSettings {
  let mut settings = MetricsKitSettings::default();
  settings.console.scheduled_report_interval = Duration::from_millis(10);
  settings
}

fn assert_no_reports_after_shutdown(kit: &MetricsKit, events: &mpsc::Receiver<Event>, captured: &Mutex<Capture>) {
  kit.shutdown_metrics();
  let printed = captured.lock().expect("capture").bytes.len();
  events.try_iter().for_each(drop);
  assert_eq!(
    events.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(40))),
    Err(mpsc::RecvTimeoutError::Timeout)
  );
  assert_eq!(captured.lock().expect("capture").bytes.len(), printed);
}

#[test]
fn direct_and_manual_reports_stop_at_write_failure_and_leave_the_prefix_for_retry() {
  let output = Output::with_fault(FailOnce::WriteAt(7));
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  register_average(&kit, "healthy", 42);
  let metrics = kit.registered_metrics();
  let reporter = ConsoleReporter::new(false);
  let mut whole = Vec::new();
  reporter.report(&metrics, &mut whole).expect("uninterrupted report");
  let mut direct = Output::with_fault(FailOnce::WriteAt(7));

  let error = reporter.report(&metrics, &mut direct).expect_err("write stops reporting");
  assert_writer_error::<false>(error, 17);
  let capture = direct.capture.lock().expect("direct capture");
  assert_eq!(capture.bytes, whole[..7]);
  assert_eq!(capture.flushes, 0);

  kit.report_metrics().expect("manual write failure is suppressed");
  {
    let capture = captured.lock().expect("manual capture");
    assert_eq!(capture.bytes, whole[..7]);
    assert_eq!(capture.flushes, 0);
  }
  assert_average(&kit, "healthy", 42.0);
  kit.report_metrics().expect("manual report retry succeeds");
  let capture = captured.lock().expect("retry capture");
  assert_eq!(capture.bytes, [&whole[..7], &whole].concat());
  assert_eq!(capture.flushes, 1);
}

#[test]
fn flush_failure_preserves_the_full_report_and_the_original_error() {
  let output = Output::with_fault(FailOnce::Flush);
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  register_average(&kit, "healthy", 42);
  let metrics = kit.registered_metrics();
  let reporter = ConsoleReporter::new(false);
  let mut whole = Vec::new();
  reporter.report(&metrics, &mut whole).expect("uninterrupted report");
  let mut direct = Output::with_fault(FailOnce::Flush);

  let error = reporter.report(&metrics, &mut direct).expect_err("flush stops reporting");
  assert_writer_error::<true>(error, 23);
  let capture = direct.capture.lock().expect("direct capture");
  assert_eq!(capture.bytes, whole);
  assert_eq!(capture.flushes, 1);

  kit.report_metrics().expect("manual flush failure is suppressed");
  let capture = captured.lock().expect("manual capture");
  assert_eq!(capture.bytes, whole);
  assert_eq!(capture.flushes, 1);
  assert_average(&kit, "healthy", 42.0);
}

#[test]
fn report_and_clear_clears_after_write_failure_and_omits_key_on_next_report() {
  let output = Output::with_fault(FailOnce::WriteAt(0));
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  register_average(&kit, "healthy", 42);

  kit.report_and_clear_metrics();

  {
    let mut capture = captured.lock().expect("write failure capture");
    assert!(capture.bytes.is_empty());
    assert_eq!(capture.flushes, 0);
    capture.bytes.clear();
  }
  assert!(kit.registered_metrics().is_empty(), "write failure must clear the registry");
  kit.report_metrics().expect("next report after write failure");
  let capture = captured.lock().expect("next report capture");
  assert_eq!(capture.bytes, NL.as_bytes(), "cleared key must not appear on the next report");
  assert_eq!(capture.flushes, 1);
}

#[test]
fn report_and_clear_clears_after_flush_failure_and_omits_key_on_next_report() {
  let output = Output::with_fault(FailOnce::Flush);
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  register_average(&kit, "healthy", 42);
  let mut whole = Vec::new();
  ConsoleReporter::new(false).report(&kit.registered_metrics(), &mut whole).expect("uninterrupted report");

  kit.report_and_clear_metrics();

  {
    let mut capture = captured.lock().expect("flush failure capture");
    assert_eq!(capture.bytes, whole);
    assert_eq!(capture.flushes, 1);
    capture.bytes.clear();
  }
  assert!(kit.registered_metrics().is_empty(), "flush failure must clear the registry");
  kit.report_metrics().expect("next report after flush failure");
  let capture = captured.lock().expect("next report capture");
  assert_eq!(capture.bytes, NL.as_bytes(), "cleared key must not appear on the next report");
  assert_eq!(capture.flushes, 2);
}

#[test]
fn failed_write_shares_the_gauge_and_clears_after_output_failure() {
  assert_report_and_clear_shares_the_gauge(Some(FailOnce::WriteAt(0)));
}

#[test]
fn failed_flush_shares_the_gauge_and_clears_after_output_failure() {
  assert_report_and_clear_shares_the_gauge(Some(FailOnce::Flush));
}

#[test]
fn successful_clear_reports_the_snapshot_and_removes_the_shared_gauge() {
  assert_report_and_clear_shares_the_gauge(None);
}

fn assert_report_and_clear_shares_the_gauge(fault: Option<FailOnce>) {
  let (writing_tx, writing_rx) = mpsc::channel();
  let (registered_tx, registered_rx) = mpsc::channel();
  let output = Output {
    fail_once: fault,
    on_write: Some(Box::new(move || {
      writing_tx.send(()).expect("first write");
      registered_rx
        .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
        .expect("registration finished before writer returned");
    })),
    ..Output::default()
  };
  let capture = Arc::clone(&output.capture);
  let kit = Arc::new(MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output)));
  let same = MetricKey::from_string("same");
  let original = kit.average_gauge(&same).expect("original gauge");
  original.add(11);
  register_average(&kit, "old-only", 22);

  let mut before = Vec::new();
  ConsoleReporter::new(false).report(&kit.registered_metrics(), &mut before).expect("report before registration");
  let registering_kit = Arc::clone(&kit);
  let original_for_writer = original.clone();
  let registering = thread::spawn(move || {
    writing_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("report entered writer");
    let again = registering_kit.average_gauge(&same).expect("same gauge during reporting");
    again.add(33);
    let during = (original_for_writer.value(), again.value());
    let late = registering_kit.average_gauge(&MetricKey::from_string("late")).expect("different key");
    late.add(44);
    assert_eq!(late.value(), 44.0);
    registered_tx.send(()).expect("registration completed");
    (again, during)
  });
  kit.report_and_clear_metrics();
  let (again, during) = registering.join().expect("registration thread");
  {
    let mut capture = capture.lock().expect("first capture");
    match fault {
      | Some(FailOnce::WriteAt(_)) => assert!(capture.bytes.is_empty() && capture.flushes == 0),
      | Some(FailOnce::Flush) | None => {
        assert_eq!(capture.bytes, before);
        assert_eq!(capture.flushes, 1);
      },
    }
    capture.bytes.clear();
  }

  assert_eq!(during, (22.0, 22.0), "same-key lookup must share state while the writer is running");
  assert_eq!((original.value(), again.value()), (22.0, 22.0));
  assert!(kit.registered_metrics().is_empty());
  kit.report_metrics().expect("report after clear");
  assert_eq!(capture.lock().expect("empty report").bytes, NL.as_bytes());
}

#[test]
fn output_failure_during_clear_removes_explicit_replacement_too() {
  for fault in [FailOnce::WriteAt(0), FailOnce::Flush] {
    let (writing_tx, writing_rx) = mpsc::channel();
    let (registered_tx, registered_rx) = mpsc::channel();
    let kit = Arc::new(MetricsKit::with_output(
      MetricsKitSettings::default(),
      Box::new(Output {
        on_write: Some(Box::new(move || {
          writing_tx.send(()).expect("first write");
          registered_rx
            .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
            .expect("registration during the report");
        })),
        fail_once: Some(fault),
        ..Output::default()
      }),
    ));
    let original = kit.average_gauge(&MetricKey::from_string("same")).expect("original gauge");
    original.add(11);
    register_average(&kit, "old-only", 22);
    let registering_kit = Arc::clone(&kit);
    let registering = thread::spawn(move || {
      writing_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("report entered writer");
      registering_kit.clear_metrics();
      register_average(&registering_kit, "same", 33);
      registered_tx.send(()).expect("new gauge registered");
    });

    kit.report_and_clear_metrics();
    registering.join().expect("registration thread");
    assert_eq!(original.value(), 11.0);
    assert!(kit.registered_metrics().is_empty());
  }
}

fn assert_failed_clear_keeps_replacement(fault: Option<FailOnce>, clear: impl FnOnce(&MetricsKit)) -> Arc<MetricsKit> {
  let (writing_tx, writing_rx) = mpsc::channel();
  let (registered_tx, registered_rx) = mpsc::channel();
  let kit = Arc::new(MetricsKit::with_output(
    MetricsKitSettings::default(),
    Box::new(Output {
      on_write: Some(Box::new(move || {
        writing_tx.send(()).expect("first write");
        registered_rx
          .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
          .expect("registration during the report");
      })),
      fail_once: fault,
      ..Output::default()
    }),
  ));
  let original = kit.average_gauge(&MetricKey::from_string("same")).expect("original gauge");
  original.add(11);
  register_average(&kit, "old-only", 22);
  let registering_kit = Arc::clone(&kit);
  let registering = thread::spawn(move || {
    writing_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("report entered writer");
    // Explicitly clear before registering a fresh gauge. Ordinary same-key
    // lookup now has its own tests and must reuse the original gauge.
    registering_kit.clear_metrics();
    register_average(&registering_kit, "same", 33);
    registered_tx.send(()).expect("new gauge registered");
  });

  clear(&kit);
  registering.join().expect("registration thread");
  assert_eq!(original.value(), 11.0);
  assert_average(&kit, "same", 33.0);
  assert_average(&kit, "old-only", 22.0);

  kit
}

#[test]
fn timer_formatting_failure_stops_after_ops_per_second_and_clear_restores() {
  let output = Output::default();
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  let key = MetricKey::from_string("active-zero-ops");
  kit
    .timed_with_known_ops(&key, 0, || {
      let mut direct = Output::default();
      let error = ConsoleReporter::new(false)
        .report(&kit.registered_metrics(), &mut direct)
        .expect_err("the unstopped timer average is out of range");
      assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
      let prefix = &direct.capture.lock().expect("direct capture").bytes;
      assert!(String::from_utf8_lossy(prefix).ends_with(&format!("ops/s = -0.00{NL}")));

      kit.report_metrics().expect("manual formatting failure is suppressed");
      {
        let capture = captured.lock().expect("manual capture");
        assert_eq!(capture.bytes, *prefix);
        assert_eq!(capture.flushes, 0);
      }
      kit.report_and_clear_metrics();
      assert!(matches!(kit.registered_metrics().get("active-zero-ops"), Some(Metric::KnownOpsInTimespanTimer(_))));
    })
    .expect("register timer");

  assert_failed_clear_keeps_replacement(None, |kit| {
    kit.timed_with_known_ops(&key, 0, || kit.report_and_clear_metrics()).expect("register timer");
    assert!(matches!(kit.registered_metrics().get("active-zero-ops"), Some(Metric::KnownOpsInTimespanTimer(_))));
  });
}

#[test]
fn scheduled_reports_continue_after_write_and_flush_failures() {
  for (fault, event) in [(FailOnce::WriteAt(0), Event::WriteFailed), (FailOnce::Flush, Event::FlushFailed)] {
    let (events_tx, events_rx) = mpsc::channel();
    let output = Output { events: Some(events_tx), ..Output::with_fault(fault) };
    let captured = Arc::clone(&output.capture);
    let kit = MetricsKit::with_output(scheduled_settings(), Box::new(output));
    register_average(&kit, "scheduled", 42);

    assert_eq!(events_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("scheduled failure"), event);
    assert_eq!(
      events_rx.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("next scheduled flush"),
      Event::Flushed
    );
    assert_no_reports_after_shutdown(&kit, &events_rx, &captured);
    let capture = captured.lock().expect("scheduled capture");
    assert!(String::from_utf8_lossy(&capture.bytes).contains(&format!("avg = 42.00{NL}")));
    assert!(capture.bytes.ends_with(format!("{NL}{NL}").as_bytes()));
  }
}

#[test]
fn scheduled_reports_continue_after_timer_formatting_failure() {
  let (output, at_error_line, resume, reports) = pause_at(format!("ops/s = -0.00{NL}"));
  let captured = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(scheduled_settings(), Box::new(output));
  let key = MetricKey::from_string("active-zero-ops");
  kit
    .timed_with_known_ops(&key, 0, || {
      at_error_line
        .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
        .expect("scheduled report reached the unstopped timer's error");
    })
    .expect("register timer");
  // The first report has captured the unstopped timer. The next one can now read the stopped timer.
  reports.try_iter().for_each(drop);
  resume.send(()).expect("resume the first report");

  assert_eq!(
    reports.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("next scheduled flush"),
    Event::Flushed
  );
  assert_no_reports_after_shutdown(&kit, &reports, &captured);
  let capture = captured.lock().expect("capture");
  assert!(String::from_utf8_lossy(&capture.bytes).contains(&format!("ops/s = -0.00{NL}-- ")));
  assert!(capture.bytes.ends_with(format!("{NL}{NL}{NL}").as_bytes()));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod child {
  use std::process::Command;

  use super::*;

  const CHILD: &str = "FRAKTOR_TESTKIT_454_FD_CHILD";
  const FD_MAX: &str = "sample.file-descriptors.file-descriptors-max";
  const FD_OPEN: &str = "sample.file-descriptors.file-descriptors-open";
  const FD_RATIO: &str = "sample.file-descriptors.file-descriptors-ratio";
  const FD_MAX_BANNER: &str = "-- FileDescriptorMetricSet$$anon$2 ---------------------------------------------";
  const FD_RATIO_BANNER: &str = "-- FileDescriptorRatioGauge ----------------------------------------------------";

  fn fd_kit(output: Output, settings: MetricsKitSettings) -> MetricsKit {
    let kit = MetricsKit::with_output(settings, Box::new(output));
    kit.measure_file_descriptors(&MetricKey::from_string("sample")).expect("register FD gauges");
    kit
  }

  fn in_child(test: &str, run: impl FnOnce()) {
    if env::var_os(CHILD).is_some() {
      run();
      return;
    }
    let output = Command::new(env::current_exe().expect("test executable"))
      .args(["--exact", test, "--test-threads=1", "--nocapture"])
      .env(CHILD, "1")
      .output()
      .expect("run the isolated test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      output.status.success() && stdout.contains("1 passed"),
      "child result {}\n{stdout}\n{stderr}",
      output.status
    );
  }

  fn limits() -> libc::rlimit {
    let mut limits = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit writes to the struct owned by this call.
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) }, 0);
    limits
  }

  fn set_limits(limits: &libc::rlimit) {
    // SAFETY: setrlimit reads this initialized struct. The isolated child is the only affected
    // process.
    let result = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, limits) };
    assert_eq!(result, 0, "setrlimit: {}", io::Error::last_os_error());
  }

  struct RestoreLimit(libc::rlimit);

  impl RestoreLimit {
    fn exhaust() -> Self {
      let saved = limits();
      set_limits(&libc::rlimit { rlim_cur: 0, rlim_max: saved.rlim_max });
      Self(saved)
    }
  }

  impl Drop for RestoreLimit {
    fn drop(&mut self) {
      set_limits(&self.0);
    }
  }

  fn fd_failure_prefix() -> String {
    format!("{FD_MAX_BANNER}{NL}  {FD_MAX}{NL}             value = 0{NL}  {FD_OPEN}{NL}")
  }

  fn assert_same_prefix(capture: &Capture, prefix: &str) {
    assert_eq!(capture.bytes, prefix.as_bytes(), "output: {}", String::from_utf8_lossy(&capture.bytes));
    assert_eq!(capture.flushes, 0);
  }

  #[test]
  fn direct_report_keeps_the_os_error_after_writing_the_failed_gauge_key() {
    in_child("child::direct_report_keeps_the_os_error_after_writing_the_failed_gauge_key", || {
      let kit = fd_kit(Output::default(), MetricsKitSettings::default());
      let metrics = kit.registered_metrics();
      let mut output = Output::default();
      let reporter = ConsoleReporter::new(false);
      let _restore = RestoreLimit::exhaust();
      let expected = fs::read_dir("/dev/fd").expect_err("opening a new descriptor must fail");

      let error = reporter.report(&metrics, &mut output).expect_err("the open gauge failed");

      assert_same_prefix(&output.capture.lock().expect("capture"), &fd_failure_prefix());
      assert_eq!(error.raw_os_error(), expected.raw_os_error(), "the reporter must return the original OS error");
    });
  }

  #[test]
  fn ratio_only_report_returns_the_open_error_even_with_a_zero_limit() {
    in_child("child::ratio_only_report_returns_the_open_error_even_with_a_zero_limit", || {
      let kit = fd_kit(Output::default(), MetricsKitSettings::default());
      let mut metrics = kit.registered_metrics();
      metrics.retain(|key, _| key == FD_RATIO);
      let mut output = Output::default();
      let _restore = RestoreLimit::exhaust();
      let expected = fs::read_dir("/dev/fd").expect_err("opening a new descriptor must fail");

      let error =
        ConsoleReporter::new(false).report(&metrics, &mut output).expect_err("the ratio needs the open gauge");

      assert_same_prefix(&output.capture.lock().expect("capture"), &format!("{FD_RATIO_BANNER}{NL}  {FD_RATIO}{NL}"));
      assert_eq!(error.raw_os_error(), expected.raw_os_error());
    });
  }

  #[test]
  fn manual_output_and_clear_use_the_fd_failure_position() {
    in_child("child::manual_output_and_clear_use_the_fd_failure_position", || {
      let output = Output::default();
      let captured = Arc::clone(&output.capture);
      let kit = fd_kit(output, MetricsKitSettings::default());
      let keys = || kit.registered_metrics().into_keys().collect::<Vec<_>>();
      let restore = RestoreLimit::exhaust();

      let error = kit.report_metrics().expect_err("manual reporting returns the original getter error");
      let expected = fs::read_dir("/dev/fd").expect_err("opening a new descriptor must fail");
      assert_eq!(error.raw_os_error(), expected.raw_os_error());
      assert_same_prefix(&captured.lock().expect("manual capture"), &fd_failure_prefix());
      assert_eq!(keys(), [FD_MAX, FD_OPEN, FD_RATIO]);
      kit.report_and_clear_metrics();

      assert_same_prefix(&captured.lock().expect("clear capture"), &fd_failure_prefix().repeat(2));
      assert_eq!(keys(), [FD_MAX, FD_OPEN, FD_RATIO]);
      drop(restore);

      assert_failed_clear_keeps_replacement(None, |kit| {
        kit.measure_file_descriptors(&MetricKey::from_string("sample")).expect("register FD gauges");
        let _restore = RestoreLimit::exhaust();
        kit.report_and_clear_metrics();
        let metrics = kit.registered_metrics();
        assert!([FD_MAX, FD_OPEN, FD_RATIO].into_iter().all(|key| metrics.contains_key(key)));
      });
    });
  }

  #[test]
  fn write_error_on_the_failed_fd_key_terminator_takes_precedence() {
    in_child("child::write_error_on_the_failed_fd_key_terminator_takes_precedence", || {
      let prefix = fd_failure_prefix();
      let prefix = prefix.strip_suffix(NL).expect("the complete key line ends with a newline");
      let output = Output::with_fault(FailOnce::WriteAt(prefix.len()));
      let captured = Arc::clone(&output.capture);
      let kit = fd_kit(output, MetricsKitSettings::default());
      let mut direct = Output::with_fault(FailOnce::WriteAt(prefix.len()));
      let _restore = RestoreLimit::exhaust();

      let error = ConsoleReporter::new(false)
        .report(&kit.registered_metrics(), &mut direct)
        .expect_err("the writer failed before completing the key line");
      assert_writer_error::<false>(error, 17);
      assert_same_prefix(&direct.capture.lock().expect("direct capture"), prefix);

      kit.report_metrics().expect("manual reporting suppresses the earlier write failure");
      assert_same_prefix(&captured.lock().expect("manual capture"), prefix);
      assert_eq!(kit.registered_metrics().len(), 3);
    });
  }

  #[test]
  fn write_error_before_failed_fd_gauge_preserves_registration_on_clear() {
    in_child("child::write_error_before_failed_fd_gauge_preserves_registration_on_clear", || {
      let full_prefix = fd_failure_prefix();
      let key_prefix = full_prefix.strip_suffix(NL).expect("the complete key line ends with a newline");
      let _restore = RestoreLimit::exhaust();

      for (offset, expected_prefix) in [(0, ""), (key_prefix.len(), key_prefix)] {
        let output = Output::with_fault(FailOnce::WriteAt(offset));
        let captured = Arc::clone(&output.capture);
        let kit = fd_kit(output, MetricsKitSettings::default());

        kit.report_and_clear_metrics();

        assert_same_prefix(&captured.lock().expect("clear capture"), expected_prefix);
        let keys: Vec<_> = kit.registered_metrics().into_keys().collect();
        assert_eq!(keys, [FD_MAX, FD_OPEN, FD_RATIO], "offset {offset} must keep FD gauges registered");
      }
    });
  }

  #[test]
  fn manual_reporting_without_a_reporter_writes_nothing() {
    in_child("child::manual_reporting_without_a_reporter_writes_nothing", || {
      let settings = MetricsKitSettings { reporters: Vec::new(), ..MetricsKitSettings::default() };
      let output = Output::default();
      let captured = Arc::clone(&output.capture);
      let kit = fd_kit(output, settings);
      let _restore = RestoreLimit::exhaust();

      kit.report_metrics().expect("manual report without a reporter");

      assert_same_prefix(&captured.lock().expect("capture"), "");
      assert_eq!(kit.registered_metrics().len(), 3);
    });
  }

  #[test]
  fn scheduled_reports_continue_after_an_fd_read_failure() {
    in_child("child::scheduled_reports_continue_after_an_fd_read_failure", || {
      let (output, at_error_line, resume, reports) = pause_at(format!("  {FD_OPEN}{NL}"));
      let captured = Arc::clone(&output.capture);
      let restore = RestoreLimit::exhaust();
      let kit = fd_kit(output, scheduled_settings());

      at_error_line
        .recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE))
        .expect("the failed FD key line was written");
      let end_of_failure = {
        let capture = captured.lock().expect("capture");
        assert!(capture.bytes.ends_with(fd_failure_prefix().as_bytes()));
        capture.bytes.len()
      };
      reports.try_iter().for_each(drop);
      drop(restore);
      resume.send(()).expect("resume the report with the saved failure");

      assert_eq!(
        reports.recv_timeout(TestTimeFactor::from_env().dilated(DEADLINE)).expect("next scheduled flush"),
        Event::Flushed
      );
      assert_no_reports_after_shutdown(&kit, &reports, &captured);
      let capture = captured.lock().expect("capture");
      let after_failure = String::from_utf8_lossy(&capture.bytes[end_of_failure..]);
      assert!(after_failure.starts_with(FD_MAX_BANNER));
      assert!(after_failure.contains(&format!("  {FD_RATIO}{NL}")));
      assert!(after_failure.ends_with(&format!("{NL}{NL}{NL}")));
    });
  }
}

#[cfg(not(unix))]
#[test]
fn unsupported_platform_reports_each_gauge_separately() {
  use std::collections::BTreeMap;

  let reporter = ConsoleReporter::new(false);
  for (key, gauge) in FileDescriptorMetricSet::new().gauges() {
    if key == "file-descriptors.ratio" {
      assert!(matches!(gauge.value(), Ok(FileDescriptorValue::Ratio(value)) if value.is_nan()));
    } else {
      assert_eq!(gauge.value().expect_err("the platform lacks FD counts").kind(), io::ErrorKind::Unsupported,);
    }
    let metrics = BTreeMap::from([(key.to_owned(), Metric::FileDescriptorGauge(gauge))]);
    let mut output = Output::default();

    let result = reporter.report(&metrics, &mut output);

    let capture = output.capture.lock().expect("capture");
    let text = String::from_utf8_lossy(&capture.bytes);
    if key == "file-descriptors.ratio" {
      result.expect("the ratio can be reported on every platform");
      assert!(text.starts_with("-- FileDescriptorRatioGauge "));
      assert!(text.contains(&format!("  {key}{NL}             value = NaN{NL}")));
      assert_eq!(capture.flushes, 1);
    } else {
      let banner = if key == "file-descriptors.open" {
        "FileDescriptorMetricSet$$anon$1"
      } else {
        "FileDescriptorMetricSet$$anon$2"
      };
      assert_eq!(result.expect_err("the platform lacks FD counts").kind(), io::ErrorKind::Unsupported);
      assert!(text.starts_with(&format!("-- {banner} ")));
      assert_eq!(text.split_once(NL).expect("banner line").1, format!("  {key}{NL}"));
      assert_eq!(capture.flushes, 0);
    }
  }

  let output = Output::default();
  let capture = Arc::clone(&output.capture);
  let kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(output));
  kit.measure_file_descriptors(&MetricKey::from_string("sample")).expect("register FD gauges");
  assert_eq!(
    kit.report_metrics().expect_err("an unsupported count stops the manual report").kind(),
    io::ErrorKind::Unsupported
  );
  assert_eq!(kit.registered_metrics().len(), 3);
  let capture = capture.lock().expect("manual capture");
  assert_eq!(capture.flushes, 0);
  assert!(capture.bytes.ends_with(format!("  sample.file-descriptors.file-descriptors-max{NL}").as_bytes()));
}

#[derive(Deserialize)]
struct Trace {
  #[serde(rename = "publicGaugesTest")]
  steps: [Row; 5],
}

#[derive(Deserialize)]
struct Row {
  action: String,
  names: Vec<String>,
  unix: Vec<String>,
  unsupported: Vec<String>,
}

fn observe(gauge: &FileDescriptorGauge) -> &'static str {
  match gauge.value() {
    | Ok(FileDescriptorValue::Open(_)) => "Open",
    | Ok(FileDescriptorValue::Max(_)) => "Max",
    | Ok(FileDescriptorValue::Ratio(value)) if value.is_nan() && cfg!(not(unix)) => "NaN",
    | Ok(FileDescriptorValue::Ratio(value)) if value.is_nan() || value.is_finite() && value >= 0.0 => "Ratio",
    | Err(error) if error.kind() == io::ErrorKind::Unsupported => "Unsupported",
    | unexpected => panic!("unexpected file descriptor result: {unexpected:?}"),
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  step: usize,
  action: String,
  field: &'static str,
  expected: Vec<String>,
  actual: Vec<String>,
}

fn replay(json: &str) -> Result<(), Difference> {
  let trace: Trace = serde_json::from_str(json).expect("file descriptor trace");
  let set = FileDescriptorMetricSet::new();
  let mut gauges = Vec::new();
  for (step, row) in trace.steps.into_iter().enumerate() {
    assert_eq!(row.action, ["init", "gauges", "read", "gauges", "read"][step], "action at step {step}");
    let mut values = Vec::new();
    match row.action.as_str() {
      | "init" => gauges.clear(),
      | "gauges" => gauges = set.gauges().to_vec(),
      | "read" => values = gauges.iter().map(|(_, gauge)| observe(gauge).to_owned()).collect(),
      | other => panic!("unknown gauge action {other}"),
    }
    let names = gauges.iter().map(|(name, _)| (*name).to_owned()).collect::<Vec<_>>();
    if names != row.names {
      return Err(Difference { step, action: row.action, field: "names", expected: row.names, actual: names });
    }
    let expected = if cfg!(unix) { row.unix } else { row.unsupported };
    if values != expected {
      return Err(Difference { step, action: row.action, field: "values", expected, actual: values });
    }
  }
  Ok(())
}

#[test]
fn public_descriptor_gauges_follow_quint() {
  replay(include_str!("file_descriptor_traces.json")).expect("gauge names and public value variants");
}

#[test]
fn rejects_swapped_gauge_names() {
  let difference = replay(include_str!("file_descriptor_swapped_traces.json")).expect_err("swapped gauge names");
  assert_eq!(difference.step, 1);
  assert_eq!(difference.action, "gauges");
  assert_eq!(difference.field, "names");
  assert_eq!(difference.expected, ["file-descriptors.max", "file-descriptors.open", "file-descriptors.ratio"]);
  assert_eq!(difference.actual, ["file-descriptors.open", "file-descriptors.max", "file-descriptors.ratio"]);
}
