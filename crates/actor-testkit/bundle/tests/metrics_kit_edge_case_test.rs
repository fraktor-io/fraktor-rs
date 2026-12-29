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

// Edge cases of the metrics kit (the design of #183,
// docs/design/issue-183-metrics-kit.md §10 step 3, with the behaviour §2 to §4
// fix: the reporter settings and lifecycle, the registry's clear and report).
//
// These are not ports of Pekko cases and are not counted in the ledger.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::io;
use std::io::Write;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Instant;

use fraktor_testkit::metrics_kit::{
  AveragingGauge, ConsoleReporterSettings, HdrHistogram, KnownOpsInTimespanTimer, Metric, MetricKey, MetricsError,
  MetricsKit, MetricsKitSettings, MetricsReporterKind,
};

/// An output a test reads back.
#[derive(Clone, Default)]
struct CapturedOutput {
  bytes: Arc<Mutex<Vec<u8>>>,
}

impl CapturedOutput {
  fn text(&self) -> String {
    String::from_utf8(self.bytes.lock().unwrap().clone()).expect("the report is UTF-8")
  }

  fn len(&self) -> usize {
    self.bytes.lock().unwrap().len()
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

fn ok<T>(result: Result<T, MetricsError>) -> T {
  result.unwrap_or_else(|error| panic!("unexpected metrics error: {error}"))
}

fn kit_key() -> MetricKey {
  MetricKey::from_string("metrics-kit")
}

fn settings(reporters: Vec<MetricsReporterKind>, interval: Duration, verbose: bool) -> MetricsKitSettings {
  MetricsKitSettings { reporters, console: ConsoleReporterSettings { scheduled_report_interval: interval, verbose } }
}

fn captured_kit(settings: MetricsKitSettings) -> (MetricsKit, CapturedOutput) {
  let output = CapturedOutput::default();
  (MetricsKit::with_output(settings, Box::new(output.clone())), output)
}

fn keys(kit: &MetricsKit) -> Vec<String> {
  kit.registered_metrics().into_keys().collect()
}

const LONG_INTERVAL: Duration = Duration::from_secs(60);
const PROMPT: Duration = Duration::from_secs(10);

// --- the timer -----------------------------------------------------------------

#[test]
fn timed_with_known_ops_stops_the_timer_when_the_block_panics() {
  let kit = MetricsKit::new(MetricsKitSettings::default());

  // The block's own payload, so a panic raised anywhere else does not pass.
  struct BlockPanic;

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    kit.timed_with_known_ops(&kit_key(), 10, || -> i32 { panic::panic_any(BlockPanic) })
  }));

  let Err(payload) = outcome else {
    panic!("the panic of the block propagates out of timed_with_known_ops");
  };
  assert!(payload.is::<BlockPanic>(), "the propagated panic is the one the block raised");
  let metrics = kit.registered_metrics();
  let Some(Metric::KnownOpsInTimespanTimer(timer)) = metrics.get("metrics-kit") else {
    panic!("no KnownOpsInTimespanTimer is registered under metrics-kit");
  };
  assert!(!timer.stop(), "the timer was stopped while the panic unwound");
  assert!(timer.elapsed() >= 0, "unwinding leaves a stopped timer with non-negative elapsed nanoseconds");
  assert_eq!(timer.count(), 10);
}

#[test]
fn a_timer_clone_shares_the_first_stop_and_all_public_readings() {
  let timer = KnownOpsInTimespanTimer::new(3);
  let clone = timer.clone();
  let elapsed: i64 = timer.elapsed();
  let avg: i64 = timer.avg_duration_nanos();
  let rate: f64 = timer.ops_per_second();

  assert_eq!(timer.count(), 3);
  assert!(elapsed < 0, "the unstopped timer should expose its negated epoch reading, got {elapsed}");
  assert_eq!(clone.elapsed(), elapsed);
  assert_eq!(avg, (elapsed as f64 / 3.0) as i64);
  assert_eq!(rate, 3.0 / (elapsed as f64 / 1_000_000_000.0));

  assert!(clone.stop(), "a clone can stop the timer");
  let stopped_elapsed = timer.elapsed();
  assert!(stopped_elapsed >= 0);
  assert_eq!(clone.elapsed(), stopped_elapsed);
  assert!(!timer.stop(), "a later stop keeps the first stop time");
  assert_eq!(timer.elapsed(), stopped_elapsed);
  assert_eq!(clone.elapsed(), stopped_elapsed);
  assert_eq!(timer.avg_duration_nanos(), (stopped_elapsed as f64 / 3.0) as i64);
  assert_eq!(clone.ops_per_second(), 3.0 / (stopped_elapsed as f64 / 1_000_000_000.0));
}

#[test]
fn an_unstopped_timer_with_no_operations_exposes_minimum_average_and_negative_zero_rate() {
  let timer = KnownOpsInTimespanTimer::new(0);
  let average: i64 = timer.avg_duration_nanos();
  let rate: f64 = timer.ops_per_second();

  assert_eq!((average, rate.to_bits()), (i64::MIN, (-0.0_f64).to_bits()));
}

#[test]
fn a_timer_computes_as_the_original_for_every_operation_count_before_and_after_stop() {
  for ops in [10, 1, 0, -3, i64::MAX, i64::MIN] {
    let timer = KnownOpsInTimespanTimer::new(ops);
    let elapsed = timer.elapsed();
    assert!(elapsed < 0, "ops {ops}: elapsed before stop is {elapsed}");
    assert_timer_readings(&timer, elapsed);

    assert!(timer.stop(), "ops {ops}: the first stop");
    let elapsed = timer.elapsed();
    assert!(elapsed >= 0, "ops {ops}: elapsed after stop is {elapsed}");
    assert_timer_readings(&timer, elapsed);
    assert_eq!(timer.count(), ops);
  }
}

fn assert_timer_readings(timer: &KnownOpsInTimespanTimer, elapsed: i64) {
  let ops = timer.count();
  let expected_avg = (elapsed as f64 / ops as f64) as i64;
  let expected_rate = ops as f64 / (elapsed as f64 / 1_000_000_000.0);
  assert_eq!(timer.avg_duration_nanos(), expected_avg, "ops {ops}, elapsed {elapsed}: average");
  let rate = timer.ops_per_second();
  if expected_rate.is_nan() {
    assert!(rate.is_nan(), "ops {ops}, elapsed {elapsed}: rate {rate}, expected NaN");
  } else {
    assert_eq!(
      rate.to_bits(),
      expected_rate.to_bits(),
      "ops {ops}, elapsed {elapsed}: rate {rate}, expected {expected_rate}"
    );
  }
}

// --- kinds and keys --------------------------------------------------------------

#[test]
fn a_key_holds_one_kind_and_a_conflict_leaves_the_registry_alone() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("conflict");
  let gauge = ok(kit.average_gauge(&key));
  gauge.add(3);
  let ran = AtomicBool::new(false);

  let result = kit.timed_with_known_ops(&key, 10, || ran.store(true, Ordering::SeqCst));

  let Err(error) = result else { panic!("a timer was registered over a gauge") };
  assert!(matches!(error, MetricsError::KindConflict { .. }), "unexpected error: {error}");
  assert!(error.to_string().contains("metrics-kit.conflict"), "the message names the key: {error}");
  assert!(!ran.load(Ordering::SeqCst), "the block does not run when the key holds another kind");
  assert_eq!(keys(&kit), ["metrics-kit.conflict"]);
  let metrics = kit.registered_metrics();
  let Some(Metric::AveragingGauge(registered)) = metrics.get("metrics-kit.conflict") else {
    panic!("the gauge is no longer registered");
  };
  registered.add(5);
  assert_eq!(gauge.value(), 4.0, "the registered gauge is the same gauge");
  assert_eq!(
    error.to_string(),
    "Key: [metrics-kit.conflict] is already for different kind of metric! \
     Was [KnownOpsInTimespanTimer], expected [KnownOpsInTimespanTimer]"
  );
}

#[test]
fn a_histogram_registers_below_its_key_so_a_gauge_of_the_same_key_does_not_conflict() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("hist");

  ok(kit.average_gauge(&key));
  ok(kit.hdr_histogram(&key, 100_000_000, 4, "ns"));

  assert_eq!(keys(&kit), ["metrics-kit.hist", "metrics-kit.hist.hdr-histogram"]);
  let Err(error) = kit.average_gauge(&key.child("hdr-histogram")) else {
    panic!("a gauge was registered over a histogram");
  };
  assert!(matches!(error, MetricsError::KindConflict { .. }), "unexpected error: {error}");
  assert_eq!(
    error.to_string(),
    "Key: [metrics-kit.hist.hdr-histogram] is already for different kind of metric! \
     Was [AveragingGauge], expected [AveragingGauge]"
  );
}

/// A kit whose only metric is a gauge holding 3, under the key where the
/// histogram of `latency` registers.
fn kit_with_a_gauge_at_the_latency_histogram_key() -> (MetricsKit, AveragingGauge) {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let gauge = ok(kit.average_gauge(&MetricKey::from_string("latency").child("hdr-histogram")));
  gauge.add(3);
  (kit, gauge)
}

fn assert_the_latency_gauge_stays_registered(kit: &MetricsKit, gauge: &AveragingGauge) {
  assert_eq!(keys(kit), ["latency.hdr-histogram"]);
  let again = ok(kit.average_gauge(&MetricKey::from_string("latency").child("hdr-histogram")));
  again.add(5);
  assert_eq!(gauge.value(), 4.0, "the registered gauge is the same gauge");
}

// The original builds the requested metric to name it in the conflict message
// (`MetricsKit.getOrRegister`), so a constructor that fails is what the caller
// sees.
#[test]
fn a_conflicting_histogram_request_with_invalid_digits_returns_the_constructor_error() {
  let (kit, gauge) = kit_with_a_gauge_at_the_latency_histogram_key();

  let result = kit.hdr_histogram(&MetricKey::from_string("latency"), 1000, 6, "ms");

  assert_the_latency_gauge_stays_registered(&kit, &gauge);
  let Err(error) = result else { panic!("a histogram was registered over a gauge") };
  let MetricsError::InvalidArgument { ref reason } = error else {
    panic!("expected the constructor's error, got: {error}");
  };
  assert_eq!(reason, "number_of_significant_value_digits must be between 0 and 5: 6");
}

// In the original, `Was` is the class of the metric built for this request, not
// of the registered one.
#[test]
fn a_histogram_conflict_names_the_requested_kind_and_existing_keeps_the_registered_one() {
  let (kit, gauge) = kit_with_a_gauge_at_the_latency_histogram_key();

  let result = kit.hdr_histogram(&MetricKey::from_string("latency"), 1000, 2, "ms");

  assert_the_latency_gauge_stays_registered(&kit, &gauge);
  let Err(error) = result else { panic!("a histogram was registered over a gauge") };
  let MetricsError::KindConflict { ref key, existing: "AveragingGauge", requested: "HdrHistogram" } = error else {
    panic!("unexpected error: {error:?}");
  };
  assert_eq!(key, "latency.hdr-histogram");
  assert_eq!(
    error.to_string(),
    "Key: [latency.hdr-histogram] is already for different kind of metric! \
     Was [HdrHistogram], expected [HdrHistogram]"
  );
}

#[test]
fn getting_a_histogram_again_returns_it_without_checking_the_arguments() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("hist");
  let first = ok(kit.hdr_histogram(&key, 100_000_000, 4, "ns"));
  ok(first.update(7));

  let again = ok(kit.hdr_histogram(&key, 0, 99, "ms"));

  assert_eq!(again.unit(), "ns", "the registered histogram keeps its unit");
  assert_eq!(again.count(), 1, "the registered histogram keeps its values");
  ok(again.update(8));
  assert_eq!(first.count(), 2, "both handles share the histogram");
}

// --- histogram bounds ------------------------------------------------------------

#[test]
fn a_histogram_records_up_to_the_top_of_its_last_bucket() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));

  for value in [0, 100_000_000, 100_000_001, 134_217_727] {
    ok(histogram.update(value));
  }
  for value in [134_217_728, 10_000_000_000, -1, i64::MIN] {
    let Err(error) = histogram.update(value) else { panic!("{value} was recorded") };
    assert!(error.to_string().contains("can not be stored in this histogram"), "{value}: {error}");
  }

  assert_eq!(histogram.count(), 4, "failed updates do not count");
  assert_eq!(histogram.min(), 0);
  assert_eq!(histogram.max(), 134_217_727);
  assert_eq!(histogram.unit(), "ns");
}

#[test]
fn the_overflow_message_names_the_value_and_the_bounds() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));

  let Err(error) = histogram.update(10_000_000_000) else { panic!("10 s in nanoseconds was recorded") };
  assert_eq!(
    error.to_string(),
    "Given value 10000000000 can not be stored in this histogram (min: 1, max: 100000000})"
  );

  let Err(neg_error) = histogram.update(-1) else { panic!("negative value was recorded") };
  assert_eq!(neg_error.to_string(), "Given value -1 can not be stored in this histogram (min: 1, max: 100000000})");

  let Err(count_error) = histogram.update_with_count(134_217_728, 3) else {
    panic!("out-of-range value with count was recorded")
  };
  assert_eq!(
    count_error.to_string(),
    "Given value 134217728 can not be stored in this histogram (min: 1, max: 100000000})"
  );
}

#[test]
fn an_empty_histogram_has_zero_min_and_max() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, ""));

  assert_eq!(histogram.count(), 0);
  assert_eq!(histogram.min(), 0);
  assert_eq!(histogram.max(), 0);
  assert_eq!(histogram.unit(), "");
}

#[test]
fn update_with_count_rejects_negative_counts_and_records_nothing_for_zero() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));

  assert!(histogram.update_with_count(10, -1).is_err(), "a negative count is an error");
  assert_eq!(histogram.count(), 0);
  ok(histogram.update_with_count(50, 0));
  assert_eq!(histogram.count(), 0, "a zero count records nothing");
  assert_eq!(histogram.max(), 0, "a zero count does not move the maximum");

  ok(histogram.update_with_count(20, 5));
  assert_eq!(histogram.count(), 5);
  assert_eq!(histogram.max(), 20);
  let Err(error) = histogram.update_with_count(134_217_728, 3) else { panic!("an out-of-range value was recorded") };
  assert!(error.to_string().contains("can not be stored in this histogram"), "{error}");
  assert_eq!(histogram.count(), 5, "an out-of-range value records nothing");
}

#[test]
fn update_with_count_records_nothing_when_the_total_count_would_overflow() {
  let histogram = ok(HdrHistogram::new(100_000_000, 4, "ns"));
  ok(histogram.update_with_count(1, i64::MAX));
  ok(histogram.update_with_count(1, i64::MAX));
  let total = 2 * (i64::MAX as u64);
  assert_eq!(histogram.count(), total);

  assert!(histogram.update_with_count(1, i64::MAX).is_err(), "the total count would overflow");
  assert_eq!(histogram.count(), total, "nothing is recorded");
}

#[test]
fn a_histogram_rejects_bounds_and_digits_the_original_rejects() {
  for (highest, digits) in [(1, 4), (0, 4), (-5, 4), (i64::MIN, 4), (100_000_000, 6), (100_000_000, u8::MAX)] {
    assert!(HdrHistogram::new(highest, digits, "ns").is_err(), "highest {highest}, digits {digits}");
  }
  for (highest, digits) in [(2, 0), (2, 5), (100_000_000, 0), (100_000_000, 5), (i64::MAX, 4)] {
    ok(HdrHistogram::new(highest, digits, "ns"));
  }
}

// --- file descriptors ------------------------------------------------------------

fn assert_metric_already_exists(result: Result<(), MetricsError>, key: &str) {
  let expected = format!("A metric named {key} already exists");
  let Err(error) = result else {
    panic!("expected {key} to fail as already registered");
  };
  let MetricsError::InvalidArgument { ref reason } = error else {
    panic!("expected InvalidArgument for {key}, got: {error:?}");
  };
  assert_eq!(reason, &expected);
  assert_eq!(error.to_string(), expected);
}

#[test]
fn measuring_file_descriptors_stops_at_open_conflict_and_matches_pekko_message() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("file-desc");
  let prefix = key.child("file-descriptors");
  let open_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-open";
  ok(kit.average_gauge(&prefix.child("file-descriptors.open")));

  assert_metric_already_exists(kit.measure_file_descriptors(&key), open_key);

  assert_eq!(keys(&kit), [open_key]);
  let metrics = kit.registered_metrics();
  assert!(matches!(metrics.get(open_key), Some(Metric::AveragingGauge(_))), "the existing open gauge stays registered");
}

#[test]
fn measuring_file_descriptors_keeps_open_when_max_conflicts() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("file-desc");
  let prefix = key.child("file-descriptors");
  let open_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-open";
  let max_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-max";
  ok(kit.average_gauge(&prefix.child("file-descriptors.max")));

  assert_metric_already_exists(kit.measure_file_descriptors(&key), max_key);

  assert_eq!(keys(&kit), [max_key, open_key]);
  let metrics = kit.registered_metrics();
  assert!(
    matches!(metrics.get(open_key), Some(Metric::FileDescriptorGauge(_))),
    "open registered before max conflicts stays in the registry"
  );
  assert!(matches!(metrics.get(max_key), Some(Metric::AveragingGauge(_))), "the existing max gauge stays registered");
}

#[test]
fn measuring_file_descriptors_keeps_open_and_max_when_ratio_conflicts() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("file-desc");
  let prefix = key.child("file-descriptors");
  let open_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-open";
  let max_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-max";
  let ratio_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-ratio";
  ok(kit.average_gauge(&prefix.child("file-descriptors.ratio")));

  assert_metric_already_exists(kit.measure_file_descriptors(&key), ratio_key);

  assert_eq!(keys(&kit), [max_key, open_key, ratio_key]);
  let metrics = kit.registered_metrics();
  assert!(
    matches!(metrics.get(open_key), Some(Metric::FileDescriptorGauge(_))),
    "open registered before ratio conflicts stays in the registry"
  );
  assert!(
    matches!(metrics.get(max_key), Some(Metric::FileDescriptorGauge(_))),
    "max registered before ratio conflicts stays in the registry"
  );
  assert!(
    matches!(metrics.get(ratio_key), Some(Metric::AveragingGauge(_))),
    "the existing ratio gauge stays registered"
  );
}

#[test]
fn measuring_file_descriptors_twice_under_one_key_fails_and_keeps_the_first_registration() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("file-desc");
  let open_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-open";
  ok(kit.measure_file_descriptors(&key));
  let first = keys(&kit);

  assert_metric_already_exists(kit.measure_file_descriptors(&key), open_key);

  assert_eq!(keys(&kit), first);
  ok(kit.measure_file_descriptors(&kit_key().child("other")));
  assert_eq!(kit.registered_metrics().len(), 6, "another key registers three more gauges");
}

#[test]
fn measuring_file_descriptors_after_partial_registration_fails_on_existing_open_gauge() {
  let kit = MetricsKit::new(MetricsKitSettings::default());
  let key = kit_key().child("file-desc");
  let prefix = key.child("file-descriptors");
  let open_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-open";
  let max_key = "metrics-kit.file-desc.file-descriptors.file-descriptors-max";
  ok(kit.average_gauge(&prefix.child("file-descriptors.max")));

  assert_metric_already_exists(kit.measure_file_descriptors(&key), max_key);
  let after_first = keys(&kit);
  assert_eq!(after_first, [max_key, open_key]);

  assert_metric_already_exists(kit.measure_file_descriptors(&key), open_key);

  assert_eq!(keys(&kit), after_first);
  let metrics = kit.registered_metrics();
  assert!(
    matches!(metrics.get(open_key), Some(Metric::FileDescriptorGauge(_))),
    "the previously registered open file descriptor gauge stays in the registry"
  );
  assert!(matches!(metrics.get(max_key), Some(Metric::AveragingGauge(_))), "the existing max gauge stays registered");
}

// --- clear and report ------------------------------------------------------------

#[test]
fn clear_empties_the_registry_and_report_leaves_it_alone() {
  let (kit, _output) = captured_kit(MetricsKitSettings::default());
  ok(kit.average_gauge(&kit_key().child("avg-size")));
  ok(kit.hdr_histogram(&kit_key().child("hist"), 100_000_000, 4, "ns"));
  ok(kit.timed_with_known_ops(&kit_key().child("timer"), 10, || ()));
  let registered = keys(&kit);

  kit.report_metrics().expect("manual report succeeds");
  assert_eq!(keys(&kit), registered, "report_metrics keeps every metric");

  kit.report_and_clear_metrics();
  assert!(kit.registered_metrics().is_empty(), "report_and_clear_metrics removes every metric");

  let gauge = ok(kit.average_gauge(&kit_key().child("avg-size")));
  assert!(gauge.value().is_nan(), "a key can be registered afresh after a clear");
  kit.clear_metrics();
  assert!(kit.registered_metrics().is_empty(), "clear_metrics removes every metric");
}

// --- settings and the reporter ---------------------------------------------------

#[test]
fn the_default_settings_are_the_test_reference_conf() {
  let settings = MetricsKitSettings::default();

  assert!(matches!(settings.reporters.as_slice(), [MetricsReporterKind::Console]), "reporters = [console]");
  assert_eq!(settings.console.scheduled_report_interval, Duration::ZERO, "scheduled-report-interval = 0 ms");
  assert!(!settings.console.verbose, "verbose = false");
}

#[test]
fn report_metrics_prints_every_registered_key() {
  let (kit, output) = captured_kit(MetricsKitSettings::default());
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);
  ok(ok(kit.hdr_histogram(&kit_key().child("hist"), 100_000_000, 4, "ns")).update(5));
  ok(kit.timed_with_known_ops(&kit_key().child("timer"), 10, || ()));

  kit.report_metrics().expect("manual report succeeds");

  let text = output.text();
  for key in ["metrics-kit.avg-size", "metrics-kit.hist.hdr-histogram", "metrics-kit.timer"] {
    assert!(text.contains(key), "the report lacks {key}:\n{text}");
  }
}

#[test]
fn without_reporters_report_metrics_prints_nothing() {
  let (kit, output) = captured_kit(settings(Vec::new(), Duration::ZERO, false));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.report_metrics().expect("manual report succeeds");
  kit.report_and_clear_metrics();

  assert_eq!(output.len(), 0, "no reporter, no output");
}

#[test]
fn a_repeated_console_entry_starts_one_reporter() {
  let report = |reporters: Vec<MetricsReporterKind>| {
    let (kit, output) = captured_kit(settings(reporters, Duration::ZERO, false));
    ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);
    kit.report_metrics().expect("manual report succeeds");
    output.text().matches("metrics-kit.avg-size").count()
  };

  let once = report(vec![MetricsReporterKind::Console]);
  let twice = report(vec![MetricsReporterKind::Console, MetricsReporterKind::Console]);

  assert!(once > 0, "the console reporter prints the key");
  assert_eq!(twice, once, "a repeated console entry prints as one reporter");
}

#[test]
fn verbose_reports_add_the_percentile_distribution() {
  let report = |verbose: bool| {
    let (kit, output) = captured_kit(settings(vec![MetricsReporterKind::Console], Duration::ZERO, verbose));
    let histogram = ok(kit.hdr_histogram(&kit_key().child("hist"), 100_000_000, 4, "ns"));
    for value in 0..1_000 {
      ok(histogram.update(value * 1_000));
    }
    kit.report_metrics().expect("manual report succeeds");
    output.text()
  };

  let plain = report(false);
  let verbose = report(true);

  assert!(verbose.len() > plain.len(), "the verbose report adds lines:\n{plain}\n---\n{verbose}");
}

// --- the scheduled reports -------------------------------------------------------

#[test]
fn scheduled_reports_print_until_shutdown() {
  let (kit, output) = captured_kit(settings(vec![MetricsReporterKind::Console], Duration::from_millis(20), false));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(PROMPT);
  while !output.text().contains("metrics-kit.avg-size") {
    assert!(Instant::now() < deadline, "no scheduled report within {PROMPT:?}");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
  kit.shutdown_metrics();
  let printed = output.len();
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));

  assert_eq!(output.len(), printed, "no scheduled report after shutdown_metrics");
}

#[test]
fn shutdown_ends_a_long_wait_at_once_and_is_idempotent() {
  let (kit, output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  let started = Instant::now();
  kit.shutdown_metrics();
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT),
    "shutdown_metrics waited {:?}",
    started.elapsed()
  );
  assert_eq!(
    output.text().matches("metrics-kit.avg-size").count(),
    2,
    "first shutdown_metrics prints the final report once"
  );
  let printed = output.len();

  let again = Instant::now();
  kit.shutdown_metrics();
  assert!(
    again.elapsed() < TestTimeFactor::from_env().dilated(PROMPT),
    "a second shutdown_metrics waited {:?}",
    again.elapsed()
  );
  assert_eq!(output.len(), printed, "a second shutdown_metrics does not duplicate the final report");
  drop(kit);
  assert_eq!(output.len(), printed, "dropping after shutdown_metrics does not duplicate the final report");
}

#[test]
fn dropping_the_kit_without_shutdown_stops_the_scheduled_reports() {
  let (kit, output) = captured_kit(settings(vec![MetricsReporterKind::Console], Duration::from_millis(20), false));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(PROMPT);
  while output.len() == 0 {
    assert!(Instant::now() < deadline, "no scheduled report within {PROMPT:?}");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }

  let started = Instant::now();
  drop(kit);
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT), "drop waited {:?}", started.elapsed());
  let printed = output.len();
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));

  assert_eq!(output.len(), printed, "no scheduled report after the drop");
}

#[test]
fn dropping_the_kit_ends_a_long_wait_at_once() {
  let (kit, _output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));

  let started = Instant::now();
  drop(kit);

  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT), "drop waited {:?}", started.elapsed());
}

// --- final report on shutdown (#364) -------------------------------------------

#[test]
fn shutdown_metrics_prints_final_report_once_when_started() {
  let (kit, output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);
  assert_eq!(output.len(), 0, "nothing is printed before the first interval or shutdown");

  let started = Instant::now();
  kit.shutdown_metrics();
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT),
    "shutdown_metrics waited {:?}",
    started.elapsed()
  );

  assert_eq!(
    output.text().matches("metrics-kit.avg-size").count(),
    2,
    "started console reporter prints one final report on shutdown_metrics"
  );
}

#[test]
fn shutdown_metrics_prints_nothing_when_interval_is_zero() {
  let (kit, output) = captured_kit(settings(vec![MetricsReporterKind::Console], Duration::ZERO, false));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.shutdown_metrics();

  assert_eq!(output.len(), 0, "unstarted reporter (interval 0) prints nothing on shutdown_metrics");
}

#[test]
fn shutdown_metrics_prints_nothing_when_console_reporter_is_disabled() {
  let (kit, output) = captured_kit(settings(Vec::new(), TestTimeFactor::from_env().dilated(LONG_INTERVAL), false));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.shutdown_metrics();

  assert_eq!(output.len(), 0, "disabled console reporter prints nothing on shutdown_metrics");
}

#[test]
fn second_shutdown_and_drop_do_not_duplicate_final_report() {
  let (kit, output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  kit.shutdown_metrics();
  assert_eq!(
    output.text().matches("metrics-kit.avg-size").count(),
    2,
    "first shutdown_metrics prints the final report once"
  );
  let printed = output.len();

  kit.shutdown_metrics();
  assert_eq!(output.len(), printed, "second shutdown_metrics must not print again");

  drop(kit);
  assert_eq!(output.len(), printed, "drop after shutdown_metrics must not print again");
}

#[test]
fn concurrent_shutdown_metrics_prints_final_report_once_before_return() {
  let (kit, output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  let kit = Arc::new(kit);
  let barrier = Arc::new(Barrier::new(2));
  let handles: Vec<_> = (0..2)
    .map(|_| {
      let kit = Arc::clone(&kit);
      let output = output.clone();
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        kit.shutdown_metrics();
        assert_eq!(
          output.text().matches("metrics-kit.avg-size").count(),
          2,
          "final report must be complete before shutdown_metrics returns"
        );
      })
    })
    .collect();

  for handle in handles {
    handle.join().expect("shutdown thread completed");
  }
  assert_eq!(
    output.text().matches("metrics-kit.avg-size").count(),
    2,
    "concurrent shutdown_metrics calls must print the final report exactly once"
  );
}

#[test]
fn shutdown_metrics_swallows_io_error_from_final_report() {
  struct BrokenPipeWriter {
    write_attempts: Arc<AtomicUsize>,
  }

  impl Write for BrokenPipeWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
      self.write_attempts.fetch_add(1, Ordering::Release);
      Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"))
    }

    fn flush(&mut self) -> io::Result<()> {
      Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"))
    }
  }

  let write_attempts = Arc::new(AtomicUsize::new(0));
  let kit = MetricsKit::with_output(
    settings(vec![MetricsReporterKind::Console], TestTimeFactor::from_env().dilated(LONG_INTERVAL), false),
    Box::new(BrokenPipeWriter { write_attempts: Arc::clone(&write_attempts) }),
  );
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);

  let started = Instant::now();
  kit.shutdown_metrics();
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT),
    "shutdown_metrics waited {:?}",
    started.elapsed()
  );
  assert!(
    write_attempts.load(Ordering::Acquire) > 0,
    "shutdown_metrics must attempt the final report even when the writer fails"
  );
}

#[test]
fn dropping_started_kit_without_shutdown_prints_final_report_once() {
  let (kit, output) = captured_kit(settings(
    vec![MetricsReporterKind::Console],
    TestTimeFactor::from_env().dilated(LONG_INTERVAL),
    false,
  ));
  ok(kit.average_gauge(&kit_key().child("avg-size"))).add(4);
  assert_eq!(output.len(), 0, "nothing is printed before drop");

  let started = Instant::now();
  drop(kit);
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(PROMPT), "drop waited {:?}", started.elapsed());

  assert_eq!(
    output.text().matches("metrics-kit.avg-size").count(),
    2,
    "dropping a started kit without shutdown_metrics prints one final report"
  );
}
