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

use std::collections::BTreeMap;
use std::env;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

use super::super::file_descriptor_gauge::FileDescriptorReads;
use super::super::known_ops_in_timespan_timer::operations_per_second;
use super::super::{
  AveragingGauge, FileDescriptorGauge, HdrHistogram, KnownOpsInTimespanTimer, Metric, MetricKey, MetricsError,
  MetricsKit, MetricsKitSettings,
};
use super::{
  format_half_up_2dp, format_half_up_fixed, format_java_double, format_pretty_duration, percentile_rank,
  write_timer_snapshot, ConsoleReporter, HistogramSnapshot, KitReportOutcome, TimerSnapshot,
};

#[cfg(windows)]
const LINE_ENDING: &str = "\r\n";
#[cfg(not(windows))]
const LINE_ENDING: &str = "\n";

fn platform_lines(lines: &[&str]) -> String {
  let mut out = String::new();
  for line in lines {
    out.push_str(line);
    out.push_str(LINE_ENDING);
  }
  out
}

const fn fd_reads(open: fn() -> io::Result<u64>, max: fn() -> io::Result<u64>) -> FileDescriptorReads {
  FileDescriptorReads {
    open,
    max,
    #[cfg(not(unix))]
    is_os: false,
  }
}

struct RecordingWriter {
  bytes: Vec<u8>,
  flushed: bool,
}

impl RecordingWriter {
  fn new() -> Self {
    Self { bytes: Vec::new(), flushed: false }
  }

  fn into_string(self) -> String {
    String::from_utf8(self.bytes).expect("reporter output must be valid UTF-8")
  }
}

impl Write for RecordingWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.bytes.extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.flushed = true;
    Ok(())
  }
}

struct FailingWriter;

impl Write for FailingWriter {
  fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
    Err(io::Error::new(io::ErrorKind::BrokenPipe, "write failed"))
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

struct StoppingMidWriteWriter {
  bytes: Vec<u8>,
  timer: KnownOpsInTimespanTimer,
  stopped_once: bool,
}

impl Write for StoppingMidWriteWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    self.bytes.extend_from_slice(buf);
    if !self.stopped_once {
      let text = String::from_utf8_lossy(&self.bytes);
      if text.contains("ops/s = -0.00") {
        self.stopped_once = true;
        let _was_stopped = self.timer.stop();
      }
    }
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

struct SharedBufferWriter {
  buf: Arc<Mutex<Vec<u8>>>,
}

impl Write for SharedBufferWriter {
  fn write(&mut self, data: &[u8]) -> io::Result<usize> {
    let mut guard = self.buf.lock().expect("buffer lock");
    guard.extend_from_slice(data);
    Ok(data.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

fn render_report(verbose: bool, metrics: &BTreeMap<String, Metric>) -> (String, bool) {
  let reporter = ConsoleReporter::new(verbose);
  let mut writer = RecordingWriter::new();
  reporter.report(metrics, &mut writer).expect("report should succeed");
  let flushed = writer.flushed;
  (writer.into_string(), flushed)
}

#[test]
fn empty_report_writes_trailing_newline_and_flushes() {
  let metrics = BTreeMap::new();
  let (output, flushed) = render_report(false, &metrics);
  assert_eq!(output, LINE_ENDING);
  assert!(flushed);
}

#[test]
fn single_averaging_gauge_emits_unified_and_dedicated_sections() {
  let gauge = AveragingGauge::new();
  gauge.add(10);
  gauge.add(20);

  let mut metrics = BTreeMap::new();
  metrics.insert("bench.avg".to_owned(), Metric::AveragingGauge(gauge));

  let (output, flushed) = render_report(false, &metrics);
  assert!(flushed);
  assert_eq!(
    output,
    platform_lines(&[
      "-- AveragingGauge --------------------------------------------------------------",
      "  bench.avg",
      "             value = 15.0",
      "",
      "-- AveragingGauge --------------------------------------------------------------",
      "  bench.avg",
      "                avg = 15.00",
      "",
      "",
    ])
  );
}

#[test]
fn averaging_gauge_shortest_round_trip_and_half_up_rounding() {
  let large_val = 2_671_382_013_561_037_f64 / 4.0;
  assert_eq!(format_half_up_2dp(0.125), "0.13");
  let carry_gauge = AveragingGauge::new();
  carry_gauge.add_slice(&[9, 10, 11]);
  assert_eq!(carry_gauge.value(), 10.0);
  assert_eq!(format_half_up_2dp(carry_gauge.value()), "10.00");
  assert_eq!(format_half_up_2dp(large_val), "667845503390259.20");
  assert_eq!(format_java_double(large_val), "6.678455033902592E14");
  assert_eq!(format_half_up_2dp(f64::NAN), "NaN");
  assert_eq!(format_half_up_2dp(f64::INFINITY), "Infinity");
  assert_eq!(format_half_up_2dp(f64::NEG_INFINITY), "-Infinity");

  let eighth_gauge = AveragingGauge::new();
  eighth_gauge.add_slice(&[0, 0, 0, 0, 0, 0, 0, 1]);
  let large_gauge = AveragingGauge::new();
  large_gauge.add_slice(&[667_845_503_390_259, 667_845_503_390_259, 667_845_503_390_259, 667_845_503_390_260]);

  let mut metrics = BTreeMap::new();
  metrics.insert("a.eighth".to_owned(), Metric::AveragingGauge(eighth_gauge));
  metrics.insert("b.large".to_owned(), Metric::AveragingGauge(large_gauge));

  let (output, flushed) = render_report(false, &metrics);
  assert!(flushed);
  assert!(output.contains(&format!("             value = 0.125{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("                avg = 0.13{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("             value = 6.678455033902592E14{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("                avg = 667845503390259.20{LINE_ENDING}")), "got:\n{output}");
}

#[test]
fn averaging_gauge_uses_pre_write_snapshot_across_both_sections() {
  struct MutatingOnFirstWrite {
    bytes: Vec<u8>,
    gauge: AveragingGauge,
    mutated: bool,
  }

  impl Write for MutatingOnFirstWrite {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
      if !self.mutated {
        self.mutated = true;
        self.gauge.add(1_000);
      }
      self.bytes.extend_from_slice(buf);
      Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
      Ok(())
    }
  }

  let gauge = AveragingGauge::new();
  gauge.add(10);
  let mut metrics = BTreeMap::new();
  metrics.insert("snap.avg".to_owned(), Metric::AveragingGauge(gauge.clone()));

  let reporter = ConsoleReporter::new(false);
  let mut writer = MutatingOnFirstWrite { bytes: Vec::new(), gauge, mutated: false };
  reporter.report(&metrics, &mut writer).expect("report should succeed");
  let output = String::from_utf8(writer.bytes).expect("valid utf-8");
  assert!(output.contains(&format!("             value = 10.0{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("                avg = 10.00{LINE_ENDING}")), "got:\n{output}");
}

#[test]
fn utf16_key_order_sorts_supplementary_before_bmp_pua() {
  let g_supp = AveragingGauge::new();
  g_supp.add(1);
  let g_pua = AveragingGauge::new();
  g_pua.add(2);

  let key_supp = "k.\u{10000}";
  let key_pua = "k.\u{E000}";

  let mut metrics = BTreeMap::new();
  metrics.insert(key_pua.to_owned(), Metric::AveragingGauge(g_pua));
  metrics.insert(key_supp.to_owned(), Metric::AveragingGauge(g_supp));

  let (output, _) = render_report(false, &metrics);
  let pos_supp = output.find(&format!("  {key_supp}{LINE_ENDING}")).expect("supplementary key present");
  let pos_pua = output.find(&format!("  {key_pua}{LINE_ENDING}")).expect("pua key present");
  assert!(pos_supp < pos_pua, "U+10000 must sort before U+E000 in UTF-16 order");
}

#[test]
fn global_section_order_and_unified_gauges_section() {
  let gauge_b = AveragingGauge::new();
  gauge_b.add(20);
  let gauge_a = AveragingGauge::new();
  gauge_a.add(10);

  let reads = fd_reads(|| Ok(42), || Ok(1024));

  let hist = HdrHistogram::new(1_000, 3, "ns").expect("histogram creation should succeed");
  hist.update(50).expect("update should succeed");

  let timer = KnownOpsInTimespanTimer::new(1_000);
  assert!(timer.stop());

  let mut metrics = BTreeMap::new();
  metrics.insert("z.avg".to_owned(), Metric::AveragingGauge(gauge_b));
  metrics.insert("a.avg".to_owned(), Metric::AveragingGauge(gauge_a));
  metrics.insert(
    "sys.file-descriptors.file-descriptors-open".to_owned(),
    Metric::FileDescriptorGauge(FileDescriptorGauge::open(reads)),
  );
  metrics.insert(
    "sys.file-descriptors.file-descriptors-max".to_owned(),
    Metric::FileDescriptorGauge(FileDescriptorGauge::max(reads)),
  );
  metrics.insert(
    "sys.file-descriptors.file-descriptors-ratio".to_owned(),
    Metric::FileDescriptorGauge(FileDescriptorGauge::ratio(reads)),
  );
  metrics.insert("bench.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));
  metrics.insert("bench.timer".to_owned(), Metric::KnownOpsInTimespanTimer(timer));

  let (output, flushed) = render_report(false, &metrics);
  assert!(flushed);

  let pos_gauges = output
    .find(&format!("-- AveragingGauge --------------------------------------------------------------{LINE_ENDING}"))
    .expect("unified gauges banner present");
  let pos_timer = output
    .find(&format!("-- KnownOpsInTimespanTimer -----------------------------------------------------{LINE_ENDING}"))
    .expect("timer banner present");
  let pos_hist = output
    .find(&format!("-- HdrHistogram ----------------------------------------------------------------{LINE_ENDING}"))
    .expect("histogram banner present");
  let pos_ded_avg = output
    .rfind(&format!("-- AveragingGauge --------------------------------------------------------------{LINE_ENDING}"))
    .expect("dedicated averaging gauge banner present");

  assert!(pos_gauges < pos_timer);
  assert!(pos_timer < pos_hist);
  assert!(pos_hist < pos_ded_avg);

  let pos_a = output.find(&format!("  a.avg{LINE_ENDING}")).expect("a.avg present");
  let pos_max =
    output.find(&format!("  sys.file-descriptors.file-descriptors-max{LINE_ENDING}")).expect("max key present");
  let pos_open =
    output.find(&format!("  sys.file-descriptors.file-descriptors-open{LINE_ENDING}")).expect("open key present");
  let pos_ratio =
    output.find(&format!("  sys.file-descriptors.file-descriptors-ratio{LINE_ENDING}")).expect("ratio key present");
  let pos_z = output.find(&format!("  z.avg{LINE_ENDING}")).expect("z.avg present");
  assert!(pos_a < pos_max);
  assert!(pos_max < pos_open);
  assert!(pos_open < pos_ratio);
  assert!(pos_ratio < pos_z);
  assert!(output.contains(&format!("             value = 0.041015625{LINE_ENDING}")));
}

#[test]
fn histogram_summary_has_nine_lines_and_verbose_matches_contract() {
  for sigfig in [0_u8, 3_u8, 5_u8] {
    let hist = HdrHistogram::new(10_000, sigfig, "ms").expect("histogram should construct");
    hist.update(10).expect("update 10");
    hist.update(20).expect("update 20");
    hist.update(30).expect("update 30");
    let snap = hist.snapshot();

    let mut metrics = BTreeMap::new();
    metrics.insert("latency.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));

    let (non_verbose, _) = render_report(false, &metrics);
    if sigfig == 0 {
      assert_eq!(snap.sub_bucket_count, 2);
      assert!(non_verbose.contains(&format!("               min = {} ms{LINE_ENDING}", snap.min)));
      assert!(non_verbose.contains(&format!("               max = {} ms{LINE_ENDING}", snap.max)));
      assert!(non_verbose.contains("              mean = "));
    } else {
      assert!(non_verbose.contains(&format!("               min = 10 ms{LINE_ENDING}")));
      assert!(non_verbose.contains(&format!("               max = 30 ms{LINE_ENDING}")));
      assert!(non_verbose.contains(&format!("              mean = 20.00 ms{LINE_ENDING}")));
    }
    assert!(non_verbose.contains("            stddev = "));
    assert!(!non_verbose.contains("50% <="));
    assert!(non_verbose.contains("              75% <= "));
    assert!(non_verbose.contains("              95% <= "));
    assert!(non_verbose.contains("              98% <= "));
    assert!(non_verbose.contains("              99% <= "));
    assert!(non_verbose.contains("            99.9% <= "));
    assert!(!non_verbose.contains("#[Mean"));

    let (verbose, _) = render_report(true, &metrics);
    assert!(
      verbose.contains("       Value     Percentile TotalCount 1/(1-Percentile)\n\n"),
      "verbose header must be followed immediately by a blank line:\n{verbose}"
    );
    assert!(verbose.contains("0.000000000000"));
    assert!(verbose.contains("0.100000000000"));
    if sigfig != 0 {
      assert!(verbose.contains("0.500000000000"));
      assert!(verbose.contains("0.550000000000"));
      assert!(verbose.contains("0.700000000000"));
    }
    assert!(!verbose.contains("inf"), "1.0 row must omit 4th column:\n{verbose}");

    let prec = usize::from(sigfig);
    let expected_max = if sigfig == 0 { snap.max as f64 } else { 30.0_f64 };
    let expected_final_and_footer = format!("{expected_max:>12.prec$} 1.000000000000          3\n#[Mean    =");
    assert!(
      verbose.contains(&expected_final_and_footer),
      "sigfig={sigfig} expected 1.0 row without 4th col immediately before #[Mean:\n{verbose}"
    );
    assert!(verbose.contains("StdDeviation   ="));
    assert!(verbose.contains("#[Max     ="));
    assert!(verbose.contains("#[Buckets ="));
    if sigfig == 0 {
      assert!(verbose.contains("SubBuckets     =            2]\n"), "sigfig=0 must report SubBuckets = 2:\n{verbose}");
    } else {
      assert!(verbose.contains("SubBuckets     ="));
      let expected_mean = format!("{:>12.prec$}", 20.0_f64);
      assert!(
        verbose.contains(&expected_mean),
        "sigfig={sigfig} verbose output should format Mean with {prec} decimals:\n{verbose}"
      );
    }
  }
}

#[test]
fn empty_histogram_verbose_footer_and_empty_unit_spacing() {
  let hist = HdrHistogram::new(100_000_000, 5, "").expect("histogram should construct");
  let mut metrics = BTreeMap::new();
  metrics.insert("empty.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));

  let (verbose, _) = render_report(true, &metrics);
  assert!(verbose.contains(&format!("               min = 0 {LINE_ENDING}")));
  assert!(verbose.contains(&format!("            stddev = 0.00{LINE_ENDING}")));
  assert!(verbose.contains(
    "       Value     Percentile TotalCount 1/(1-Percentile)\n\n\
     #[Mean    =      0.00000, StdDeviation   =      0.00000]\n\
     #[Max     =      0.00000, Total count    =            0]\n"
  ));
  assert!(verbose.contains("SubBuckets     =       262144]\n"));
}

#[test]
fn histogram_99_9_percentile_boundary_at_1000_and_41000_samples() {
  assert_eq!(percentile_rank(1_000, 99.9), 999);
  assert_eq!(percentile_rank(41_000, 99.9), 40_959);

  for (total, low_count, high_count) in [(1_000_i64, 999_i64, 1_i64), (41_000_i64, 40_959_i64, 41_i64)] {
    let hist = HdrHistogram::new(10_000, 3, "us").expect("histogram should construct");
    hist.update_with_count(1, low_count).expect("low samples");
    hist.update_with_count(1_000, high_count).expect("high samples");
    assert_eq!(hist.count(), total as u64);

    let mut metrics = BTreeMap::new();
    metrics.insert("boundary.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));

    let (output, _) = render_report(false, &metrics);
    assert!(
      output.contains(&format!("            99.9% <= 1 us{LINE_ENDING}")),
      "total={total} expected 99.9% <= 1 us, got:\n{output}"
    );
  }
}

#[test]
fn histogram_75_percentile_next_down_large_total_boundary() {
  let low_count: u64 = 6_755_399_441_055_743;
  let high_count: u64 = 2_251_799_813_685_250;
  let total_count = low_count + high_count;
  assert_eq!(percentile_rank(total_count, 75.0), low_count);

  let hist = HdrHistogram::new(100, 3, "ns").expect("histogram should construct");
  hist.update_with_count(1, low_count as i64).expect("low samples");
  hist.update_with_count(2, high_count as i64).expect("high samples");
  assert_eq!(hist.count(), total_count);

  let mut metrics = BTreeMap::new();
  metrics.insert("large_p75.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));

  let (output, _) = render_report(false, &metrics);
  assert!(
    output.contains(&format!("              75% <= 1 ns{LINE_ENDING}")),
    "expected 75% <= 1 ns at large total boundary, got:\n{output}"
  );
}

#[test]
fn verbose_histogram_30_percent_row_and_half_up_formatting() {
  assert_eq!(format_half_up_fixed(0.125, 2), "0.13");
  assert_eq!(format_half_up_fixed(1.125, 2), "1.13");
  assert_eq!(format_half_up_fixed(-0.0, 2), "-0.00");
  assert_eq!(format_half_up_fixed(f64::NAN, 3), "NaN");
  assert_eq!(format_half_up_fixed(f64::INFINITY, 3), "Infinity");
  assert_eq!(format_half_up_fixed(f64::NEG_INFINITY, 3), "-Infinity");

  let hist = HdrHistogram::new(100, 3, "ns").expect("histogram should construct");
  hist.update_with_count(1, 3).expect("3 of 1");
  hist.update_with_count(2, 7).expect("7 of 2");

  let mut metrics = BTreeMap::new();
  metrics.insert("p30.hdr-histogram".to_owned(), Metric::HdrHistogram(hist));

  let (verbose, _) = render_report(true, &metrics);
  assert!(
    verbose.contains("       1.000 0.300000000000          3           1.43\n"),
    "30% row must emit value 1 with cumulative count 3, got:\n{verbose}"
  );
  assert!(
    verbose.contains("       2.000 0.400000000000         10           1.67\n"),
    "40% row must emit value 2 with cumulative count 10, got:\n{verbose}"
  );
  assert!(
    verbose.contains("       2.000 1.000000000000         10\n#[Mean    ="),
    "100% row must follow 40% row immediately before footer, got:\n{verbose}"
  );

  // Also verify HALF_UP on verbose footer Mean (e.g., 1.125 with sigfig=2 -> 1.13, not 1.12)
  let hist_half = HdrHistogram::new(100, 2, "ns").expect("histogram should construct");
  hist_half.update_with_count(1, 7).expect("7 of 1");
  hist_half.update_with_count(2, 1).expect("1 of 2");
  let mut half_metrics = BTreeMap::new();
  half_metrics.insert("half_up.hdr-histogram".to_owned(), Metric::HdrHistogram(hist_half));
  let (half_verbose, _) = render_report(true, &half_metrics);
  assert!(
    half_verbose.contains("#[Mean    =         1.13,"),
    "verbose footer Mean must round 1.125 HALF_UP to 1.13, got:\n{half_verbose}"
  );
}

#[test]
fn histogram_weighted_sum_mean_half_up_1_975_and_control_1_95() {
  let hist_up = HdrHistogram::new(100, 2, "ns").expect("histogram should construct");
  hist_up.update_with_count(1, 1).expect("1 of 1");
  hist_up.update_with_count(2, 39).expect("39 of 2");
  let snap_up = hist_up.snapshot();
  assert_eq!(snap_up.mean, 1.975);

  let mut metrics_up = BTreeMap::new();
  metrics_up.insert("mean_up.hdr-histogram".to_owned(), Metric::HdrHistogram(hist_up));
  let (summary_up, _) = render_report(false, &metrics_up);
  assert!(
    summary_up.contains(&format!("              mean = 1.98 ns{LINE_ENDING}")),
    "1x1 + 39x2 (mean 1.975) must format as 1.98, got:\n{summary_up}"
  );
  let (verbose_up, _) = render_report(true, &metrics_up);
  assert!(
    verbose_up.contains("#[Mean    =         1.98,"),
    "verbose footer Mean must format 1.975 as 1.98, got:\n{verbose_up}"
  );

  let hist_ctrl = HdrHistogram::new(100, 2, "ns").expect("histogram should construct");
  hist_ctrl.update_with_count(1, 2).expect("2 of 1");
  hist_ctrl.update_with_count(2, 38).expect("38 of 2");
  let snap_ctrl = hist_ctrl.snapshot();
  assert_eq!(snap_ctrl.mean, 1.95);

  let mut metrics_ctrl = BTreeMap::new();
  metrics_ctrl.insert("mean_ctrl.hdr-histogram".to_owned(), Metric::HdrHistogram(hist_ctrl));
  let (summary_ctrl, _) = render_report(false, &metrics_ctrl);
  assert!(
    summary_ctrl.contains(&format!("              mean = 1.95 ns{LINE_ENDING}")),
    "2x1 + 38x2 (mean 1.95) must format as 1.95, got:\n{summary_ctrl}"
  );
  let (verbose_ctrl, _) = render_report(true, &metrics_ctrl);
  assert!(
    verbose_ctrl.contains("#[Mean    =         1.95,"),
    "verbose footer Mean must format 1.95 as 1.95, got:\n{verbose_ctrl}"
  );
}

#[test]
fn verbose_histogram_55_percent_row_cumulative_percentage_and_control() {
  let hist_55 = HdrHistogram::new(100, 3, "ns").expect("histogram should construct");
  hist_55.update_with_count(1, 55).expect("55 of 1");
  hist_55.update_with_count(2, 45).expect("45 of 2");

  let mut metrics_55 = BTreeMap::new();
  metrics_55.insert("p55.hdr-histogram".to_owned(), Metric::HdrHistogram(hist_55));
  let (verbose_55, _) = render_report(true, &metrics_55);
  assert!(
    verbose_55.contains("       1.000 0.550000000000         55           2.22\n"),
    "55x1 + 45x2 must emit value 1 with cumulative count 55 on 55% row, got:\n{verbose_55}"
  );
  assert!(
    verbose_55.contains("       2.000 0.600000000000        100           2.50\n"),
    "55x1 + 45x2 must continue to 60% row with value 2 and count 100, got:\n{verbose_55}"
  );
  assert!(
    verbose_55.contains("       2.000 1.000000000000        100\n#[Mean    ="),
    "55x1 + 45x2 must emit 100% row immediately before footer, got:\n{verbose_55}"
  );

  let hist_54 = HdrHistogram::new(100, 3, "ns").expect("histogram should construct");
  hist_54.update_with_count(1, 54).expect("54 of 1");
  hist_54.update_with_count(2, 46).expect("46 of 2");

  let mut metrics_54 = BTreeMap::new();
  metrics_54.insert("p54.hdr-histogram".to_owned(), Metric::HdrHistogram(hist_54));
  let (verbose_54, _) = render_report(true, &metrics_54);
  assert!(
    verbose_54.contains("       2.000 0.550000000000        100           2.22\n"),
    "54x1 + 46x2 must emit value 2 with cumulative count 100 on 55% row, got:\n{verbose_54}"
  );
  assert!(
    verbose_54.contains("       2.000 1.000000000000        100\n#[Mean    ="),
    "54x1 + 46x2 must emit 100% row immediately before footer, got:\n{verbose_54}"
  );
}

#[test]
fn pretty_duration_units_significant_digits_and_sentinel() {
  assert_eq!(format_pretty_duration(0).expect("0 ns"), "0.000 ns");
  assert_eq!(format_pretty_duration(10).expect("10 ns"), "10.00 ns");
  assert_eq!(format_pretty_duration(-10).expect("-10 ns"), "-10.00 ns");
  assert_eq!(format_pretty_duration(1_000).expect("1 us"), "1.000 \u{03bc}s");
  assert_eq!(format_pretty_duration(1_234_000).expect("1.234 ms"), "1.234 ms");
  assert_eq!(format_pretty_duration(2_003_500).expect("2.0035 ms HALF_UP"), "2.004 ms");
  assert_eq!(format_pretty_duration(2_003_400).expect("2.0034 ms"), "2.003 ms");
  assert_eq!(format_pretty_duration(9_999_500).expect("9.9995 ms carry"), "10.00 ms");
  assert_eq!(format_pretty_duration(1_000_000_000).expect("1 s"), "1.000 s");
  assert_eq!(format_pretty_duration(60_000_000_000).expect("1 min"), "1.000 min");
  assert_eq!(format_pretty_duration(3_600_000_000_000).expect("1 h"), "1.000 h");
  assert_eq!(format_pretty_duration(86_400_000_000_000).expect("1 d"), "1.000 d");
  assert_eq!(format_pretty_duration(-1_700_000_000_000_000_000).expect("large negative"), "-1.700e+18 ns");

  let err = format_pretty_duration(i64::MIN).expect_err("i64::MIN must fail");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

#[test]
fn timer_ops_per_second_uses_half_up_rounding_and_pretty_duration() {
  assert_eq!(format_half_up_2dp(244_140.625), "244140.63");
  assert_eq!(format_half_up_2dp(-0.0), "-0.00");

  let mut buf = Vec::new();
  let snapshot = TimerSnapshot { count: 1, elapsed: 4_096, ops_per_second: 244_140.625, avg_duration_nanos: 4_096 };
  write_timer_snapshot(&mut buf, "rounding.timer", snapshot).expect("timer write should succeed");
  let output = String::from_utf8(buf).expect("valid utf-8");
  assert_eq!(
    output,
    platform_lines(&[
      "  rounding.timer",
      "               ops = 1",
      "              time = 4.096 \u{03bc}s",
      "             ops/s = 244140.63",
      "               avg = 4.096 \u{03bc}s",
    ])
  );
}

#[test]
fn unstopped_zero_ops_timer_fails_on_avg_and_preserves_pre_write_snapshot() {
  let timer = KnownOpsInTimespanTimer::new(0);
  let mut metrics = BTreeMap::new();
  metrics.insert("zero.timer".to_owned(), Metric::KnownOpsInTimespanTimer(timer.clone()));

  let reporter = ConsoleReporter::new(false);
  let mut writer = StoppingMidWriteWriter { bytes: Vec::new(), timer, stopped_once: false };
  let err = reporter.report(&metrics, &mut writer).expect_err("unstopped zero-ops timer must fail on avg");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  let partial = String::from_utf8(writer.bytes).expect("valid utf-8");
  assert!(partial.contains(&format!("               ops = 0{LINE_ENDING}")));
  assert!(partial.contains("              time = -"));
  assert!(partial.contains(&format!("             ops/s = -0.00{LINE_ENDING}")));
  assert!(!partial.contains("               avg = "));

  let (next_output, flushed) = render_report(false, &metrics);
  assert!(flushed);
  assert!(next_output.contains("               avg = "), "got:\n{next_output}");
}

#[test]
fn file_descriptor_ratio_scientific_decimal_nan_and_exact_integers() {
  let sci_reads = fd_reads(|| Ok(1), || Ok(2048));
  let dec_reads = fd_reads(|| Ok(42), || Ok(1024));
  let nan_reads = fd_reads(|| Ok(42), || Ok(0));
  let large_reads = fd_reads(|| Ok((1_u64 << 53) + 1), || Ok((1_u64 << 63) - 1));

  let mut metrics = BTreeMap::new();
  metrics.insert("fd.ratio.a_sci".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::ratio(sci_reads)));
  metrics.insert("fd.ratio.b_dec".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::ratio(dec_reads)));
  metrics.insert("fd.ratio.c_nan".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::ratio(nan_reads)));
  metrics.insert("fd.count.a_max".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::max(large_reads)));
  metrics.insert("fd.count.b_open".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::open(large_reads)));

  let (output, _) = render_report(false, &metrics);
  assert!(output.contains(&format!(
    "-- FileDescriptorMetricSet$$anon$2 ---------------------------------------------{LINE_ENDING}"
  )));
  assert!(output.contains(&format!("             value = 4.8828125E-4{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("             value = 0.041015625{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("             value = NaN{LINE_ENDING}")), "got:\n{output}");
  assert!(output.contains(&format!("             value = {}{LINE_ENDING}", (1_u64 << 63) - 1)), "got:\n{output}");
  assert!(output.contains(&format!("             value = {}{LINE_ENDING}", (1_u64 << 53) + 1)), "got:\n{output}");
}

#[test]
fn file_descriptor_gauge_error_writes_banner_and_key_then_propagates_without_flushing() {
  let err_reads = fd_reads(|| Err(io::Error::new(io::ErrorKind::PermissionDenied, "fd open failed")), || Ok(1024));
  let mut metrics = BTreeMap::new();
  metrics.insert("fd.failing".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::ratio(err_reads)));

  let reporter = ConsoleReporter::new(false);
  let mut writer = RecordingWriter::new();
  let err = reporter.report(&metrics, &mut writer).expect_err("gauge error must propagate");
  assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
  assert_eq!(err.to_string(), "fd open failed");
  assert!(!writer.flushed, "writer must not be flushed when a gauge read fails");
  assert_eq!(
    writer.into_string(),
    platform_lines(&[
      "-- FileDescriptorRatioGauge ----------------------------------------------------",
      "  fd.failing",
    ])
  );
}

#[test]
fn operations_per_second_preserves_exact_division_order_at_1_ulp_boundary() {
  for (elapsed, ops) in [(1_i64, 1_i64), (11_i64, 1_i64)] {
    let expected = (ops as f64) / ((elapsed as f64) / 1_000_000_000.0);
    let wrong_order = (ops as f64 * 1_000_000_000.0) / (elapsed as f64);
    assert_ne!(
      expected.to_bits(),
      wrong_order.to_bits(),
      "test case ({elapsed}, {ops}) must distinguish division order by 1 ULP"
    );
    assert_eq!(operations_per_second(elapsed, ops).to_bits(), expected.to_bits());
  }
}

#[test]
fn direct_report_evaluates_gauges_before_first_write_and_prioritizes_writer_error() {
  static READ_CALLED: AtomicBool = AtomicBool::new(false);
  READ_CALLED.store(false, Ordering::SeqCst);

  let reads = fd_reads(
    || {
      READ_CALLED.store(true, Ordering::SeqCst);
      Err(io::Error::other("pre-evaluated gauge failure"))
    },
    || Ok(10),
  );
  let mut metrics = BTreeMap::new();
  metrics.insert("fd.after_write_fail".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::open(reads)));

  let reporter = ConsoleReporter::new(false);
  let mut writer = FailingWriter;
  let err = reporter.report(&metrics, &mut writer).expect_err("write error must propagate");
  assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
  assert!(
    READ_CALLED.load(Ordering::SeqCst),
    "ConsoleReporter::report must pre-evaluate gauges before the first write"
  );
}

#[test]
fn report_with_probe_reports_pre_evaluated_gauge_error_on_write_failure() {
  static PROBE_READ_CALLED: AtomicBool = AtomicBool::new(false);
  PROBE_READ_CALLED.store(false, Ordering::SeqCst);

  let reads = fd_reads(
    || {
      PROBE_READ_CALLED.store(true, Ordering::SeqCst);
      Err(io::Error::other("probed gauge failed"))
    },
    || Ok(10),
  );
  let mut metrics = BTreeMap::new();
  metrics.insert("fd.probed".to_owned(), Metric::FileDescriptorGauge(FileDescriptorGauge::open(reads)));

  let reporter = ConsoleReporter::new(false);
  let mut writer = FailingWriter;
  let outcome = reporter.report_with_probe(&metrics, &mut writer);
  assert!(PROBE_READ_CALLED.load(Ordering::SeqCst));
  assert!(
    matches!(outcome, KitReportOutcome::WriterError { has_metric_error: true }),
    "expected WriterError with has_metric_error=true"
  );
}

#[test]
fn metrics_error_display_matches_addendum_contract() {
  let out_of_range =
    MetricsError::HistogramValueOutOfRange { value: -5, lowest_discernible_value: 0, highest_trackable_value: 100 };
  assert_eq!(out_of_range.to_string(), "Given value -5 can not be stored in this histogram (min: 0, max: 100})");

  let invalid = MetricsError::InvalidArgument { reason: "bad arg".to_owned() };
  assert_eq!(invalid.to_string(), "bad arg");

  let conflict =
    MetricsError::KindConflict { key: "k".to_owned(), existing: "AveragingGauge", requested: "HdrHistogram" };
  assert_eq!(
    conflict.to_string(),
    "Key: [k] is already for different kind of metric! Was [HdrHistogram], expected [HdrHistogram]"
  );
}

#[test]
fn histogram_snapshot_stores_only_populated_buckets() {
  let mut raw = Histogram::<u64>::new_with_bounds(1, 1_000_000_000, 3).expect("raw histogram should construct");
  raw.record(10).expect("record 10");
  raw.record(1_000).expect("record 1000");

  let snapshot = HistogramSnapshot::from_histogram(&raw);
  assert_eq!(snapshot.total_count, 2);
  assert_eq!(snapshot.recorded_buckets.len(), 2);
  assert_eq!(snapshot.min, 10);
  assert_eq!(snapshot.max, 1_000);
  assert_eq!(snapshot.sub_bucket_count, 2_048);
}

#[test]
fn metrics_kit_hdr_histogram_validation_precedence_and_fd_partial_keep() {
  let buf = Arc::new(Mutex::new(Vec::new()));
  let kit =
    MetricsKit::with_output(MetricsKitSettings::default(), Box::new(SharedBufferWriter { buf: Arc::clone(&buf) }));

  let conflict_key = MetricKey::from_string("demo");
  let _gauge = kit.average_gauge(&conflict_key.child("hdr-histogram")).expect("register gauge");

  let Err(invalid_err) = kit.hdr_histogram(&conflict_key, 100, 6, "ns") else {
    panic!("invalid digits must fail first");
  };
  assert!(matches!(invalid_err, MetricsError::InvalidArgument { .. }));

  let Err(conflict_err) = kit.hdr_histogram(&conflict_key, 100, 3, "ns") else {
    panic!("valid args then conflict");
  };
  assert!(matches!(
    conflict_err,
    MetricsError::KindConflict { existing: "AveragingGauge", requested: "HdrHistogram", .. }
  ));

  let fd_prefix = MetricKey::from_string("sys");
  let _blocker =
    kit.average_gauge(&fd_prefix.child("file-descriptors").child("file-descriptors-max")).expect("register blocker");
  let reads = fd_reads(|| Ok(1), || Ok(2));
  let fd_err = kit
    .register_file_descriptor_gauges(
      &fd_prefix,
      [
        ("file-descriptors-open", FileDescriptorGauge::open(reads)),
        ("file-descriptors-max", FileDescriptorGauge::max(reads)),
        ("file-descriptors-ratio", FileDescriptorGauge::ratio(reads)),
      ],
    )
    .expect_err("max key conflict must fail");
  assert!(matches!(fd_err, MetricsError::InvalidArgument { .. }));
  assert_eq!(fd_err.to_string(), "A metric named sys.file-descriptors.file-descriptors-max already exists");

  let registered = kit.registered_metrics();
  assert!(registered.contains_key("sys.file-descriptors.file-descriptors-open"));
  assert!(!registered.contains_key("sys.file-descriptors.file-descriptors-ratio"));
  assert!(!registered.contains_key("sys.file-descriptors.open"));
}

#[test]
fn report_and_clear_restores_on_fd_error_and_clears_on_writer_only_error() {
  let failing_kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(FailingWriter));
  let ok_key = MetricKey::from_string("ok.avg");
  let _ok_gauge = failing_kit.average_gauge(&ok_key).expect("register avg");
  failing_kit.report_and_clear_metrics();
  assert!(
    failing_kit.registered_metrics().is_empty(),
    "writer-only error with no metric evaluation failure must clear registry"
  );

  let fd_fail_kit = MetricsKit::with_output(MetricsKitSettings::default(), Box::new(FailingWriter));
  let fd_prefix = MetricKey::from_string("fail");
  let bad_reads = fd_reads(|| Err(io::Error::new(io::ErrorKind::PermissionDenied, "rlimit zero")), || Ok(0));
  fd_fail_kit
    .register_file_descriptor_gauges(
      &fd_prefix,
      [
        ("file-descriptors-open", FileDescriptorGauge::open(bad_reads)),
        ("file-descriptors-max", FileDescriptorGauge::max(bad_reads)),
        ("file-descriptors-ratio", FileDescriptorGauge::ratio(bad_reads)),
      ],
    )
    .expect("register fd gauges");
  fd_fail_kit.report_and_clear_metrics();
  assert_eq!(
    fd_fail_kit.registered_metrics().len(),
    3,
    "FD evaluation error even behind a failing writer must restore snapshot"
  );
}

fn test_time_factor() -> f64 {
  env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|raw| raw.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0))
}

#[test]
fn output_mutex_poison_panics_waiter_and_cleans_up_in_flight_lookup() {
  struct PoisoningWriter {
    entered: Arc<(Mutex<bool>, Condvar)>,
    release: Arc<(Mutex<bool>, Condvar)>,
  }

  impl Write for PoisoningWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
      {
        let mut entered = self.entered.0.lock().expect("entered lock");
        *entered = true;
        self.entered.1.notify_all();
      }
      let mut release = self.release.0.lock().expect("release lock");
      while !*release {
        release = self.release.1.wait(release).expect("release wait");
      }
      panic!("intentional writer panic to poison output mutex");
    }

    fn flush(&mut self) -> io::Result<()> {
      Ok(())
    }
  }

  let timeout = Duration::try_from_secs_f64(5.0 * test_time_factor()).unwrap_or(Duration::MAX);
  let entered = Arc::new((Mutex::new(false), Condvar::new()));
  let release = Arc::new((Mutex::new(false), Condvar::new()));
  let kit = Arc::new(MetricsKit::with_output(
    MetricsKitSettings::default(),
    Box::new(PoisoningWriter { entered: Arc::clone(&entered), release: Arc::clone(&release) }),
  ));

  let key1 = MetricKey::from_string("poison.first");
  let g1 = kit.average_gauge(&key1).expect("register first gauge");
  g1.add(10);

  let kit_t1 = Arc::clone(&kit);
  let t1 = thread::spawn(move || {
    kit_t1.report_and_clear_metrics();
  });

  let entered_deadline = Instant::now() + timeout;
  let entered_ok = {
    let mut is_entered = entered.0.lock().expect("entered lock");
    while !*is_entered {
      let Some(remaining) = entered_deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      let (guard, wait_result) = entered.1.wait_timeout(is_entered, remaining).expect("entered wait");
      is_entered = guard;
      if wait_result.timed_out() {
        break;
      }
    }
    *is_entered
  };
  if !entered_ok {
    {
      let mut should_release = release.0.lock().expect("release lock");
      *should_release = true;
      release.1.notify_all();
    }
    let _t1_res = t1.join();
    panic!("timed out after {timeout:?} waiting for first writer to enter write()");
  }

  let key2 = MetricKey::from_string("poison.waiter");
  let reg_done = Arc::new((Mutex::new(false), Condvar::new()));
  let kit_reg = Arc::clone(&kit);
  let key2_reg = MetricKey::from_string(key2.as_str());
  let reg_done_worker = Arc::clone(&reg_done);
  let t_reg = thread::spawn(move || {
    let g2 = kit_reg.average_gauge(&key2_reg).expect("register waiter gauge");
    g2.add(42);
    let mut done = reg_done_worker.0.lock().expect("reg_done lock");
    *done = true;
    reg_done_worker.1.notify_all();
  });

  let reg_deadline = Instant::now() + timeout;
  let reg_ok = {
    let mut is_done = reg_done.0.lock().expect("reg_done lock");
    while !*is_done {
      let Some(remaining) = reg_deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      let (guard, wait_result) = reg_done.1.wait_timeout(is_done, remaining).expect("reg_done wait");
      is_done = guard;
      if wait_result.timed_out() {
        break;
      }
    }
    *is_done
  };
  if !reg_ok {
    {
      let mut should_release = release.0.lock().expect("release lock");
      *should_release = true;
      release.1.notify_all();
    }
    let _t1_res = t1.join();
    let _t_reg_res = t_reg.join();
    panic!("timed out after {timeout:?} waiting for key2 registration while first writer is blocked");
  }
  t_reg.join().expect("key2 registration thread should succeed");

  let kit_t2 = Arc::clone(&kit);
  let t2 = thread::spawn(move || {
    kit_t2.report_and_clear_metrics();
  });

  let detach_deadline = Instant::now() + timeout;
  let mut detached = false;
  while Instant::now() < detach_deadline {
    if !kit.registered_metrics().contains_key(key2.as_str()) {
      detached = true;
      break;
    }
    thread::yield_now();
  }
  if !detached {
    {
      let mut should_release = release.0.lock().expect("release lock");
      *should_release = true;
      release.1.notify_all();
    }
    let _t1_res = t1.join();
    let _t2_res = t2.join();
    panic!("timed out after {timeout:?} waiting for second reporter to detach key2 from registered_metrics()");
  }

  {
    let mut should_release = release.0.lock().expect("release lock");
    *should_release = true;
    release.1.notify_all();
  }

  assert!(t1.join().is_err(), "first reporter must panic to poison mutex");
  let t2_err = t2.join().expect_err("waiting reporter must panic on poisoned output mutex");
  let msg = t2_err
    .downcast_ref::<String>()
    .map(String::as_str)
    .or_else(|| t2_err.downcast_ref::<&str>().copied())
    .unwrap_or("");
  assert!(msg.contains("metrics output mutex poisoned"), "expected poisoned mutex panic message, got: {msg}");

  let fresh = kit.average_gauge(&key2).expect("lookup after poison unwind should create fresh");
  assert!(fresh.value().is_nan(), "in-flight lookup for waiting thread must be removed on poison unwind");
}
