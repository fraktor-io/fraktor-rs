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

use core::cmp::Ordering;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::iter;

use hdrhistogram::Histogram;

use super::file_descriptor_gauge::FileDescriptorGaugeKind;
use super::{FileDescriptorValue, KnownOpsInTimespanTimer, Metric};

#[cfg(test)]
#[path = "console_reporter_test.rs"]
mod tests;

const CONSOLE_WIDTH: usize = 80;
const NL: &str = if cfg!(windows) { "\r\n" } else { "\n" };

pub(super) enum KitReportOutcome {
  Ok,
  WriterError { has_metric_error: bool },
  GaugeReadError(io::Error),
  TimerFormatError,
}

#[derive(Debug)]
enum InternalReportError {
  GaugeRead(io::Error),
  TimerFormat(io::Error),
  Output(io::Error),
}

enum GaugeSnapshot {
  Averaging(f64),
  FileDescriptor { kind: FileDescriptorGaugeKind, result: Option<io::Result<FileDescriptorValue>> },
}

#[derive(Clone, Copy)]
struct TimerSnapshot {
  count: i64,
  elapsed: i64,
  ops_per_second: f64,
  avg_duration_nanos: i64,
}

impl TimerSnapshot {
  fn from_timer(timer: &KnownOpsInTimespanTimer) -> Self {
    let (count, elapsed, ops_per_second, avg_duration_nanos) = timer.snapshot_fields();
    Self { count, elapsed, ops_per_second, avg_duration_nanos }
  }

  fn has_out_of_range_duration(self) -> bool {
    self.elapsed == i64::MIN || self.avg_duration_nanos == i64::MIN
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RecordedBucket {
  value: u64,
  count: u64,
}

/// Compact snapshot of an HDR histogram storing summary statistics and only non-zero buckets.
#[derive(Clone, Debug)]
pub(crate) struct HistogramSnapshot {
  total_count: u64,
  min: u64,
  max: u64,
  mean: f64,
  stdev: f64,
  sigfig: u8,
  bucket_count: u32,
  sub_bucket_count: u32,
  recorded_buckets: Vec<RecordedBucket>,
}

impl HistogramSnapshot {
  /// Builds a snapshot containing only populated buckets from `hist`.
  pub(crate) fn from_histogram(hist: &Histogram<u64>) -> Self {
    let total_count = hist.len();
    let sigfig = hist.sigfig();
    let bucket_count = u32::from(hist.buckets());
    let sub_bucket_count = (2_u32 * 10_u32.pow(u32::from(sigfig))).next_power_of_two();

    let recorded_buckets: Vec<RecordedBucket> = hist
      .iter_recorded()
      .map(|iv| RecordedBucket { value: iv.value_iterated_to(), count: iv.count_at_value() })
      .collect();

    let (min, max, mean, stdev) = if total_count == 0 {
      (0, 0, 0.0, 0.0)
    } else {
      let total_f64 = total_count as f64;
      let mut weighted_sum = 0.0_f64;
      for bucket in &recorded_buckets {
        let median = hist.median_equivalent(bucket.value) as f64;
        weighted_sum += median * (bucket.count as f64);
      }
      let mean = weighted_sum / total_f64;
      let mut var_sum = 0.0_f64;
      for bucket in &recorded_buckets {
        let median = hist.median_equivalent(bucket.value) as f64;
        var_sum += (median - mean).powi(2) * (bucket.count as f64);
      }
      let stdev = (var_sum / total_f64).sqrt();
      (hist.min(), hist.max(), mean, stdev)
    };

    Self { total_count, min, max, mean, stdev, sigfig, bucket_count, sub_bucket_count, recorded_buckets }
  }

  fn value_at_percentile(&self, percentile: f64) -> u64 {
    if self.total_count == 0 {
      return 0;
    }
    let rank = percentile_rank(self.total_count, percentile);
    self.value_and_count_at_rank(rank).0
  }

  fn value_and_count_at_rank(&self, rank: u64) -> (u64, u64) {
    let mut running: u64 = 0;
    for bucket in &self.recorded_buckets {
      running = running.saturating_add(bucket.count);
      if running >= rank {
        return (bucket.value, running);
      }
    }
    (self.max, self.total_count)
  }
}

struct ReportSnapshot<'a> {
  unified_gauges: Vec<(&'a str, GaugeSnapshot)>,
  timers: Vec<(&'a str, TimerSnapshot)>,
  histograms: Vec<(&'a str, HistogramSnapshot, &'a str)>,
  averaging_gauges: Vec<(&'a str, f64)>,
}

impl<'a> ReportSnapshot<'a> {
  fn from_map(metrics: &'a BTreeMap<String, Metric>) -> Self {
    let mut entries: Vec<(&'a str, &'a Metric)> = metrics.iter().map(|(k, v)| (k.as_str(), v)).collect();
    entries.sort_by(|(a, _), (b, _)| cmp_utf16(a, b));

    let mut unified_gauges = Vec::new();
    let mut timers = Vec::new();
    let mut histograms = Vec::new();
    let mut averaging_gauges = Vec::new();

    for (key, metric) in entries {
      match metric {
        | Metric::AveragingGauge(gauge) => {
          let value = gauge.value();
          unified_gauges.push((key, GaugeSnapshot::Averaging(value)));
          averaging_gauges.push((key, value));
        },
        | Metric::FileDescriptorGauge(gauge) => {
          let result = gauge.value();
          unified_gauges.push((key, GaugeSnapshot::FileDescriptor { kind: gauge.kind(), result: Some(result) }));
        },
        | Metric::KnownOpsInTimespanTimer(timer) => {
          timers.push((key, TimerSnapshot::from_timer(timer)));
        },
        | Metric::HdrHistogram(histogram) => {
          histograms.push((key, histogram.snapshot(), histogram.unit()));
        },
      }
    }

    Self { unified_gauges, timers, histograms, averaging_gauges }
  }

  fn has_any_metric_error(&self) -> bool {
    let gauge_err = self.unified_gauges.iter().any(|(_, entry)| match entry {
      | GaugeSnapshot::Averaging(_) => false,
      | GaugeSnapshot::FileDescriptor { result, .. } => matches!(result, Some(Err(_))),
    });
    if gauge_err {
      return true;
    }
    self.timers.iter().any(|(_, timer)| timer.has_out_of_range_duration())
  }
}

/// Formats registered metrics to an output stream following the Apache Pekko console format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsoleReporter {
  verbose: bool,
}

impl ConsoleReporter {
  /// Creates a new [`ConsoleReporter`].
  pub fn new(verbose: bool) -> Self {
    Self { verbose }
  }

  /// Formats `metrics` in UTF-16 key order and flushes `output`.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of a file descriptor gauge that cannot be read, of
  /// a timer whose duration cannot be formatted, or of a write to or flush of
  /// `output` that fails. The sections before the failure may already be written.
  pub fn report(&self, metrics: &BTreeMap<String, Metric>, output: &mut dyn Write) -> io::Result<()> {
    let mut snapshot = ReportSnapshot::from_map(metrics);
    match self.write_snapshot(&mut snapshot, output) {
      | Ok(()) => Ok(()),
      | Err(
        InternalReportError::GaugeRead(err) | InternalReportError::TimerFormat(err) | InternalReportError::Output(err),
      ) => Err(err),
    }
  }

  pub(super) fn report_with_probe(
    &self,
    metrics: &BTreeMap<String, Metric>,
    output: &mut dyn Write,
  ) -> KitReportOutcome {
    let mut snapshot = ReportSnapshot::from_map(metrics);
    match self.write_snapshot(&mut snapshot, output) {
      | Ok(()) => KitReportOutcome::Ok,
      | Err(InternalReportError::GaugeRead(err)) => KitReportOutcome::GaugeReadError(err),
      | Err(InternalReportError::TimerFormat(_)) => KitReportOutcome::TimerFormatError,
      | Err(InternalReportError::Output(_)) => {
        KitReportOutcome::WriterError { has_metric_error: snapshot.has_any_metric_error() }
      },
    }
  }

  fn write_snapshot(
    &self,
    snapshot: &mut ReportSnapshot<'_>,
    output: &mut dyn Write,
  ) -> Result<(), InternalReportError> {
    write_unified_gauges_section(output, &mut snapshot.unified_gauges)?;
    write_timers_section(output, &snapshot.timers)?;
    write_histograms_section(output, &snapshot.histograms, self.verbose)?;
    write_averaging_gauges_section(output, &snapshot.averaging_gauges)?;

    output.write_all(NL.as_bytes()).map_err(InternalReportError::Output)?;
    output.flush().map_err(InternalReportError::Output)?;
    Ok(())
  }
}

fn write_unified_gauges_section(
  output: &mut dyn Write,
  entries: &mut [(&str, GaugeSnapshot)],
) -> Result<(), InternalReportError> {
  if entries.is_empty() {
    return Ok(());
  }
  let banner_title = gauge_banner_title(&entries[0].1);
  write_banner(output, banner_title).map_err(InternalReportError::Output)?;
  for (key, entry) in entries {
    write!(output, "  {key}{NL}").map_err(InternalReportError::Output)?;
    write_gauge_entry(output, entry)?;
  }
  output.write_all(NL.as_bytes()).map_err(InternalReportError::Output)
}

fn write_gauge_entry(output: &mut dyn Write, entry: &mut GaugeSnapshot) -> Result<(), InternalReportError> {
  match entry {
    | GaugeSnapshot::Averaging(value) => {
      write!(output, "             value = {}{NL}", format_java_double(*value)).map_err(InternalReportError::Output)
    },
    | GaugeSnapshot::FileDescriptor { result, .. } => {
      if let Some(read_result) = result.take() {
        let value = read_result.map_err(InternalReportError::GaugeRead)?;
        write!(output, "             value = {}{NL}", format_fd_value(value)).map_err(InternalReportError::Output)?;
      }
      Ok(())
    },
  }
}

fn write_timers_section(output: &mut dyn Write, timers: &[(&str, TimerSnapshot)]) -> Result<(), InternalReportError> {
  if timers.is_empty() {
    return Ok(());
  }
  write_banner(output, "KnownOpsInTimespanTimer").map_err(InternalReportError::Output)?;
  for (key, timer_snapshot) in timers {
    write_timer_snapshot(output, key, *timer_snapshot)?;
  }
  output.write_all(NL.as_bytes()).map_err(InternalReportError::Output)
}

fn write_histograms_section(
  output: &mut dyn Write,
  histograms: &[(&str, HistogramSnapshot, &str)],
  verbose: bool,
) -> Result<(), InternalReportError> {
  if histograms.is_empty() {
    return Ok(());
  }
  write_banner(output, "HdrHistogram").map_err(InternalReportError::Output)?;
  for (key, hist_snapshot, unit) in histograms {
    write_histogram(output, key, hist_snapshot, unit, verbose).map_err(InternalReportError::Output)?;
  }
  output.write_all(NL.as_bytes()).map_err(InternalReportError::Output)
}

fn write_averaging_gauges_section(output: &mut dyn Write, gauges: &[(&str, f64)]) -> Result<(), InternalReportError> {
  if gauges.is_empty() {
    return Ok(());
  }
  write_banner(output, "AveragingGauge").map_err(InternalReportError::Output)?;
  for (key, value) in gauges {
    write!(output, "  {key}{NL}").map_err(InternalReportError::Output)?;
    write!(output, "                avg = {}{NL}", format_half_up_2dp(*value)).map_err(InternalReportError::Output)?;
  }
  output.write_all(NL.as_bytes()).map_err(InternalReportError::Output)
}

fn cmp_utf16(a: &str, b: &str) -> Ordering {
  a.encode_utf16().cmp(b.encode_utf16())
}

fn gauge_banner_title(entry: &GaugeSnapshot) -> &'static str {
  match entry {
    | GaugeSnapshot::Averaging(_) => "AveragingGauge",
    | GaugeSnapshot::FileDescriptor { kind, .. } => match kind {
      | FileDescriptorGaugeKind::Open => "FileDescriptorMetricSet$$anon$1",
      | FileDescriptorGaugeKind::Max => "FileDescriptorMetricSet$$anon$2",
      | FileDescriptorGaugeKind::Ratio => "FileDescriptorRatioGauge",
    },
  }
}

fn write_banner(output: &mut dyn Write, title: &str) -> io::Result<()> {
  let prefix = format!("-- {title} ");
  output.write_all(prefix.as_bytes())?;
  let dashes = CONSOLE_WIDTH.saturating_sub(prefix.len());
  for _ in 0..dashes {
    output.write_all(b"-")?;
  }
  output.write_all(NL.as_bytes())
}

fn format_fd_value(value: FileDescriptorValue) -> String {
  match value {
    | FileDescriptorValue::Open(n) | FileDescriptorValue::Max(n) => format!("{n}"),
    | FileDescriptorValue::Ratio(r) => format_java_double(r),
  }
}

fn shortest_decimal_ties_to_even(abs_value: f64) -> (u64, i32) {
  let sci = format!("{abs_value:e}");
  let (mant_str, exp_str) = match sci.split_once('e') {
    | Some(pair) => pair,
    | None => (sci.as_str(), "0"),
  };
  let exp_sci: i32 = exp_str.parse().unwrap_or(0);
  let (digits_str, frac_len) = match mant_str.split_once('.') {
    | Some((whole, frac)) => (format!("{whole}{frac}"), frac.len()),
    | None => (mant_str.to_owned(), 0),
  };
  let mut m: u64 = digits_str.parse().unwrap_or(0);
  let e = exp_sci - (frac_len as i32);

  if m % 2 == 1 {
    let bits = abs_value.to_bits();
    let biased_exp = ((bits >> 52) & 0x7ff) as i32;
    let raw_mant =
      if biased_exp == 0 { bits & ((1_u64 << 52) - 1) } else { (1_u64 << 52) | (bits & ((1_u64 << 52) - 1)) };
    let raw_exp = if biased_exp == 0 { 1 - 1023 - 52 } else { biased_exp - 1023 - 52 };
    let tz = raw_mant.trailing_zeros();
    let m_bin = u128::from(raw_mant >> tz);
    let e_bin = raw_exp + (tz as i32);

    if m > 1
      && is_exact_decimal_midpoint(2 * u128::from(m) - 1, e, m_bin, e_bin)
      && format!("{}e{e}", m - 1).parse::<f64>().ok() == Some(abs_value)
    {
      m -= 1;
    } else if is_exact_decimal_midpoint(2 * u128::from(m) + 1, e, m_bin, e_bin)
      && format!("{}e{e}", m + 1).parse::<f64>().ok() == Some(abs_value)
    {
      m += 1;
    }
  }

  (m, e)
}

fn is_exact_decimal_midpoint(two_m_odd: u128, e: i32, m_bin: u128, e_bin: i32) -> bool {
  if e_bin != e - 1 {
    return false;
  }
  if e >= 0 {
    let k = e as u32;
    k <= 22 && two_m_odd.checked_mul(5_u128.pow(k)) == Some(m_bin)
  } else {
    let k = (-e) as u32;
    if k > 24 {
      return false;
    }
    let pow5 = 5_u128.pow(k);
    m_bin.checked_mul(pow5) == Some(two_m_odd)
  }
}

fn format_non_finite(value: f64) -> Option<String> {
  if value.is_nan() {
    return Some("NaN".to_owned());
  }
  if value.is_infinite() {
    return Some(if value.is_sign_negative() { "-Infinity".to_owned() } else { "Infinity".to_owned() });
  }
  None
}

fn format_java_double(value: f64) -> String {
  if let Some(formatted) = format_non_finite(value) {
    return formatted;
  }
  if value == 0.0 {
    return if value.is_sign_negative() { "-0.0".to_owned() } else { "0.0".to_owned() };
  }
  let sign = if value.is_sign_negative() { "-" } else { "" };
  let abs = value.abs();
  let (m, e) = shortest_decimal_ties_to_even(abs);
  let digits = m.to_string();
  let sci_exp = e + (digits.len() as i32) - 1;

  if !(0.001..1e7).contains(&abs) {
    format_java_double_scientific(sign, &digits, sci_exp)
  } else if e >= 0 {
    format!("{sign}{digits}{}.0", "0".repeat(e as usize))
  } else if sci_exp >= 0 {
    let split = (sci_exp + 1) as usize;
    format!("{sign}{}.{}", &digits[..split], &digits[split..])
  } else {
    format_java_double_leading_fraction(sign, &digits, sci_exp)
  }
}

fn format_java_double_scientific(sign: &str, digits: &str, sci_exp: i32) -> String {
  if digits.len() == 1 {
    format!("{sign}{digits}.0E{sci_exp}")
  } else {
    format!("{sign}{}.{}E{sci_exp}", &digits[..1], &digits[1..])
  }
}

fn format_java_double_leading_fraction(sign: &str, digits: &str, sci_exp: i32) -> String {
  let zeros = (-sci_exp - 1) as usize;
  format!("{sign}0.{}{digits}", "0".repeat(zeros))
}

fn format_half_up_2dp(value: f64) -> String {
  format_half_up_fixed(value, 2)
}

fn format_zero(sign: &str, decimals: usize) -> String {
  if decimals == 0 {
    format!("{sign}0")
  } else {
    format!("{sign}0.{}", "0".repeat(decimals))
  }
}

fn format_half_up_fixed(value: f64, decimals: usize) -> String {
  if let Some(formatted) = format_non_finite(value) {
    return formatted;
  }
  let sign = if value.is_sign_negative() { "-" } else { "" };
  if value == 0.0 {
    return format_zero(sign, decimals);
  }
  let (m, e) = shortest_decimal_ties_to_even(value.abs());
  let digits = m.to_string();
  if e >= 0 {
    return format_integer_with_zeros(sign, &digits, e as usize, decimals);
  }
  let neg_e = (-e) as usize;
  let (int_part, leading_frac_zeros, raw_frac) = split_fraction_parts(&digits, neg_e);

  if leading_frac_zeros > decimals {
    return format_zero(sign, decimals);
  }

  let mut frac_digits = build_fraction_digits(decimals, leading_frac_zeros, raw_frac);
  let should_round_up = fraction_digit_at(decimals, leading_frac_zeros, raw_frac) >= b'5';
  let mut int_digits: Vec<u8> = int_part.as_bytes().to_vec();
  if should_round_up {
    round_half_up(&mut int_digits, int_part, &mut frac_digits);
  }

  let int_str = String::from_utf8(int_digits).unwrap_or_else(|_| int_part.to_owned());
  if decimals == 0 {
    format!("{sign}{int_str}")
  } else {
    let frac_str = String::from_utf8(frac_digits).unwrap_or_else(|_| "0".repeat(decimals));
    format!("{sign}{int_str}.{frac_str}")
  }
}

fn format_integer_with_zeros(sign: &str, digits: &str, zeros: usize, decimals: usize) -> String {
  let int_str = format!("{digits}{}", "0".repeat(zeros));
  if decimals == 0 {
    format!("{sign}{int_str}")
  } else {
    format!("{sign}{int_str}.{}", "0".repeat(decimals))
  }
}

fn split_fraction_parts(digits: &str, neg_e: usize) -> (&str, usize, &[u8]) {
  if neg_e < digits.len() {
    let split = digits.len() - neg_e;
    (&digits[..split], 0_usize, &digits.as_bytes()[split..])
  } else {
    ("0", neg_e - digits.len(), digits.as_bytes())
  }
}

fn fraction_digit_at(idx: usize, leading_frac_zeros: usize, raw_frac: &[u8]) -> u8 {
  if idx < leading_frac_zeros {
    b'0'
  } else {
    raw_frac.get(idx - leading_frac_zeros).copied().unwrap_or(b'0')
  }
}

fn build_fraction_digits(decimals: usize, leading_frac_zeros: usize, raw_frac: &[u8]) -> Vec<u8> {
  (0..decimals).map(|idx| fraction_digit_at(idx, leading_frac_zeros, raw_frac)).collect()
}

fn round_half_up(int_digits: &mut Vec<u8>, int_part: &str, frac_digits: &mut [u8]) {
  let mut carry = increment_digits(frac_digits);
  if carry {
    carry = increment_digits(int_digits);
  }
  if carry {
    int_digits.clear();
    int_digits.push(b'1');
    int_digits.extend(iter::repeat_n(b'0', int_part.len()));
  }
}

fn increment_digits(digits: &mut [u8]) -> bool {
  for byte in digits.iter_mut().rev() {
    if *byte < b'9' {
      *byte += 1;
      return false;
    }
    *byte = b'0';
  }
  true
}

fn format_pretty_duration(nanos: i64) -> io::Result<String> {
  if nanos == i64::MIN {
    return Err(io::Error::new(io::ErrorKind::InvalidInput, "duration out of range: i64::MIN"));
  }
  let (unit, divisor) = if nanos / 86_400_000_000_000 > 0 {
    ("d", 86_400_000_000_000.0)
  } else if nanos / 3_600_000_000_000 > 0 {
    ("h", 3_600_000_000_000.0)
  } else if nanos / 60_000_000_000 > 0 {
    ("min", 60_000_000_000.0)
  } else if nanos / 1_000_000_000 > 0 {
    ("s", 1_000_000_000.0)
  } else if nanos / 1_000_000 > 0 {
    ("ms", 1_000_000.0)
  } else if nanos / 1_000 > 0 {
    ("\u{03bc}s", 1_000.0)
  } else {
    ("ns", 1.0)
  };
  let value = (nanos as f64) / divisor;
  Ok(format!("{} {unit}", format_g4(value)))
}

fn format_g4(value: f64) -> String {
  if let Some(formatted) = format_non_finite(value) {
    return formatted;
  }
  let sign = if value.is_sign_negative() { "-" } else { "" };
  if value == 0.0 {
    return format!("{sign}0.000");
  }
  let (m, e) = shortest_decimal_ties_to_even(value.abs());
  let digits_str = m.to_string();
  let digits = digits_str.as_bytes();
  let mut exp = e + (digits.len() as i32) - 1;
  let sig = rounded_significant_digits(digits, &mut exp);
  format_g4_digits(sign, sig, exp)
}

fn rounded_significant_digits(digits: &[u8], exp: &mut i32) -> [u8; 4] {
  let mut sig = [b'0'; 4];
  for (idx, slot) in sig.iter_mut().enumerate() {
    if let Some(&digit) = digits.get(idx) {
      *slot = digit;
    }
  }
  let round_up = digits.get(4).is_some_and(|&b| b >= b'5');
  if round_up && increment_digits(&mut sig) {
    *exp += 1;
  }
  if sig == *b"0000" {
    *b"1000"
  } else {
    sig
  }
}

fn format_g4_digits(sign: &str, sig: [u8; 4], exp: i32) -> String {
  let s0 = sig[0] as char;
  let s1 = sig[1] as char;
  let s2 = sig[2] as char;
  let s3 = sig[3] as char;
  if !(-4..4).contains(&exp) {
    return format_g4_exponential(sign, s0, s1, s2, s3, exp);
  }
  format_g4_fixed(sign, s0, s1, s2, s3, exp)
}

fn format_g4_exponential(sign: &str, s0: char, s1: char, s2: char, s3: char, exp: i32) -> String {
  let exp_sign = if exp >= 0 { '+' } else { '-' };
  let exp_abs = exp.unsigned_abs();
  format!("{sign}{s0}.{s1}{s2}{s3}e{exp_sign}{exp_abs:02}")
}

fn format_g4_fixed(sign: &str, s0: char, s1: char, s2: char, s3: char, exp: i32) -> String {
  match exp {
    | -4..=-1 => {
      let leading_zeros = (-exp - 1) as usize;
      format!("{sign}0.{}{s0}{s1}{s2}{s3}", "0".repeat(leading_zeros))
    },
    | 0 => format!("{sign}{s0}.{s1}{s2}{s3}"),
    | 1 => format!("{sign}{s0}{s1}.{s2}{s3}"),
    | 2 => format!("{sign}{s0}{s1}{s2}.{s3}"),
    | _ => format!("{sign}{s0}{s1}{s2}{s3}"),
  }
}

fn percentile_rank(total_count: u64, percentile: f64) -> u64 {
  if total_count == 0 {
    return 0;
  }
  let requested = percentile.next_down().clamp(0.0, 100.0);
  (((requested * (total_count as f64)) / 100.0).ceil().max(1.0)) as u64
}

fn write_timer_snapshot(output: &mut dyn Write, key: &str, snapshot: TimerSnapshot) -> Result<(), InternalReportError> {
  write!(output, "  {key}{NL}").map_err(InternalReportError::Output)?;
  write!(output, "               ops = {}{NL}", snapshot.count).map_err(InternalReportError::Output)?;
  let pretty_elapsed = format_pretty_duration(snapshot.elapsed).map_err(InternalReportError::TimerFormat)?;
  write!(output, "              time = {pretty_elapsed}{NL}").map_err(InternalReportError::Output)?;
  write!(output, "             ops/s = {}{NL}", format_half_up_2dp(snapshot.ops_per_second))
    .map_err(InternalReportError::Output)?;
  let pretty_avg = format_pretty_duration(snapshot.avg_duration_nanos).map_err(InternalReportError::TimerFormat)?;
  write!(output, "               avg = {pretty_avg}{NL}").map_err(InternalReportError::Output)?;
  Ok(())
}

fn write_histogram(
  output: &mut dyn Write,
  key: &str,
  snapshot: &HistogramSnapshot,
  unit: &str,
  verbose: bool,
) -> io::Result<()> {
  write!(output, "  {key}{NL}")?;
  write!(output, "               min = {} {unit}{NL}", snapshot.min)?;
  write!(output, "               max = {} {unit}{NL}", snapshot.max)?;
  write!(output, "              mean = {} {unit}{NL}", format_half_up_2dp(snapshot.mean))?;
  write!(output, "            stddev = {}{NL}", format_half_up_2dp(snapshot.stdev))?;
  let summary_rows: [(&str, f64); 5] = [("75%", 75.0), ("95%", 95.0), ("98%", 98.0), ("99%", 99.0), ("99.9%", 99.9)];
  for (label, percentile) in summary_rows {
    let value = snapshot.value_at_percentile(percentile);
    write!(output, "{label:>17} <= {value} {unit}{NL}")?;
  }
  if verbose {
    write_verbose_distribution(output, snapshot)?;
  }
  Ok(())
}

const TICKS_PER_HALF_DISTANCE: u64 = 5;

fn write_verbose_distribution(output: &mut dyn Write, snapshot: &HistogramSnapshot) -> io::Result<()> {
  let prec = usize::from(snapshot.sigfig.min(5));
  writeln!(output, "       Value     Percentile TotalCount 1/(1-Percentile)")?;
  writeln!(output)?;

  if snapshot.total_count > 0 {
    write_verbose_distribution_rows(output, snapshot, prec)?;
  }

  write_verbose_distribution_footer(output, snapshot, prec)
}

fn write_verbose_distribution_rows(
  output: &mut dyn Write,
  snapshot: &HistogramSnapshot,
  prec: usize,
) -> io::Result<()> {
  let mut percentile_level_to_iterate_to: f64 = 0.0;
  let total_f64 = snapshot.total_count as f64;
  let mut cum_count: u64 = 0;

  'buckets: for bucket in &snapshot.recorded_buckets {
    cum_count = cum_count.saturating_add(bucket.count);
    let current_percentile = (100.0 * (cum_count as f64)) / total_f64;
    while current_percentile >= percentile_level_to_iterate_to {
      if !(0.0..100.0).contains(&percentile_level_to_iterate_to) {
        break 'buckets;
      }
      let percentile = percentile_level_to_iterate_to / 100.0;
      write_verbose_distribution_row(output, bucket.value, percentile, cum_count, prec)?;
      if cum_count >= snapshot.total_count {
        break 'buckets;
      }
      percentile_level_to_iterate_to += percentile_level_step(percentile_level_to_iterate_to);
    }
  }

  write_verbose_distribution_final_row(output, snapshot, prec)
}

fn write_verbose_distribution_row(
  output: &mut dyn Write,
  value: u64,
  percentile: f64,
  cum_count: u64,
  prec: usize,
) -> io::Result<()> {
  let val_str = format_half_up_fixed(value as f64, prec);
  let pct_str = format_half_up_fixed(percentile, 12);
  let inv_str = format_half_up_fixed(1.0 / (1.0 - percentile), 2);
  writeln!(output, "{val_str:>12} {pct_str:>14} {cum_count:>10} {inv_str:>14}")
}

fn percentile_level_step(percentile_level: f64) -> f64 {
  let percentile_reporting_ticks =
    (TICKS_PER_HALF_DISTANCE as f64) * 2.0_f64.powi((((100.0 / (100.0 - percentile_level)).log2().floor()) as i32) + 1);
  100.0 / percentile_reporting_ticks
}

fn write_verbose_distribution_final_row(
  output: &mut dyn Write,
  snapshot: &HistogramSnapshot,
  prec: usize,
) -> io::Result<()> {
  let max_str = format_half_up_fixed(snapshot.max as f64, prec);
  let one_str = format_half_up_fixed(1.0, 12);
  let total = snapshot.total_count;
  writeln!(output, "{max_str:>12} {one_str:>14} {total:>10}")
}

fn write_verbose_distribution_footer(
  output: &mut dyn Write,
  snapshot: &HistogramSnapshot,
  prec: usize,
) -> io::Result<()> {
  let mean = if snapshot.total_count == 0 { 0.0 } else { snapshot.mean };
  let stdev = if snapshot.total_count == 0 { 0.0 } else { snapshot.stdev };
  let max = snapshot.max as f64;
  let mean_str = format_half_up_fixed(mean, prec);
  let stdev_str = format_half_up_fixed(stdev, prec);
  let max_str = format_half_up_fixed(max, prec);
  writeln!(output, "#[Mean    = {mean_str:>12}, StdDeviation   = {stdev_str:>12}]")?;
  writeln!(output, "#[Max     = {max_str:>12}, Total count    = {:>12}]", snapshot.total_count)?;
  writeln!(output, "#[Buckets = {:>12}, SubBuckets     = {:>12}]", snapshot.bucket_count, snapshot.sub_bucket_count)?;
  Ok(())
}
