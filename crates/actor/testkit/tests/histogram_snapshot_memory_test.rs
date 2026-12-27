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

//! Checks that reporting sparse histograms makes no large allocations.

// Regression tests for #366: reporting sparse high-precision histograms must
// not clone the full `counts` array (~11 MiB per histogram for
// highest_trackable_value = 100_000_000, sigfig = 5).

use core::alloc::{GlobalAlloc, Layout};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;

use std::alloc::System;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use fraktor_testkit::metrics_kit::{
  ConsoleReporterSettings, MetricKey, MetricsError, MetricsKit, MetricsKitSettings, MetricsReporterKind,
};

/// Single allocation threshold (8 MiB): a `counts` array clone for
/// `highest_trackable_value = 100_000_000`, `sigfig = 5` is ~11 MiB.
const LARGE_ALLOC_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;

const HIGHEST_TRACKABLE_VALUE: i64 = 100_000_000;
const SIGFIG: u8 = 5;

const NL: &str = if cfg!(windows) { "\r\n" } else { "\n" };
const HISTOGRAM_BANNER: &str = "-- HdrHistogram ----------------------------------------------------------------";

static COUNTING_ENABLED: AtomicBool = AtomicBool::new(false);
static LARGE_ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_TEST_LOCK: Mutex<()> = Mutex::new(());

struct CountingAllocator;

impl CountingAllocator {
  fn record_if_large(size: usize) {
    if size >= LARGE_ALLOC_THRESHOLD_BYTES && COUNTING_ENABLED.load(Ordering::Acquire) {
      LARGE_ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
    }
  }
}

// SAFETY: Every method delegates directly to `std::alloc::System` with the
// original arguments, adding only lock-free atomic counter updates.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    Self::record_if_large(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions for `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    Self::record_if_large(layout.size());
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    Self::record_if_large(new_size);
    // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions for `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions for `System`.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: CountingAllocator = CountingAllocator;

struct CountingGuard;

impl CountingGuard {
  fn start() -> Self {
    LARGE_ALLOC_COUNT.store(0, Ordering::SeqCst);
    COUNTING_ENABLED.store(true, Ordering::Release);
    Self
  }

  fn finish(self) -> usize {
    drop(self);
    LARGE_ALLOC_COUNT.load(Ordering::SeqCst)
  }
}

impl Drop for CountingGuard {
  fn drop(&mut self) {
    COUNTING_ENABLED.store(false, Ordering::Release);
  }
}

struct SharedBuffer {
  inner: Arc<Mutex<Vec<u8>>>,
}

impl Write for SharedBuffer {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    let mut guard = self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.extend_from_slice(buf);
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

fn ok<T>(result: Result<T, MetricsError>) -> T {
  result.unwrap_or_else(|error| panic!("unexpected metrics error: {error}"))
}

fn text(lines: &[&str]) -> String {
  lines.iter().map(|line| format!("{line}{NL}")).collect()
}

fn distribution(lines: &[&str]) -> String {
  lines.iter().map(|line| format!("{line}\n")).collect()
}

fn make_kit(verbose: bool) -> (MetricsKit, Arc<Mutex<Vec<u8>>>) {
  let buffer = Arc::new(Mutex::new(Vec::new()));
  let settings = MetricsKitSettings {
    reporters: vec![MetricsReporterKind::Console],
    console: ConsoleReporterSettings { scheduled_report_interval: Duration::ZERO, verbose },
  };
  let kit = MetricsKit::with_output(settings, Box::new(SharedBuffer { inner: Arc::clone(&buffer) }));
  (kit, buffer)
}

fn take_output(buffer: &Arc<Mutex<Vec<u8>>>) -> String {
  let guard = buffer.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  String::from_utf8(guard.clone()).expect("metrics report is valid UTF-8")
}

#[test]
fn empty_sparse_histogram_report_makes_no_large_allocations_and_renders_verbose_output() {
  let _lock = ALLOC_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let (kit, buffer) = make_kit(true);
  let root = MetricKey::from_string("metrics-kit");

  let _histogram = ok(kit.hdr_histogram(&root.child("empty"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));

  let guard = CountingGuard::start();
  let result = kit.report_metrics();
  let large_allocs = guard.finish();

  assert!(result.is_ok(), "report_metrics failed: {result:?}");
  let output = take_output(&buffer);
  let expected = text(&[
    HISTOGRAM_BANNER,
    "  metrics-kit.empty.hdr-histogram",
    "               min = 0 ns",
    "               max = 0 ns",
    "              mean = 0.00 ns",
    "            stddev = 0.00",
    "              75% <= 0 ns",
    "              95% <= 0 ns",
    "              98% <= 0 ns",
    "              99% <= 0 ns",
    "            99.9% <= 0 ns",
  ]) + &distribution(&[
    "       Value     Percentile TotalCount 1/(1-Percentile)",
    "",
    "#[Mean    =      0.00000, StdDeviation   =      0.00000]",
    "#[Max     =      0.00000, Total count    =            0]",
    "#[Buckets =           10, SubBuckets     =       262144]",
  ]) + &text(&["", ""]);
  assert_eq!(output, expected);
  assert_eq!(
    large_allocs, 0,
    "expected 0 allocations >= {LARGE_ALLOC_THRESHOLD_BYTES} bytes during report_metrics() for empty histogram"
  );
}

#[test]
fn two_value_sparse_histogram_report_makes_no_large_allocations_and_renders_verbose_output() {
  let _lock = ALLOC_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let (kit, buffer) = make_kit(true);
  let root = MetricKey::from_string("metrics-kit");

  let histogram = ok(kit.hdr_histogram(&root.child("sparse"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));
  ok(histogram.update(10));
  ok(histogram.update(50));

  let guard = CountingGuard::start();
  let result = kit.report_metrics();
  let large_allocs = guard.finish();

  assert!(result.is_ok(), "report_metrics failed: {result:?}");
  let output = take_output(&buffer);
  let expected_summary = text(&[
    HISTOGRAM_BANNER,
    "  metrics-kit.sparse.hdr-histogram",
    "               min = 10 ns",
    "               max = 50 ns",
    "              mean = 30.00 ns",
    "            stddev = 20.00",
    "              75% <= 50 ns",
    "              95% <= 50 ns",
    "              98% <= 50 ns",
    "              99% <= 50 ns",
    "            99.9% <= 50 ns",
  ]);
  assert!(
    output.starts_with(&expected_summary),
    "summary mismatch:\nactual:\n{output}\nexpected prefix:\n{expected_summary}"
  );
  assert!(output.contains("       Value     Percentile TotalCount 1/(1-Percentile)\n"));
  assert!(output.contains("#[Mean    =     30.00000, StdDeviation   =     20.00000]\n"));
  assert!(output.contains("#[Max     =     50.00000, Total count    =            2]\n"));
  assert!(output.contains("#[Buckets =           10, SubBuckets     =       262144]\n"));
  assert_eq!(
    large_allocs, 0,
    "expected 0 allocations >= {LARGE_ALLOC_THRESHOLD_BYTES} bytes during report_metrics() for 2-value sparse histogram"
  );
}

#[test]
fn multiple_sparse_histograms_report_makes_no_large_allocations() {
  let _lock = ALLOC_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let (kit, buffer) = make_kit(false);
  let root = MetricKey::from_string("metrics-kit");

  let _h0 = ok(kit.hdr_histogram(&root.child("h0"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));

  let h1 = ok(kit.hdr_histogram(&root.child("h1"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));
  ok(h1.update(10));
  ok(h1.update(50));

  let h2 = ok(kit.hdr_histogram(&root.child("h2"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));
  ok(h2.update(1));
  ok(h2.update(1_000));
  ok(h2.update(50_000_000));

  let h3 = ok(kit.hdr_histogram(&root.child("h3"), HIGHEST_TRACKABLE_VALUE, SIGFIG, "ns"));
  ok(h3.update(HIGHEST_TRACKABLE_VALUE));

  let guard = CountingGuard::start();
  let result = kit.report_metrics();
  let large_allocs = guard.finish();

  assert!(result.is_ok(), "report_metrics failed: {result:?}");
  let output = take_output(&buffer);
  for name in ["h0", "h1", "h2", "h3"] {
    let key = format!("  metrics-kit.{name}.hdr-histogram");
    assert!(output.contains(&key), "missing histogram section for {key}:\n{output}");
  }
  assert_eq!(
    large_allocs, 0,
    "expected 0 allocations >= {LARGE_ALLOC_THRESHOLD_BYTES} bytes during report_metrics() for 4 sparse histograms"
  );
}
