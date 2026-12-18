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

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use super::FileDescriptorReads;
use crate::metrics_kit::{
  file_descriptor::{FileDescriptorMetricSet, FileDescriptorValue},
  ConsoleReporter, Metric, MetricKey, MetricsKit, MetricsKitSettings,
};

use std::error;
use std::thread_local;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Getter {
  Open,
  Max,
}

type Reading = (Getter, io::Result<u64>);

thread_local! {
  static READINGS: RefCell<Option<VecDeque<Reading>>> = const { RefCell::new(None) };
}

impl FileDescriptorReads {
  const fn new(open: fn() -> io::Result<u64>, max: fn() -> io::Result<u64>) -> Self {
    Self {
      open,
      max,
      #[cfg(not(unix))]
      is_os: false,
    }
  }
}

const SCRIPTED_READS: FileDescriptorReads = FileDescriptorReads::new(|| read(Getter::Open), || read(Getter::Max));

fn read(getter: Getter) -> io::Result<u64> {
  READINGS.with_borrow_mut(|readings| {
    let (expected, reading) =
      readings.as_mut().expect("active read script").pop_front().expect("unexpected descriptor read");
    assert_eq!(getter, expected, "descriptor getter order");
    reading
  })
}

fn with_readings<T>(readings: impl IntoIterator<Item = Reading>, run: impl FnOnce() -> T) -> T {
  struct Reset;
  impl Drop for Reset {
    fn drop(&mut self) {
      READINGS.with_borrow_mut(|slot| *slot = None);
    }
  }
  READINGS.with_borrow_mut(|slot| {
    assert!(slot.is_none(), "read scripts must not be nested");
    *slot = Some(readings.into_iter().collect());
  });
  let _reset = Reset;
  let result = run();
  READINGS
    .with_borrow(|slot| assert!(slot.as_ref().expect("active read script").is_empty(), "missing descriptor read"));
  result
}

#[cfg(windows)]
const LINE_ENDING: &str = "\r\n";
#[cfg(not(windows))]
const LINE_ENDING: &str = "\n";

const OPEN: u64 = (1 << 53) + 1;
const MAX: u64 = (1 << 63) - 1;
const MAX_KEY: &str = "fixed.file-descriptors.file-descriptors-max";
const OPEN_KEY: &str = "fixed.file-descriptors.file-descriptors-open";
const MAX_BANNER: &str = "-- FileDescriptorMetricSet$$anon$2 ---------------------------------------------";
const RATIO_BANNER: &str = "-- FileDescriptorRatioGauge ----------------------------------------------------";
const SAME_MESSAGE: &str = "descriptor report fault";

#[derive(Debug)]
struct OriginalError<const SOURCE: u8>(u16);

impl<const SOURCE: u8> fmt::Display for OriginalError<SOURCE> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(SAME_MESSAGE)
  }
}

impl<const SOURCE: u8> error::Error for OriginalError<SOURCE> {}

fn fault<const SOURCE: u8>(id: u16) -> io::Error {
  io::Error::new(io::ErrorKind::Unsupported, OriginalError::<SOURCE>(id))
}

fn assert_original<const SOURCE: u8>(error: io::Error, id: u16) {
  assert_eq!(error.kind(), io::ErrorKind::Unsupported);
  assert_eq!(error.to_string(), SAME_MESSAGE);
  let original = error.get_ref().and_then(|inner| inner.downcast_ref::<OriginalError<SOURCE>>());
  assert_eq!(original.map(|value| value.0), Some(id));
}

#[derive(Clone, Copy)]
enum WriterFault {
  WriteAt(usize),
  Flush,
}

#[derive(Default)]
struct Capture {
  bytes: Vec<u8>,
  flushes: usize,
}

#[derive(Clone, Default)]
struct Output {
  captured: Arc<Mutex<Capture>>,
  fault: Option<WriterFault>,
}

impl Output {
  fn assert_bytes(&self, bytes: &[u8], flushes: usize) {
    let captured = self.captured.lock().expect("capture");
    assert_eq!(captured.bytes, bytes, "output: {}", String::from_utf8_lossy(&captured.bytes));
    assert_eq!(captured.flushes, flushes);
  }
}

impl Write for Output {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    let mut captured = self.captured.lock().expect("capture");
    let count = match self.fault {
      | Some(WriterFault::WriteAt(offset)) => {
        let remaining = offset - captured.bytes.len();
        if remaining == 0 {
          return Err(fault::<1>(21));
        }
        remaining.min(bytes.len())
      },
      | _ => bytes.len(),
    };
    captured.bytes.extend_from_slice(&bytes[..count]);
    Ok(count)
  }

  fn flush(&mut self) -> io::Result<()> {
    self.captured.lock().expect("capture").flushes += 1;
    if matches!(self.fault, Some(WriterFault::Flush)) {
      return Err(fault::<2>(31));
    }
    Ok(())
  }
}

fn kit_with_fds(settings: MetricsKitSettings, output: Output) -> MetricsKit {
  let kit = MetricsKit::with_output(settings, Box::new(output));
  kit
    .register_file_descriptor_gauges(
      &MetricKey::from_string("fixed"),
      FileDescriptorMetricSet::gauges_from(SCRIPTED_READS),
    )
    .expect("register descriptors");
  kit
}

#[test]
fn public_gauge_paths_and_direct_report_preserve_both_large_integers() {
  let [(open_name, open), (max_name, max), _] = FileDescriptorMetricSet::gauges_from(SCRIPTED_READS);
  assert_eq!((open_name, max_name), ("file-descriptors.open", "file-descriptors.max"));
  with_readings([(Getter::Open, Ok(OPEN)), (Getter::Max, Ok(MAX))], || {
    assert_eq!(open.value().expect("open"), FileDescriptorValue::Open(9_007_199_254_740_993));
    assert_eq!(max.value().expect("max"), FileDescriptorValue::Max(9_223_372_036_854_775_807));
  });

  let kit = kit_with_fds(MetricsKitSettings::default(), Output::default());
  let mut metrics = kit.registered_metrics();
  let (Metric::FileDescriptorGauge(open), Metric::FileDescriptorGauge(max)) = (&metrics[OPEN_KEY], &metrics[MAX_KEY])
  else {
    panic!("expected registered descriptor gauges");
  };
  with_readings([(Getter::Open, Ok(OPEN)), (Getter::Max, Ok(MAX))], || {
    assert_eq!(open.value().expect("registered open"), FileDescriptorValue::Open(9_007_199_254_740_993));
    assert_eq!(max.value().expect("registered max"), FileDescriptorValue::Max(9_223_372_036_854_775_807));
  });
  metrics.retain(|key, _| key == OPEN_KEY || key == MAX_KEY);
  let mut output = Output::default();
  with_readings([(Getter::Max, Ok(MAX)), (Getter::Open, Ok(OPEN))], || {
    ConsoleReporter::new(false).report(&metrics, &mut output).expect("report exact integers");
  });
  let expected = format!(
    "{MAX_BANNER}{LINE_ENDING}  {MAX_KEY}{LINE_ENDING}             value = 9223372036854775807{LINE_ENDING}  {OPEN_KEY}{LINE_ENDING}             value = 9007199254740993{LINE_ENDING}{LINE_ENDING}{LINE_ENDING}"
  );
  output.assert_bytes(expected.as_bytes(), 1);
}

#[test]
fn zero_limit_is_an_integer_and_yields_a_successful_nan_ratio() {
  let [_, (_, max), (_, ratio)] = FileDescriptorMetricSet::gauges_from(SCRIPTED_READS);
  with_readings([(Getter::Max, Ok(0))], || {
    assert_eq!(max.value().expect("max limit"), FileDescriptorValue::Max(0));
  });
  with_readings([(Getter::Open, Ok(42)), (Getter::Max, Ok(1024))], || {
    assert_eq!(ratio.value().expect("finite ratio"), FileDescriptorValue::Ratio(0.041015625));
  });
  with_readings([(Getter::Open, Ok(42)), (Getter::Max, Ok(0))], || {
    assert!(matches!(ratio.value(), Ok(FileDescriptorValue::Ratio(value)) if value.is_nan()));
  });
  let metrics = BTreeMap::from([("ratio".to_owned(), Metric::FileDescriptorGauge(ratio))]);
  let mut output = Output::default();
  with_readings([(Getter::Open, Ok(42)), (Getter::Max, Ok(0))], || {
    ConsoleReporter::new(false).report(&metrics, &mut output).expect("report the NaN ratio");
  });
  output.assert_bytes(
    format!(
      "{RATIO_BANNER}{LINE_ENDING}  ratio{LINE_ENDING}             value = NaN{LINE_ENDING}{LINE_ENDING}{LINE_ENDING}"
    )
    .as_bytes(),
    1,
  );
}

#[test]
fn ratio_reads_open_then_max_and_stops_at_the_first_failed_getter() {
  let [(_, open), (_, max), (_, ratio)] = FileDescriptorMetricSet::gauges_from(SCRIPTED_READS);
  let metrics = BTreeMap::from([("ratio".to_owned(), Metric::FileDescriptorGauge(ratio.clone()))]);
  for (failed, gauge, id) in [(Getter::Open, open, 11), (Getter::Max, max, 12)] {
    let script = || match failed {
      | Getter::Open => VecDeque::from([(Getter::Open, Err(fault::<0>(id)))]),
      | Getter::Max => VecDeque::from([(Getter::Open, Ok(42)), (Getter::Max, Err(fault::<0>(id)))]),
    };
    let error = with_readings([(failed, Err(fault::<0>(id)))], || gauge.value()).expect_err("the getter failed");
    assert_original::<0>(error, id);
    let error = with_readings(script(), || ratio.value()).expect_err("the ratio needs both getters");
    assert_original::<0>(error, id);

    let mut output = Output::default();
    let error = with_readings(script(), || ConsoleReporter::new(false).report(&metrics, &mut output))
      .expect_err("the ratio report needs both getters");
    assert_original::<0>(error, id);
    output.assert_bytes(format!("{RATIO_BANNER}{LINE_ENDING}  ratio{LINE_ENDING}").as_bytes(), 0);
  }
}

fn report_readings(fail_max: bool) -> [Reading; 4] {
  [
    (Getter::Max, if fail_max { Err(fault::<0>(11)) } else { Ok(1024) }),
    (Getter::Open, Ok(42)),
    (Getter::Open, Ok(42)),
    (Getter::Max, Ok(1024)),
  ]
}

#[test]
fn direct_and_manual_reports_distinguish_identical_gauge_write_and_flush_errors() {
  let key_line = format!("{MAX_BANNER}{LINE_ENDING}  {MAX_KEY}{LINE_ENDING}");
  let before_newline = &key_line.as_bytes()[..key_line.len() - LINE_ENDING.len()];
  let reporter = ConsoleReporter::new(false);
  let kit = kit_with_fds(MetricsKitSettings::default(), Output::default());
  let mut complete = Vec::new();
  with_readings(report_readings(false), || reporter.report(&kit.registered_metrics(), &mut complete))
    .expect("get complete report");
  let expected_tail = format!("             value = 0.041015625{LINE_ENDING}{LINE_ENDING}{LINE_ENDING}");
  assert!(complete.ends_with(expected_tail.as_bytes()));

  for (fail_max, writer_fault, bytes, flushes) in [
    (true, None, key_line.as_bytes(), 0),
    (false, Some(WriterFault::WriteAt(before_newline.len())), before_newline, 0),
    (false, Some(WriterFault::Flush), complete.as_slice(), 1),
    (true, Some(WriterFault::WriteAt(before_newline.len())), before_newline, 0),
  ] {
    let mut direct = Output { fault: writer_fault, ..Output::default() };
    let error = with_readings(report_readings(fail_max), || reporter.report(&kit.registered_metrics(), &mut direct))
      .expect_err("the direct report returns its first failure");
    match writer_fault {
      | Some(WriterFault::WriteAt(_)) => assert_original::<1>(error, 21),
      | Some(WriterFault::Flush) => assert_original::<2>(error, 31),
      | None => assert_original::<0>(error, 11),
    }
    direct.assert_bytes(bytes, flushes);

    let output = Output { fault: writer_fault, ..Output::default() };
    let kit = kit_with_fds(MetricsKitSettings::default(), output.clone());
    let result = with_readings(report_readings(fail_max), || kit.report_metrics());
    if writer_fault.is_none() {
      assert_original::<0>(result.expect_err("manual reporting propagates the gauge error"), 11);
    } else {
      result.expect("manual reporting suppresses write and flush failures");
    }
    output.assert_bytes(bytes, flushes);
    assert_eq!(kit.registered_metrics().len(), 3);
  }
}

#[test]
fn manual_report_without_reporters_skips_every_descriptor_getter() {
  let settings = MetricsKitSettings { reporters: Vec::new(), ..MetricsKitSettings::default() };
  let output = Output::default();
  let kit = kit_with_fds(settings, output.clone());
  with_readings([], || kit.report_metrics()).expect("no reporters");
  output.assert_bytes(b"", 0);
  assert_eq!(kit.registered_metrics().len(), 3);
}
