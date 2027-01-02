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

use super::MetricsKit;

use core::mem;
use core::time::Duration;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use fraktor_actor_kernel::kernel::UserValue;

use super::console_reporter::KitReportOutcome;
use super::{
  file_descriptor::FileDescriptorMetricSet, AveragingGauge, ConsoleReporter, FileDescriptorGauge, HdrHistogram,
  KnownOpsInTimespanTimer, Metric, MetricKey, MetricsError, MetricsKitSettings, MetricsReporterKind,
};

pub(super) enum ReporterThreadState {
  Running(JoinHandle<()>),
  Joining,
  Finished,
}

struct InFlightLookup {
  id: u64,
  snapshot: BTreeMap<String, Metric>,
}

struct MetricsRegistryState {
  metrics: BTreeMap<String, Metric>,
  in_flight: Vec<InFlightLookup>,
  next_in_flight_id: u64,
}

impl MetricsRegistryState {
  fn new() -> Self {
    Self { metrics: BTreeMap::new(), in_flight: Vec::new(), next_in_flight_id: 0 }
  }
}

pub(super) struct MetricsKitShared {
  console_enabled: bool,
  verbose: bool,
  registry: Mutex<MetricsRegistryState>,
  output: Mutex<Box<dyn Write + Send>>,
  stop_flag: Mutex<bool>,
  stop_condvar: Condvar,
  pub(super) reporter_thread: Mutex<ReporterThreadState>,
  join_condvar: Condvar,
}

impl MetricsKitShared {
  fn report_snapshot_outcome(&self, snapshot: &BTreeMap<String, Metric>) -> KitReportOutcome {
    if !self.console_enabled {
      return KitReportOutcome::Ok;
    }
    let reporter = ConsoleReporter::new(self.verbose);
    let mut output = self.output.lock().expect("metrics output mutex poisoned");
    reporter.report_with_probe(snapshot, &mut *output)
  }

  fn report_current_metrics(&self) -> io::Result<()> {
    if !self.console_enabled {
      return Ok(());
    }
    let snapshot = self.registry.lock().unwrap_or_else(|e| e.into_inner()).metrics.clone();
    match self.report_snapshot_outcome(&snapshot) {
      | KitReportOutcome::Ok | KitReportOutcome::WriterError { .. } | KitReportOutcome::TimerFormatError => Ok(()),
      | KitReportOutcome::GaugeReadError(err) => Err(err),
    }
  }
}

struct InFlightLookupGuard<'a> {
  shared: &'a MetricsKitShared,
  id: u64,
  active: bool,
}

impl Drop for InFlightLookupGuard<'_> {
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    state.in_flight.retain(|entry| entry.id != self.id);
  }
}

struct TimerStopGuard {
  timer: KnownOpsInTimespanTimer,
}

impl Drop for TimerStopGuard {
  fn drop(&mut self) {
    self.timer.stop();
  }
}

impl MetricsKit {
  /// Creates a new [`MetricsKit`] writing reports to standard output.
  pub fn new(settings: MetricsKitSettings) -> Self {
    Self::with_output(settings, Box::new(io::stdout()))
  }

  /// Creates a new [`MetricsKit`] writing reports to the supplied `output`.
  pub fn with_output(settings: MetricsKitSettings, output: Box<dyn Write + Send>) -> Self {
    let console_enabled = settings.reporters.iter().any(|kind| matches!(kind, MetricsReporterKind::Console));
    let interval = settings.console.scheduled_report_interval;
    let verbose = settings.console.verbose;

    let shared = Arc::new(MetricsKitShared {
      console_enabled,
      verbose,
      registry: Mutex::new(MetricsRegistryState::new()),
      output: Mutex::new(output),
      stop_flag: Mutex::new(false),
      stop_condvar: Condvar::new(),
      reporter_thread: Mutex::new(ReporterThreadState::Finished),
      join_condvar: Condvar::new(),
    });

    if console_enabled && interval > Duration::ZERO {
      let thread_shared = Arc::clone(&shared);
      let handle = thread::spawn(move || {
        run_scheduled_reporter(&thread_shared, interval);
      });
      let mut state = shared.reporter_thread.lock().unwrap_or_else(|e| e.into_inner());
      *state = ReporterThreadState::Running(handle);
    }

    Self { shared }
  }

  /// Returns a snapshot of all currently registered metrics.
  pub fn registered_metrics(&self) -> BTreeMap<String, Metric> {
    self.shared.registry.lock().unwrap_or_else(|e| e.into_inner()).metrics.clone()
  }

  /// Returns the [`AveragingGauge`] registered under `key`, creating one if absent.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::KindConflict`] when `key` is registered with another
  /// kind of metric.
  pub fn average_gauge(&self, key: &MetricKey) -> Result<AveragingGauge, MetricsError> {
    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = state.metrics.get(key.as_str()) {
      return match existing {
        | Metric::AveragingGauge(gauge) => Ok(gauge.clone()),
        | other => Err(MetricsError::KindConflict {
          key: key.as_str().to_owned(),
          existing: metric_kind_name(other),
          requested: "AveragingGauge",
        }),
      };
    }

    for entry in state.in_flight.iter().rev() {
      if let Some(existing) = entry.snapshot.get(key.as_str()) {
        return match existing {
          | Metric::AveragingGauge(gauge) => Ok(gauge.clone()),
          | _ => break,
        };
      }
    }

    let gauge = AveragingGauge::new();
    state.metrics.insert(key.as_str().to_owned(), Metric::AveragingGauge(gauge.clone()));
    Ok(gauge)
  }

  /// Executes `run` while timing `ops` operations under `key`.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::KindConflict`] when `key` is registered with another
  /// kind of metric. `run` is not executed in that case.
  pub fn timed_with_known_ops<T>(&self, key: &MetricKey, ops: i64, run: impl FnOnce() -> T) -> Result<T, MetricsError> {
    let run = UserValue::new(run);
    let timer = {
      let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
      if let Some(existing) = state.metrics.get(key.as_str()) {
        match existing {
          | Metric::KnownOpsInTimespanTimer(existing_timer) => existing_timer.clone(),
          | other => {
            return Err(MetricsError::KindConflict {
              key: key.as_str().to_owned(),
              existing: metric_kind_name(other),
              requested: "KnownOpsInTimespanTimer",
            });
          },
        }
      } else {
        let new_timer = KnownOpsInTimespanTimer::new(ops);
        state.metrics.insert(key.as_str().to_owned(), Metric::KnownOpsInTimespanTimer(new_timer.clone()));
        new_timer
      }
    };

    let guard = TimerStopGuard { timer };
    let result = run.into_inner()();
    drop(guard);
    Ok(result)
  }

  /// Returns the [`HdrHistogram`] registered under `key.child("hdr-histogram")`, creating one if absent.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::InvalidArgument`] when the histogram does not exist
  /// yet or the key holds another kind of metric, and `highest_trackable_value`
  /// is less than 2 or `number_of_significant_value_digits` is greater than 5.
  /// With valid arguments, returns [`MetricsError::KindConflict`] when the key
  /// holds another kind of metric.
  pub fn hdr_histogram(
    &self,
    key: &MetricKey,
    highest_trackable_value: i64,
    number_of_significant_value_digits: u8,
    unit: &str,
  ) -> Result<HdrHistogram, MetricsError> {
    let full_key = key.child("hdr-histogram");
    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = state.metrics.get(full_key.as_str()) {
      return match existing {
        | Metric::HdrHistogram(histogram) => Ok(histogram.clone()),
        | other => {
          let existing_kind = metric_kind_name(other);
          let _validated = HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?;
          Err(MetricsError::KindConflict {
            key: full_key.as_str().to_owned(),
            existing: existing_kind,
            requested: "HdrHistogram",
          })
        },
      };
    }
    let histogram = HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?;
    state.metrics.insert(full_key.as_str().to_owned(), Metric::HdrHistogram(histogram.clone()));
    Ok(histogram)
  }

  /// Registers the OS-backed file descriptor gauges under `key.child("file-descriptors")`.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::InvalidArgument`] when a metric is already
  /// registered under the key of one of the gauges. The gauges registered before
  /// that one stay registered.
  pub fn measure_file_descriptors(&self, key: &MetricKey) -> Result<(), MetricsError> {
    self.register_file_descriptor_gauges(key, FileDescriptorMetricSet::new().gauges())
  }

  pub(super) fn register_file_descriptor_gauges(
    &self,
    prefix: &MetricKey,
    gauges: [(&'static str, FileDescriptorGauge); 3],
  ) -> Result<(), MetricsError> {
    let fd_prefix = prefix.child("file-descriptors");
    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    for (suffix, gauge) in gauges {
      let leaf = match suffix.strip_prefix("file-descriptors.").unwrap_or(suffix) {
        | "open" => "file-descriptors-open",
        | "max" => "file-descriptors-max",
        | "ratio" => "file-descriptors-ratio",
        | other => other,
      };
      let full_key = fd_prefix.child(leaf).as_str().to_owned();
      if state.metrics.contains_key(&full_key) {
        return Err(MetricsError::InvalidArgument { reason: format!("A metric named {full_key} already exists") });
      }
      state.metrics.insert(full_key, Metric::FileDescriptorGauge(gauge));
    }
    Ok(())
  }

  /// Reports all currently registered metrics to the configured console reporter.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of a file descriptor gauge that cannot be read.
  /// Failures to write the report or to format a timer are not returned.
  pub fn report_metrics(&self) -> io::Result<()> {
    self.shared.report_current_metrics()
  }

  /// Reports all currently registered metrics and clears the registry.
  pub fn report_and_clear_metrics(&self) {
    if !self.shared.console_enabled {
      self.clear_metrics();
      return;
    }

    let (id, snapshot) = {
      let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
      let snapshot = mem::take(&mut state.metrics);
      let id = state.next_in_flight_id;
      state.next_in_flight_id = state.next_in_flight_id.wrapping_add(1);
      state.in_flight.push(InFlightLookup { id, snapshot: snapshot.clone() });
      (id, snapshot)
    };

    let mut lookup_guard = InFlightLookupGuard { shared: &self.shared, id, active: true };
    let outcome = self.shared.report_snapshot_outcome(&snapshot);
    lookup_guard.active = false;

    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    match outcome {
      | KitReportOutcome::Ok | KitReportOutcome::WriterError { has_metric_error: false } => {
        state.metrics.clear();
        state.in_flight.clear();
      },
      | KitReportOutcome::WriterError { has_metric_error: true }
      | KitReportOutcome::GaugeReadError(_)
      | KitReportOutcome::TimerFormatError => {
        for (k, v) in snapshot {
          state.metrics.entry(k).or_insert(v);
        }
        state.in_flight.retain(|entry| entry.id != id);
      },
    }
  }

  /// Removes all registered metrics from the registry and invalidates active in-flight lookups.
  pub fn clear_metrics(&self) {
    let mut state = self.shared.registry.lock().unwrap_or_else(|e| e.into_inner());
    state.metrics.clear();
    state.in_flight.clear();
  }

  /// Stops the scheduled reporter thread if running and waits until its final report completes.
  pub fn shutdown_metrics(&self) {
    {
      let mut stop = self.shared.stop_flag.lock().unwrap_or_else(|e| e.into_inner());
      *stop = true;
    }
    self.shared.stop_condvar.notify_all();

    let handle_to_join = {
      let mut state = self.shared.reporter_thread.lock().unwrap_or_else(|e| e.into_inner());
      loop {
        match mem::replace(&mut *state, ReporterThreadState::Finished) {
          | ReporterThreadState::Running(handle) => {
            *state = ReporterThreadState::Joining;
            break Some(handle);
          },
          | ReporterThreadState::Joining => {
            *state = ReporterThreadState::Joining;
            state = self.shared.join_condvar.wait(state).unwrap_or_else(|e| e.into_inner());
          },
          | ReporterThreadState::Finished => {
            break None;
          },
        }
      }
    };

    if let Some(handle) = handle_to_join {
      match handle.join() {
        | Ok(()) | Err(_) => {},
      }
      let mut state = self.shared.reporter_thread.lock().unwrap_or_else(|e| e.into_inner());
      *state = ReporterThreadState::Finished;
      self.shared.join_condvar.notify_all();
    }
  }
}

impl Drop for MetricsKit {
  fn drop(&mut self) {
    self.shutdown_metrics();
  }
}

fn run_scheduled_reporter(shared: &MetricsKitShared, interval: Duration) {
  loop {
    let stopped = {
      let guard = shared.stop_flag.lock().unwrap_or_else(|e| e.into_inner());
      let (guard, _wait_result) =
        shared.stop_condvar.wait_timeout_while(guard, interval, |stop| !*stop).unwrap_or_else(|e| e.into_inner());
      *guard
    };

    match shared.report_current_metrics() {
      | Ok(()) | Err(_) => {},
    }

    if stopped {
      break;
    }
  }
}

fn metric_kind_name(metric: &Metric) -> &'static str {
  match metric {
    | Metric::AveragingGauge(_) => "AveragingGauge",
    | Metric::HdrHistogram(_) => "HdrHistogram",
    | Metric::KnownOpsInTimespanTimer(_) => "KnownOpsInTimespanTimer",
    | Metric::FileDescriptorGauge(_) => "FileDescriptorGauge",
  }
}
