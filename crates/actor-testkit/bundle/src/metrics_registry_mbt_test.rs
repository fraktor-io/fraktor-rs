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

//! Replays the registry operations of `specs/interface/metrics_registry_contract.qnt`.
//!
//! ReportAndClear looks up a gauge from the real writer's first write.
//! WriteFailure and FlushFailure inject one I/O error. After each operation
//! the driver reads the real registry, the two handles observed in the
//! callback, and the keys printed by a plain report.

use std::{
  collections::{BTreeMap, BTreeSet},
  io::{self, Write},
  sync::{Arc, Weak},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as RunnerConfig, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::{
  metrics_kit::{
    averaging_gauge::AveragingGauge, metric::Metric, metric_key::MetricKey, metrics_kit_settings::MetricsKitSettings,
    MetricsKit,
  },
  tests::{assert_rejects_mutants, pick, MbtMutant},
};

use std::str;
const SPEC: &str = "specs/interface/metrics_registry_contract.qnt";
const SEED: &str = "0x899";
const CALLBACK_SAMPLE: i64 = 33;
const NO_HANDLE: i64 = -1;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct RegistryState {
  registered: BTreeMap<String, i64>,
  during_report: (i64, i64),
  printed: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutputCall {
  Write,
  Flush,
}

struct Lookup {
  key: MetricKey,
  original: Option<AveragingGauge>,
}

#[derive(Default)]
struct OutputState {
  lookup: Option<Lookup>,
  readings: Option<(i64, i64)>,
  failure: Option<OutputCall>,
  bytes: Vec<u8>,
}

impl OutputState {
  fn fail_if_requested(&mut self, call: OutputCall) -> io::Result<()> {
    if self.failure == Some(call) {
      self.failure = None;
      return Err(io::Error::other(format!("injected {call:?} failure")));
    }
    Ok(())
  }
}

struct ReportOutput {
  kit: Weak<MetricsKit>,
  output: Arc<Mutex<OutputState>>,
}

impl Write for ReportOutput {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    let lookup = {
      let mut output = self.output.lock();
      output.fail_if_requested(OutputCall::Write)?;
      output.bytes.extend_from_slice(buf);
      output.lookup.take()
    };
    if let Some(lookup) = lookup {
      let kit = self.kit.upgrade().expect("the kit owns this writer");
      let gauge = kit.average_gauge(&lookup.key).map_err(io::Error::other)?;
      gauge.add(CALLBACK_SAMPLE);
      let original = lookup.original.as_ref().map_or(NO_HANDLE, read_average);
      self.output.lock().readings = Some((original, read_average(&gauge)));
    }
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    self.output.lock().fail_if_requested(OutputCall::Flush)
  }
}

fn gauge(metric: Metric) -> AveragingGauge {
  match metric {
    | Metric::AveragingGauge(gauge) => gauge,
    | _ => panic!("the model only registers averaging gauges"),
  }
}

fn read_average(gauge: &AveragingGauge) -> i64 {
  let value = gauge.value();
  let integer = value as i64;
  assert_eq!(value, integer as f64, "the model uses integral averages");
  integer
}

struct RegistryDriver {
  kit: Arc<MetricsKit>,
  output: Arc<Mutex<OutputState>>,
  printed: BTreeSet<String>,
}

impl Default for RegistryDriver {
  fn default() -> Self {
    let output = Arc::new(Mutex::new(OutputState::default()));
    let kit = Arc::new_cyclic(|kit| {
      MetricsKit::with_output(
        MetricsKitSettings::default(),
        Box::new(ReportOutput { kit: kit.clone(), output: Arc::clone(&output) }),
      )
    });
    Self { kit, output, printed: BTreeSet::new() }
  }
}

impl RegistryDriver {
  fn report_with_failure(&self, call: OutputCall) -> Result {
    self.output.lock().failure = Some(call);
    self.kit.report_and_clear_metrics();
    if self.output.lock().failure.is_some() {
      return Err(io::Error::other(format!("the report never reached {call:?}")).into());
    }
    Ok(())
  }
}

impl State<RegistryDriver> for RegistryState {
  fn from_driver(driver: &RegistryDriver) -> Result<Self> {
    let registered =
      driver.kit.registered_metrics().into_iter().map(|(key, metric)| (key, read_average(&gauge(metric)))).collect();
    Ok(Self {
      registered,
      during_report: driver.output.lock().readings.unwrap_or((NO_HANDLE, NO_HANDLE)),
      printed: driver.printed.clone(),
    })
  }
}

impl ReplayDriver for RegistryDriver {
  type State = RegistryState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], nondet: &["operation"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    *self.output.lock() = OutputState::default();
    self.printed.clear();
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "RegisterGauge" => {
        let key = MetricKey::from_string(&pick::<String>(step, "key")?);
        self.kit.average_gauge(&key)?.add(pick(step, "sample")?);
      },
      | "ReportAndClear" => {
        let key = MetricKey::from_string(&pick::<String>(step, "key")?);
        let original = self.kit.registered_metrics().remove(key.as_str()).map(gauge);
        self.output.lock().lookup = Some(Lookup { key, original });
        self.kit.report_and_clear_metrics();
      },
      | "WriteFailure" => self.report_with_failure(OutputCall::Write)?,
      | "FlushFailure" => self.report_with_failure(OutputCall::Flush)?,
      | "Report" => {
        self.kit.report_metrics()?;
        let output = self.output.lock();
        self.printed = str::from_utf8(&output.bytes)?
          .lines()
          .filter_map(|line| line.strip_prefix("  ").filter(|key| !key.starts_with(' ')))
          .map(str::to_owned)
          .collect();
      },
      | "Clear" => self.kit.clear_metrics(),
      | other => return Err(io::Error::other(format!("unexpected registry action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RegistryDriver {
  type State = RegistryState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(run: &str) {
  let config = RunnerConfig {
    test_name: run.to_owned(),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: None,
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, RegistryDriver::default())
    } else {
      run_test(RegistryDriver::default(), config)
    }
  }
  .expect("the MetricsKit registry follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clears_a_gauge_registered_during_report() {
  replay("clearsLateGaugeTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn shares_the_same_gauge_during_report() {
  replay("sharesGaugeDuringReportTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clears_after_write_error() {
  replay("clearsAfterWriteErrorTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clears_after_flush_error() {
  replay("clearsAfterFlushErrorTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reports_the_registry_until_cleared() {
  replay("reportsUntilClearedTest");
}

fn retains_registry_on_io_error(model: &RegistryState, rust: &RegistryState) -> bool {
  !model.registered.is_empty() && rust.registered.is_empty() && model.during_report == rust.during_report
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rejects_each_registry_mutant_at_its_first_difference() {
  let mutants: &[MbtMutant<RegistryState>] = &[
    MbtMutant {
      name: "339-retains-late-gauge",
      from: "...Empty, duringReport: addDuringReport(state.registered, key),",
      to: concat!(
        "...Empty, duringReport: addDuringReport(state.registered, key),\n",
        "registered: if (state.registered.keys().contains(key)) Map() else Map(key -> CallbackSample),",
      ),
      at: "ReportAndClear",
      differs: |model, rust| {
        model.registered.values().copied().eq([CALLBACK_SAMPLE])
          && rust.registered.is_empty()
          && model.during_report == (NO_HANDLE, CALLBACK_SAMPLE)
          && model.during_report == rust.during_report
      },
    },
    MbtMutant {
      name: "530-restores-after-write-error",
      from: "record(WriteFailure, Empty)",
      to: "record(WriteFailure, { ...Empty, registered: state.registered })",
      at: "WriteFailure",
      differs: retains_registry_on_io_error,
    },
    MbtMutant {
      name: "530-restores-after-flush-error",
      from: "record(FlushFailure, Empty)",
      to: "record(FlushFailure, { ...Empty, registered: state.registered })",
      at: "FlushFailure",
      differs: retains_registry_on_io_error,
    },
    MbtMutant {
      name: "531-returns-a-different-gauge",
      from: "(average, average)",
      to: "(registered.get(key), CallbackSample)",
      at: "ReportAndClear",
      differs: |model, rust| {
        matches!(model.during_report, (11 | 17, CALLBACK_SAMPLE))
          && rust.during_report.0 == (model.during_report.0 + CALLBACK_SAMPLE) / 2
          && rust.during_report.0 == rust.during_report.1
          && model.registered == rust.registered
      },
    },
  ];
  assert_rejects_mutants::<RegistryDriver>(SPEC, SEED, 60, 12, mutants);
}
