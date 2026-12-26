// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the named runs of `../kernel/specs/interface/no_logging_contract.qnt` against `NoLogging`.

use core::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::logging::{Debug as DebugEvent, Error, Info, LogLevel, NoLogging, Warning};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;
use itf::from_str;
use serde::Deserialize;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observation {
  enabled_levels: Vec<i64>,
  published_count: i64,
  format_evaluations: i64,
  mdc_empty: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  enabled_levels: Vec<i64>,
  published_count: i64,
  format_evaluations: i64,
  mdc_empty: bool,
}

impl Step {
  fn observation(&self) -> Observation {
    Observation {
      enabled_levels: self.enabled_levels.clone(),
      published_count: self.published_count,
      format_evaluations: self.format_evaluations,
      mdc_empty: self.mdc_empty,
    }
  }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  all_levels_disabled_test: Vec<Step>,
  log_every_level_no_op_test: Vec<Step>,
}

struct CountingDisplay(Arc<AtomicI64>);

impl Debug for CountingDisplay {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("counting")
  }
}

impl Display for CountingDisplay {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    self.0.fetch_add(1, Ordering::SeqCst);
    f.write_str("counting")
  }
}

struct Harness {
  spec: FraktorSpec,
  logger: NoLogging,
  published: Arc<AtomicI64>,
  formatted: Arc<AtomicI64>,
  enabled_levels: Vec<i64>,
  mdc_empty: bool,
}

impl Harness {
  fn new(name: &str) -> Self {
    let mut spec = FraktorSpec::new(name);
    let stream = spec.system().event_stream();
    stream.set_log_level(LogLevel::Debug);
    let published = Arc::new(AtomicI64::new(0));
    let sink = Arc::clone(&published);
    let listener = spec.system_mut().function_ref("no-logging-mbt", move |_sender, _message| {
      sink.fetch_add(1, Ordering::SeqCst);
    });
    for class in
      [EventClass::of::<Error>(), EventClass::of::<Warning>(), EventClass::of::<Info>(), EventClass::of::<DebugEvent>()]
    {
      assert!(stream.subscribe(Some(listener.clone()), class));
    }
    Self {
      spec,
      logger: NoLogging::instance(),
      published,
      formatted: Arc::new(AtomicI64::new(0)),
      enabled_levels: Vec::new(),
      mdc_empty: true,
    }
  }

  fn observe(&self) -> Observation {
    Observation {
      enabled_levels: self.enabled_levels.clone(),
      published_count: self.published.load(Ordering::SeqCst),
      format_evaluations: self.formatted.load(Ordering::SeqCst),
      mdc_empty: self.mdc_empty,
    }
  }

  fn apply(&mut self, action: &str) {
    let arg = CountingDisplay(Arc::clone(&self.formatted));
    let cause = Arc::new(CountingDisplay(Arc::clone(&self.formatted)));
    match action {
      | "init" => {},
      | "checkLevelsWith(\"none\")" => {
        self.enabled_levels.clear();
        let levels = [
          (0_i64, LogLevel::Off, false),
          (1_i64, LogLevel::Error, self.logger.is_error_enabled()),
          (2_i64, LogLevel::Warning, self.logger.is_warning_enabled()),
          (3_i64, LogLevel::Info, self.logger.is_info_enabled()),
          (4_i64, LogLevel::Debug, self.logger.is_debug_enabled()),
        ];
        for (code, level, specific) in levels {
          if self.logger.is_enabled(level) || specific {
            self.enabled_levels.push(code);
          }
        }
      },
      | "logAtWith(\"none\", 0)" => self.logger.log(LogLevel::Off, "off {}", &[&arg]),
      | "logAtWith(\"none\", 1)" => self.logger.log(LogLevel::Error, "err {}", &[&arg]),
      | "logAtWith(\"none\", 2)" => {
        self.logger.log(LogLevel::Warning, "warn {}", &[&arg]);
        self.logger.warning("warn {}", &[&arg]);
      },
      | "logAtWith(\"none\", 3)" => {
        self.logger.log(LogLevel::Info, "info {}", &[&arg]);
        self.logger.info("info {}", &[&arg]);
      },
      | "logAtWith(\"none\", 4)" => {
        self.logger.log(LogLevel::Debug, "debug {}", &[&arg]);
        self.logger.debug("debug {}", &[&arg]);
      },
      | "logErrorWithCauseWith(\"none\")" => self.logger.error(cause, "err-cause {}", &[&arg]),
      | "logWarningWithCauseWith(\"none\")" => self.logger.warning_with_cause(cause, "warn-cause {}", &[&arg]),
      | "checkMdc" => {
        self.mdc_empty = self.logger.mdc().is_empty();
      },
      | other => panic!("unknown action in no_logging.qnt trace: {other}"),
    }
  }

  fn finish(mut self) {
    self.spec.terminate();
  }
}

/// The first step whose observation left the Quint trace.
struct Mismatch {
  step: usize,
  action: String,
  field: &'static str,
  detail: String,
}

fn first_difference(actual: &Observation, expected: &Observation) -> &'static str {
  [
    ("enabled_levels", actual.enabled_levels == expected.enabled_levels),
    ("published_count", actual.published_count == expected.published_count),
    ("format_evaluations", actual.format_evaluations == expected.format_evaluations),
    ("mdc_empty", actual.mdc_empty == expected.mdc_empty),
  ]
  .into_iter()
  .find_map(|(field, equal)| (!equal).then_some(field))
  .unwrap_or("observation")
}

fn replay(name: &str, steps: &[Step]) -> Result<(), Mismatch> {
  let mut harness = Harness::new(name);
  let mut mismatch = None;
  for (index, step) in steps.iter().enumerate() {
    harness.apply(&step.action);
    let actual = harness.observe();
    let expected = step.observation();
    if actual != expected {
      let detail = format!("{name} step {index} ({}): model={:?}, actual={:?}", step.action, expected, actual);
      let field = first_difference(&actual, &expected);
      mismatch = Some(Mismatch { step: index, action: step.action.clone(), field, detail });
      break;
    }
  }
  harness.finish();
  match mismatch {
    | Some(mismatch) => Err(mismatch),
    | None => Ok(()),
  }
}

fn divergence(name: &str, steps: &[Step]) -> Option<(usize, String, &'static str)> {
  replay(name, steps).err().map(|mismatch| (mismatch.step, mismatch.action, mismatch.field))
}

#[test]
fn no_logging_replays_the_runs() {
  let traces: Traces = from_str(include_str!("no_logging_traces.json")).expect("valid trace fixture");
  assert!(!traces.all_levels_disabled_test.is_empty());
  assert!(!traces.log_every_level_no_op_test.is_empty());
  for (name, steps) in [
    ("NoLoggingAllLevelsDisabled", &traces.all_levels_disabled_test),
    ("NoLoggingEveryLevelNoOp", &traces.log_every_level_no_op_test),
  ] {
    if let Err(mismatch) = replay(name, steps) {
      panic!("positive run diverged: {}", mismatch.detail);
    }
  }
}

#[test]
fn no_logging_rejects_each_mutant() {
  let enables_error: Traces =
    from_str(include_str!("no_logging_enables_error_traces.json")).expect("enables_error fixture");
  assert_eq!(
    divergence("NoLoggingMutantEnablesError", &enables_error.all_levels_disabled_test),
    Some((1, "checkLevelsWith(\"none\")".to_owned(), "enabled_levels"))
  );

  let emits_event: Traces = from_str(include_str!("no_logging_emits_event_traces.json")).expect("emits_event fixture");
  assert_eq!(
    divergence("NoLoggingMutantEmitsEvent", &emits_event.log_every_level_no_op_test),
    Some((1, "logAtWith(\"none\", 0)".to_owned(), "published_count"))
  );

  let formats_args: Traces =
    from_str(include_str!("no_logging_formats_args_traces.json")).expect("formats_args fixture");
  assert_eq!(
    divergence("NoLoggingMutantFormatsArgs", &formats_args.log_every_level_no_op_test),
    Some((1, "logAtWith(\"none\", 0)".to_owned(), "format_evaluations"))
  );
}
