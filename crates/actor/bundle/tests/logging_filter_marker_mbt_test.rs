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

//! Replays the runs of `../kernel/specs/interface/logging_filter_marker_contract.qnt` on a real actor
//! system (#1160), and rejects the runs of each mutant of the spec at the
//! step, action and field the mutant breaks.
//!
//! Each run starts a system whose `LoggingFilterSetup` builds a
//! `DefaultLoggingFilter` on the system's event stream. The compared state is
//! read from the system: `created` (how often the setup's factory ran, or 0
//! when the system's filter is not the one it built),
//! `accepts` and `acceptsWithMarker` (the levels the system's filter enables
//! through `is_*_enabled` and `is_*_enabled_with_marker`), and `published`
//! (the events a subscriber of the stream received from a `LogMarkerAdapter`).

use std::{
  collections::BTreeSet,
  fmt, slice,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{
      filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
      marker::LogMarkerAdapter,
      Debug, Error, Info, LogClass, LogEvent, LogLevel, LogMarker, Warning,
    },
    setup::ActorSystemSetup,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;

const SOURCE: &str = "logging-filter-marker";

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct Published {
  level: i64,
  marker: String,
  message: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  created: i64,
  accepts: BTreeSet<i64>,
  accepts_with_marker: BTreeSet<i64>,
  published: Vec<Published>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  level_sweep_test: Option<Vec<Row>>,
  marked_at_info_test: Option<Vec<Row>>,
  marked_below_info_test: Option<Vec<Row>>,
}

fn runs(fixture: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(fixture).expect("decode the logging filter marker traces");
  [
    ("levelSweepTest", runs.level_sweep_test),
    ("markedAtInfoTest", runs.marked_at_info_test),
    ("markedBelowInfoTest", runs.marked_below_info_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

const LEVELS: [(i64, LogLevel); 4] =
  [(1, LogLevel::Error), (2, LogLevel::Warning), (3, LogLevel::Info), (4, LogLevel::Debug)];

fn accepts(filter: &dyn LoggingFilter, marker: Option<&LogMarker>) -> BTreeSet<i64> {
  let enabled = |level: LogLevel| match (level, marker) {
    | (LogLevel::Error, None) => filter.is_error_enabled(None, SOURCE),
    | (LogLevel::Warning, None) => filter.is_warning_enabled(None, SOURCE),
    | (LogLevel::Info, None) => filter.is_info_enabled(None, SOURCE),
    | (LogLevel::Debug, None) => filter.is_debug_enabled(None, SOURCE),
    | (LogLevel::Error, Some(marker)) => filter.is_error_enabled_with_marker(None, SOURCE, marker),
    | (LogLevel::Warning, Some(marker)) => filter.is_warning_enabled_with_marker(None, SOURCE, marker),
    | (LogLevel::Info, Some(marker)) => filter.is_info_enabled_with_marker(None, SOURCE, marker),
    | (LogLevel::Debug, Some(marker)) => filter.is_debug_enabled_with_marker(None, SOURCE, marker),
    | (LogLevel::Off, _) => false,
  };
  LEVELS.iter().filter(|(_, level)| enabled(*level)).map(|(id, _)| *id).collect()
}

type Seen = Arc<Mutex<Vec<Published>>>;

fn published(event: &dyn LogEvent, level: i64) -> Published {
  Published {
    level,
    marker: event.marker_name().unwrap_or_default().to_owned(),
    message: event.message().unwrap_or_default().to_owned(),
  }
}

/// Subscribes a function reference, which runs on the publisher's stack, to
/// every log level of the stream, and keeps the events of the adapter's source.
fn record(spec: &mut FraktorSpec) -> Seen {
  let seen: Seen = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("marked-recorder", move |_: Option<&ActorRef>, message: Message| {
    let event = if let Some(event) = message.downcast_ref::<Error>().filter(|event| event.log_source() == SOURCE) {
      published(event, 1)
    } else if let Some(event) = message.downcast_ref::<Warning>().filter(|event| event.log_source() == SOURCE) {
      published(event, 2)
    } else if let Some(event) = message.downcast_ref::<Info>().filter(|event| event.log_source() == SOURCE) {
      published(event, 3)
    } else if let Some(event) = message.downcast_ref::<Debug>().filter(|event| event.log_source() == SOURCE) {
      published(event, 4)
    } else {
      return;
    };
    sink.lock().unwrap().push(event);
  });
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Error>()), "the recorder subscribes to Error");
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Warning>()), "the recorder subscribes to Warning");
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Info>()), "the recorder subscribes to Info");
  assert!(stream.subscribe(Some(listener), EventClass::of::<Debug>()), "the recorder subscribes to Debug");
  seen
}

/// Where a replay leaves the run: a row no call reproduces, or the first field
/// of the first row whose value the system does not reach.
#[derive(Debug, PartialEq)]
enum Departure {
  NoCall { step: usize, action: String },
  Differs { step: usize, action: String, field: &'static str, expected: String, actual: String },
}

fn compare<T: fmt::Debug + PartialEq>(
  step: usize,
  action: &str,
  field: &'static str,
  expected: &T,
  actual: &T,
) -> Result<(), Departure> {
  if expected == actual {
    return Ok(());
  }
  Err(Departure::Differs {
    step,
    action: action.to_owned(),
    field,
    expected: format!("{expected:?}"),
    actual: format!("{actual:?}"),
  })
}

fn set_level(action: &str) -> Option<LogLevel> {
  match action {
    | "setLevel(0)" => Some(LogLevel::Off),
    | "setLevel(1)" => Some(LogLevel::Error),
    | "setLevel(2)" => Some(LogLevel::Warning),
    | "setLevel(3)" => Some(LogLevel::Info),
    | "setLevel(4)" => Some(LogLevel::Debug),
    | _ => None,
  }
}

type Built = Arc<Mutex<Option<Arc<dyn LoggingFilter>>>>;

/// How often the factory ran, when `filter` is the allocation it built last;
/// 0 when the system asks another filter.
fn created(filter: &Arc<dyn LoggingFilter>, runs: &AtomicUsize, built: &Built) -> i64 {
  let same = built
    .lock()
    .unwrap()
    .as_ref()
    .is_some_and(|built| Arc::as_ptr(built).cast::<()>() == Arc::as_ptr(filter).cast::<()>());
  if same {
    i64::try_from(runs.load(Ordering::SeqCst)).expect("the factory runs a few times")
  } else {
    0
  }
}

/// Replays `rows` on a fresh system, answering the first departure.
fn replay(rows: &[Row]) -> Result<(), Departure> {
  let runs = Arc::new(AtomicUsize::new(0));
  let built: Built = Arc::new(Mutex::new(None));
  let (count, keep) = (Arc::clone(&runs), Arc::clone(&built));
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(move |stream| {
    count.fetch_add(1, Ordering::SeqCst);
    let filter: Arc<dyn LoggingFilter> = Arc::new(DefaultLoggingFilter::new(stream));
    *keep.lock().unwrap() = Some(Arc::clone(&filter));
    filter
  }));
  let mut spec = FraktorSpec::with_setup("LoggingFilterMarkerMbt", setup);
  let seen = record(&mut spec);
  let stream = spec.system().event_stream();
  let adapter = LogMarkerAdapter::new(stream.clone(), SOURCE, LogClass::new(0));
  let outcome = rows.iter().enumerate().try_for_each(|(step, row)| {
    match row.action.as_str() {
      | "init" => {},
      | "markedInfo" => adapter.info(LogMarker::security(), "marked info"),
      | "markedInfoWithArgs" => {
        let args: [&dyn fmt::Display; 2] = [&1_i32, &"two"];
        adapter.info_with_args(LogMarker::new("audit"), "marked {} of {}", &args);
      },
      | "markedError" => adapter.error(LogMarker::security(), "boom", "marked error"),
      | action => match set_level(action) {
        | Some(level) => stream.set_log_level(level),
        | None => return Err(Departure::NoCall { step, action: action.to_owned() }),
      },
    }
    let filter = stream.logging_filter();
    let marker = LogMarker::security();
    let created = created(&filter, &runs, &built);
    compare(step, &row.action, "created", &row.created, &created)?;
    compare(step, &row.action, "accepts", &row.accepts, &accepts(filter.as_ref(), None))?;
    compare(
      step,
      &row.action,
      "acceptsWithMarker",
      &row.accepts_with_marker,
      &accepts(filter.as_ref(), Some(&marker)),
    )?;
    compare(step, &row.action, "published", &row.published, &seen.lock().unwrap().clone())
  });
  spec.terminate();
  outcome
}

#[test]
fn logging_filter_marker_replays_the_runs() {
  let runs = runs(include_str!("logging_filter_marker_traces.json"));
  assert_eq!(runs.len(), 3, "the fixture holds the three runs");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run} {departure:?}");
    }
  }
}

fn event(level: i64, marker: &str, message: &str) -> Published {
  Published { level, marker: marker.to_owned(), message: message.to_owned() }
}

// Negative control: each mutant, written by xtask quint-fixtures,
// breaks one decision, and the real system departs from its run at the step,
// action and field the mutant breaks, with the value the original reaches.
#[test]
fn logging_filter_marker_rejects_each_mutant() {
  let info = event(3, "SECURITY", "marked info");
  let with_args = event(3, "audit", "marked 1 of two");
  let mutants: [(&str, &str, Departure); 4] = [
    (
      "BugOffByOne",
      include_str!("logging_filter_marker_BugOffByOne_traces.json"),
      Departure::Differs {
        step: 0,
        action: "init".to_owned(),
        field: "accepts",
        expected: format!("{:?}", BTreeSet::from([1_i64, 2])),
        actual: format!("{:?}", BTreeSet::from([1_i64, 2, 3])),
      },
    ),
    (
      "BugSetupIgnored",
      include_str!("logging_filter_marker_BugSetupIgnored_traces.json"),
      Departure::Differs {
        step: 0,
        action: "init".to_owned(),
        field: "created",
        expected: "0".to_owned(),
        actual: "1".to_owned(),
      },
    ),
    (
      "BugInfoUnfiltered",
      include_str!("logging_filter_marker_BugInfoUnfiltered_traces.json"),
      Departure::Differs {
        step: 2,
        action: "markedInfo".to_owned(),
        field: "published",
        expected: format!("{:?}", slice::from_ref(&info)),
        actual: "[]".to_owned(),
      },
    ),
    (
      "BugErrorDropsMarker",
      include_str!("logging_filter_marker_BugErrorDropsMarker_traces.json"),
      Departure::Differs {
        step: 3,
        action: "markedError".to_owned(),
        field: "published",
        expected: format!("{:?}", [info.clone(), with_args.clone(), event(1, "", "marked error")]),
        actual: format!("{:?}", [info, with_args, event(1, "SECURITY", "marked error")]),
      },
    ),
  ];
  for (mutant, fixture, expected) in mutants {
    let mut runs = runs(fixture);
    assert_eq!(runs.len(), 1, "{mutant}: the fixture holds the run the mutant changes");
    let (run, rows) = runs.remove(0);
    assert_eq!(replay(&rows), Err(expected), "{mutant} {run}: the system departs elsewhere");
  }
}
