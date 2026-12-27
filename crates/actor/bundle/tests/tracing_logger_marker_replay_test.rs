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

//! Replays `tracing_logger_marker_contract.qnt` on `TracingLogger`.

// Replays the run of crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt
// (#1354) against `TracingLogger`: the same four events, logged in the same
// order, must reach the `tracing` subscriber with the marker and the fields
// the spec's `withMdc` gives (`Slf4jLogger.scala:137-152`). The mutant
// fixtures are rejected at the first event they change.

mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::{sync::OnceLock, thread, time::Duration};

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::actor::{
  logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker, LogPublisher, Mdc, MdcValue},
  Props,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;
use support::{CapturedEvent, TracingCapture};
use tracing_core::metadata::Level;

/// The names the spec fixes: the log source, and the system the logger reads
/// its name and address from.
const SOURCE: &str = "replay";
const SYSTEM: &str = "TracingLoggerMarkerReplay";

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct Emitted {
  marker: String,
  mdc: Vec<Vec<String>>,
}

#[derive(Deserialize)]
struct State {
  action: String,
  emitted: Vec<Emitted>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  marker_properties_test: Vec<State>,
}

fn states(fixture: &str) -> Vec<State> {
  itf::from_str::<Traces>(fixture).expect("decode the tracing logger marker traces").marker_properties_test
}

fn properties(entries: &[(&str, MdcValue)]) -> Mdc {
  entries.iter().map(|(name, value)| (String::from(*name), value.clone())).collect()
}

fn is_utc_timestamp(value: &str) -> bool {
  let bytes = value.as_bytes();
  bytes.len() == 15
    && bytes[0].is_ascii_digit()
    && bytes[1].is_ascii_digit()
    && bytes[2] == b':'
    && bytes[3].is_ascii_digit()
    && bytes[4].is_ascii_digit()
    && bytes[5] == b':'
    && bytes[6].is_ascii_digit()
    && bytes[7].is_ascii_digit()
    && bytes[8] == b'.'
    && bytes[9].is_ascii_digit()
    && bytes[10].is_ascii_digit()
    && bytes[11].is_ascii_digit()
    && &bytes[12..] == b"UTC"
}

fn current_thread_name() -> String {
  let thread = thread::current();
  match thread.name() {
    | Some(name) => String::from(name),
    | None => format!("{:?}", thread.id()),
  }
}

/// What the backend saw for `event`: the marker's name ("" for none) and the
/// other fields but the message, in the order the logger wrote them.
fn emitted(event: &CapturedEvent, uid: &str, thread_name: &str) -> Emitted {
  assert_eq!((event.level, event.target.as_str()), (Level::INFO, SOURCE), "{event:?}");
  let names = event.names();
  let mdc = names
    .iter()
    .zip(&event.fields)
    .filter(|(name, _)| **name != "message" && **name != "marker")
    .map(|(name, (_, value))| {
      // The spec normalizes dynamic runtime values (uid, thread name, UTC timestamp).
      let value = if *name == "pekkoUid" && value == uid {
        "uid"
      } else if *name == "sourceThread" && value == thread_name {
        "thread"
      } else if *name == "pekkoTimestamp" && is_utc_timestamp(value) {
        "timestamp"
      } else {
        value.as_str()
      };
      vec![(*name).to_owned(), value.to_owned()]
    })
    .collect();
  Emitted { marker: event.field("marker").unwrap_or_default().to_owned(), mdc }
}

/// Logs the events of the spec's actions, in the run's order, and returns
/// what the backend saw. Run once per test binary, so both tests read the
/// same system's events.
fn observe() -> &'static [Emitted] {
  static SEEN: OnceLock<Vec<Emitted>> = OnceLock::new();
  SEEN.get_or_init(|| {
    let capture = TracingCapture::install();
    let mut spec = FraktorSpec::new(SYSTEM);
    let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
    let stream = spec.system().event_stream();
    stream.start_default_loggers(&[logger], LogLevel::Info).expect("the loggers start");
    let marked = LogMarkerAdapter::new(stream.clone(), SOURCE, LogClass::new(0));
    // logWithProperties
    let with_properties = properties(&[("p1", MdcValue::from(1_i32)), ("p2", MdcValue::from("B"))]);
    marked.info(LogMarker::with_properties("testMarker", with_properties), "logWithProperties");
    // logSecurity
    marked.info(LogMarker::security(), "logSecurity");
    // logOverlappingProperty
    let overlapping = properties(&[
      ("pekkoSource", MdcValue::from("fromMarker")),
      ("sourceThread", MdcValue::from("fromMarker")),
      ("pekkoTimestamp", MdcValue::from("fromMarker")),
      ("p3", MdcValue::from("C")),
    ]);
    marked.info(LogMarker::with_properties("overlap", overlapping), "logOverlappingProperty");
    // logPlainWithContext
    let mut plain = LogPublisher::new(&stream, SOURCE, LogClass::new(0));
    plain.set_mdc(Some(&properties(&[("ticket", MdcValue::from("T-1"))])));
    plain.log::<&str>(LogLevel::Info, "logPlainWithContext", &[]);

    let ours = |event: &CapturedEvent| event.field("sourceActorSystem") == Some(SYSTEM);
    spec.await_cond(|| capture.events(ours).len() >= 4, Duration::from_secs(5));
    let uid = spec.system().uid().to_string();
    let thread_name = current_thread_name();
    let seen = capture.events(ours).iter().map(|event| emitted(event, &uid, &thread_name)).collect();
    spec.terminate();
    seen
  })
}

/// Names the first state of `states` that is not what happened, by its action.
fn difference(seen: &[Emitted], states: &[State]) -> Option<String> {
  for state in states {
    if !seen.starts_with(&state.emitted) {
      return Some(format!("{} emits {:?}, the logger {seen:?}", state.action, state.emitted));
    }
  }
  let last = &states.last().expect("the run has states").emitted;
  (seen != last.as_slice()).then(|| format!("the run ends at {last:?}, the logger at {seen:?}"))
}

#[test]
fn tracing_logger_marker_replay() {
  if let Some(difference) = difference(observe(), &states(include_str!("tracing_logger_marker_traces.json"))) {
    panic!("{difference}");
  }
}

#[test]
fn tracing_logger_marker_replay_rejects_each_mutant_at_the_event_it_changes() {
  let mutants = [
    (include_str!("tracing_logger_marker_drops_properties_traces.json"), "logWithProperties"),
    (include_str!("tracing_logger_marker_properties_last_traces.json"), "logOverlappingProperty"),
    (include_str!("tracing_logger_marker_drops_source_thread_traces.json"), "logWithProperties"),
    (include_str!("tracing_logger_marker_drops_pekko_timestamp_traces.json"), "logWithProperties"),
  ];
  for (fixture, action) in mutants {
    let difference = difference(observe(), &states(fixture));
    assert!(difference.as_deref().is_some_and(|text| text.starts_with(&format!("{action} emits"))), "{difference:?}");
  }
}
