// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What a test sees of a kit, and how the state of the spec says it.

use fraktor_stream_kernel::kernel::error::StreamError;
use fraktor_stream_testkit::testkit::graph::InterpreterTestEvent;
use serde::{Deserialize, Serialize};

pub(super) const SOURCE: &str = "source";
pub(super) const RELAYS: [&str; 2] = ["first", "second"];
pub(super) const SINK: &str = "sink";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(super) enum Chase {
  ByDefault,
  OneMore,
  #[serde(rename = "NoChase")]
  Never,
  Fuzzing,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Source {
  Probe,
  Listed(i32),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(super) enum End {
  #[serde(rename = "NoEnd")]
  Open,
  Completion,
  Failure,
  Cancellation,
}

/// What the test sees after a step. An event is its name with the label of the stage.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(from = "Expected")]
pub(super) struct Seen {
  /// The number of events that the last call ran.
  pub(super) ran: usize,
  pub(super) log: Vec<String>,
  pub(super) is_suspended: bool,
  pub(super) is_completed: bool,
}

/// Names `event`. An error that is not `expected` itself gets another name.
pub(super) fn name(event: &InterpreterTestEvent, expected: &StreamError) -> String {
  match event {
    | InterpreterTestEvent::OnError(label, error) if error.same_instance(expected) => format!("OnError({label})"),
    | InterpreterTestEvent::Cancel(label, Some(cause)) if cause.same_instance(expected) => format!("Cancel({label})"),
    | InterpreterTestEvent::OnNext(label, element) => format!("OnNext({label}, {element})"),
    | InterpreterTestEvent::RequestOne(label) => format!("RequestOne({label})"),
    | InterpreterTestEvent::OnComplete(label) => format!("OnComplete({label})"),
    | InterpreterTestEvent::PreStart(label) => format!("PreStart({label})"),
    | other => format!("{other:?}"),
  }
}

/// The state of the spec.
#[derive(Debug, Deserialize)]
struct Expected {
  source: Source,
  starts: usize,
  pull: usize,
  push: usize,
  close: usize,
  requested: i32,
  delivered: i32,
  end: End,
  cleared: usize,
  ran: usize,
}

impl Expected {
  fn is_suspended(&self) -> bool {
    self.pull + self.push + self.close > 0
  }

  /// The log since the start, as if nobody had cleared it.
  fn history(&self) -> Vec<String> {
    let mut history: Vec<_> = RELAYS.iter().take(self.starts).map(|relay| format!("PreStart({relay})")).collect();
    for number in 1..=self.requested {
      if self.source == Source::Probe {
        history.push(format!("RequestOne({SOURCE})"));
      }
      if number <= self.delivered {
        history.push(format!("OnNext({SINK}, {number})"));
      }
    }
    match self.end {
      | End::Completion => history.push(format!("OnComplete({SINK})")),
      | End::Failure => history.push(format!("OnError({SINK})")),
      | End::Cancellation if self.source == Source::Probe => history.push(format!("Cancel({SOURCE})")),
      | End::Open | End::Cancellation => {},
    }
    history
  }
}

impl From<Expected> for Seen {
  fn from(expected: Expected) -> Self {
    Self {
      ran: expected.ran,
      log: expected.history().split_off(expected.cleared),
      is_suspended: expected.is_suspended(),
      is_completed: expected.end != End::Open && !expected.is_suspended(),
    }
  }
}
