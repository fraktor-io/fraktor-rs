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

//! Replays crates/actor/testkit-typed/specs/interface/watch_with_failure_text_contract.qnt on
//! the system of a real `ActorTestKit` (#1574): a typed watcher registers
//! each `watchWith` row with `watch_with`, `watch_with_debug` or `watch`, and
//! the two sides of the failure the system logs must render the messages as
//! the model says.

use std::{
  any::type_name,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::logging::{Error, LogEvent},
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;
use serde_json::{from_str, from_value, Map, Value};

const NOT_OVERWRITTEN: &str = "termination message was not overwritten";

#[derive(Deserialize)]
struct Row {
  action: String,
  debug: bool,
  stopped: bool,
  #[serde(rename = "fromText")]
  from_text: String,
  #[serde(rename = "toText")]
  to_text: String,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Termination {
  First,
  Second,
}

#[derive(Clone, Debug, PartialEq)]
enum WatcherMessage {
  Watch(ActorRef<Stop>),
  WatchWith(ActorRef<Stop>, Termination),
  Custom(Termination),
}

fn watcher(debug: bool) -> Behavior<WatcherMessage> {
  Behaviors::receive(move |context, message: WatcherMessage| match message {
    | WatcherMessage::Watch(target) => {
      context.watch(&target);
      Behaviors::same()
    },
    | WatcherMessage::WatchWith(target, termination) if debug => {
      context.watch_with_debug(&target, WatcherMessage::Custom(termination));
      Behaviors::same()
    },
    | WatcherMessage::WatchWith(target, termination) => {
      context.watch_with(&target, WatcherMessage::Custom(termination));
      Behaviors::same()
    },
    | WatcherMessage::Custom(_) => Behaviors::stopped(),
  })
}

/// The model's label of one side of the failure text.
fn label(side: &str) -> String {
  let by_type = format!("Some({})", type_name::<WatcherMessage>());
  let first = format!("Some({:?})", WatcherMessage::Custom(Termination::First));
  let second = format!("Some({:?})", WatcherMessage::Custom(Termination::Second));
  let label = match side {
    | "None" => "None",
    | side if side == by_type => "Message",
    | side if side == first => "first",
    | side if side == second => "second",
    | side if side.contains("CarriedMessage") || side.contains("ErasedWatchMessage") => "Envelope",
    | other => panic!("unmapped side of the failure text: {other}"),
  };
  label.to_owned()
}

/// The two sides of `text`, between `from [`, `] to [` and `]. `.
fn sides(text: &str) -> (String, String) {
  let (_, rest) = text.split_once("from [").expect("the text names the registered message");
  let (from, rest) = rest.split_once("] to [").expect("the text names the requested message");
  let (to, _) = rest.split_once("]. ").expect("the text closes the requested message");
  (label(from), label(to))
}

/// What the system shows after a row: whether the watcher failed, and the
/// labels of the failure it logged.
#[derive(Debug, PartialEq)]
struct Observed {
  stopped: bool,
  from_text: String,
  to_text: String,
}

impl Observed {
  fn of(row: &Row) -> Self {
    Self { stopped: row.stopped, from_text: row.from_text.clone(), to_text: row.to_text.clone() }
  }

  fn of_failures(failures: &[String]) -> Self {
    match failures {
      | [] => Self { stopped: false, from_text: String::new(), to_text: String::new() },
      | [text] => {
        let (from_text, to_text) = sides(text);
        Self { stopped: true, from_text, to_text }
      },
      | more => panic!("the watcher fails once: {more:?}"),
    }
  }
}

fn request(target: &ActorRef<Stop>, action: &str) -> WatcherMessage {
  match action {
    | "watchWith(\"plain\")" => WatcherMessage::Watch(target.clone()),
    | "watchWith(\"first\")" => WatcherMessage::WatchWith(target.clone(), Termination::First),
    | "watchWith(\"second\")" => WatcherMessage::WatchWith(target.clone(), Termination::Second),
    | other => panic!("unmapped Quint action {other}"),
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: Map<String, Value> = from_str(json).expect("the Quint fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, from_value(rows).expect("each row carries the observed fields"))).collect()
}

/// Replays `rows`, and returns the first `watchWith` row whose model and
/// system disagree, with what the system showed.
fn replay(rows: &[Row]) -> Option<(String, Observed)> {
  let kit = ActorTestKit::new("WatchWithFailureTextMbt");
  let system = kit.system().classic().downgrade();
  let failures = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&failures);
  let listener = system.function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      if error.message().is_some_and(|text| text.contains(NOT_OVERWRITTEN)) {
        record.lock().expect("lock failures").push(error.message().expect("the event carries a message").to_owned());
      }
    }
  });
  assert!(kit.system().classic().event_stream().subscribe(Some(listener.clone()), EventClass::of::<Error>()));
  let target = kit.spawn(Behaviors::receive(|_, Stop| Behaviors::stopped()));
  let mut watching = None;
  let mut diverged = None;
  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | action if action.starts_with("start(") => watching = Some(kit.spawn(watcher(row.debug))),
      | action => {
        let watching = watching.as_ref().expect("the run starts the watcher first");
        watching.tell(request(&target, action));
        system.run_until_idle();
        let observed = Observed::of_failures(&failures.lock().expect("lock failures"));
        if observed != Observed::of(row) {
          diverged = Some((row.action.clone(), observed));
          break;
        }
      },
    }
  }
  kit.system().classic().event_stream().unsubscribe_all(Some(listener));
  diverged
}

#[test]
fn watch_with_failure_text_replays_the_selected_runs() {
  let runs = runs(include_str!("watch_with_failure_text_traces.json"));
  assert_eq!(runs.len(), 4, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Some((step, observed)) = replay(&rows) {
      panic!("{run}: at {step} the system showed {observed:?}");
    }
  }
}

// Before #1574 the failure named the envelope the typed adapter hands the
// kernel. The system names the actor's message type.
#[test]
fn watch_with_failure_text_rejects_a_text_that_names_the_envelope() {
  let runs = runs(include_str!("watch_with_failure_text_renders_envelope_traces.json"));
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["differentMessageTest"]);
  for (run, rows) in runs {
    let expected = Observed { stopped: true, from_text: String::from("Message"), to_text: String::from("Message") };
    assert_eq!(
      replay(&rows),
      Some((String::from("watchWith(\"second\")"), expected)),
      "{run}: the system must part from the broken model at the second registration"
    );
  }
}
