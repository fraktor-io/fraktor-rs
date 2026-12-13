// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays crates/fraktor-testkit-typed/specs/failure_description.qnt on the
//! system of a real `ActorTestKit` (#1796): each `panicWith` row spawns an
//! actor that panics with a value of the row's kind, and the Error the system
//! publishes must be described exactly when the model says so.

use std::{
  any::{type_name, Any},
  error::Error as StdError,
  fmt,
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::logging::{Error, LogEvent},
  actor::setup::ActorSystemSetup,
  actor::supervision::FailureDescriptions,
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};
use serde::Deserialize;

use std::mem;
#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(rename = "setupLists")]
  setup_lists: bool,
  kinds: Vec<String>,
  described: Vec<bool>,
}

/// The type the given setup lists.
#[derive(Debug)]
struct Listed;

impl fmt::Display for Listed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("listed")
  }
}

/// A type no setup lists.
#[derive(Debug)]
struct Unlisted;

/// The value of `kind`, its text, and the name of its type.
fn panic_with(kind: &str) -> (Box<dyn FnOnce() + Send>, &'static str, &'static str) {
  match kind {
    | "text" => (Box::new(|| panic_any("text")), "text", type_name::<&str>()),
    | "testException" => {
      (Box::new(|| panic_any(TestException::new("test exception"))), "test exception", type_name::<TestException>())
    },
    | "boxedError" => (
      Box::new(|| panic_any(Box::<dyn StdError + Send + Sync>::from("boxed error"))),
      "boxed error",
      type_name::<Box<dyn StdError + Send + Sync>>(),
    ),
    | "listed" => (Box::new(|| panic_any(Listed)), "listed", type_name::<Listed>()),
    | "unlisted" => (Box::new(|| panic_any(Unlisted)), "", type_name::<Unlisted>()),
    | other => panic!("unmapped kind {other}"),
  }
}

/// Fails one actor of `kit` with a value of `kind`, and returns whether the
/// Error the system published carries the value's own text and type name.
fn described(kit: &ActorTestKit, kind: &str) -> bool {
  let (raise, text, name) = panic_with(kind);
  let raise = Mutex::new(Some(raise));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&logged);
  let system = kit.system().classic().downgrade();
  let listener = system.function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      record
        .lock()
        .expect("lock logged")
        .push((error.message().map(str::to_owned), error.cause_name().map(str::to_owned)));
    }
  });
  assert!(kit.system().classic().event_stream().subscribe(Some(listener.clone()), EventClass::of::<Error>()));
  let actor = kit.spawn(Behaviors::receive_message(move |(): ()| -> Behavior<()> {
    let raise = raise.lock().expect("lock raise").take().expect("the actor fails once");
    raise();
    Behaviors::same()
  }));
  actor.tell(());
  system.run_until_idle();
  kit.system().classic().event_stream().unsubscribe_all(Some(listener));
  let logged = mem::take(&mut *logged.lock().expect("lock logged"));
  assert_eq!(logged.len(), 1, "one Error for the failure of {kind}: {logged:?}");
  let (message, cause_name) = &logged[0];
  let is_described = !text.is_empty() && message.as_deref() == Some(text) && cause_name.as_deref() == Some(name);
  let is_undescribed = message.is_none() && cause_name.as_deref() == Some(type_name::<Box<dyn Any + Send>>());
  assert!(
    is_described || is_undescribed,
    "unexpected Error for {kind}: message={message:?}, cause_name={cause_name:?}"
  );
  is_described
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

/// Replays `rows`, and returns the first `panicWith` row whose model and
/// system disagree, with what the system did.
fn replay(rows: &[Row]) -> Option<(String, bool)> {
  let mut kit = None;
  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | action if action.starts_with("start(") => {
        let setup = if row.setup_lists {
          ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Listed>())
        } else {
          ActorSystemSetup::empty()
        };
        kit = Some(ActorTestKit::with_setup("FailureDescriptionMbt", setup));
      },
      | action if action.starts_with("panicWith(") => {
        let kit = kit.as_ref().expect("the run starts the kit first");
        let kind = row.kinds.last().expect("the row adds a kind");
        let actual = described(kit, kind);
        if actual != *row.described.last().expect("the row adds an outcome") {
          return Some((row.action.clone(), actual));
        }
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }
  None
}

#[test]
fn failure_description_replays_the_selected_runs() {
  let runs = runs(include_str!("failure_description_traces.json"));
  assert_eq!(runs.len(), 3, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Some((step, actual)) = replay(&rows) {
      panic!("{run}: at {step} the system described the value: {actual}");
    }
  }
}

// Before #1796 the kit's system was built without a setup and listed no type,
// so a TestException kept no text. The system describes it.
#[test]
fn failure_description_rejects_a_kit_that_lists_no_test_exception() {
  let runs = runs(include_str!("failure_description_kit_lists_no_test_exception_traces.json"));
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["testExceptionTest"]);
  for (run, rows) in runs {
    assert_eq!(
      replay(&rows),
      Some((String::from("panicWith(\"testException\")"), true)),
      "{run}: the system must part from the broken model at the TestException"
    );
  }
}
