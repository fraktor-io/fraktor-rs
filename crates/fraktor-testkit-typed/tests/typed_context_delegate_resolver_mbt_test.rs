// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/fraktor-actor-typed/specs/typed_context_delegate_resolver.qnt`
//! directly against real `fraktor-actor-typed` `ActorContext::delegate` and
//! `ActorRefResolver` (#264).

use std::{
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  adapter::ClassicActorRefOps,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, FishingOutcome};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ItfInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl ItfInt {
  fn of(value: i64) -> Self {
    Self { value: value.to_string() }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  active_behavior: String,
  last_event: String,
  unhandled_count: ItfInt,
  last_serialized: String,
  last_resolved: String,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Command {
  Ping,
  Pong,
  UnPingable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tag {
  Ping,
  Pong,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  ResponseFrom(Tag, Command),
  ForwardTo(Tag),
}

fn ping(monitor: ActorRef<Event>) -> Behavior<Command> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<Command>, msg| match msg {
    | Command::Ping => {
      monitor.tell(Event::ResponseFrom(Tag::Ping, Command::Ping));
      Some(Behaviors::same())
    },
    | Command::Pong => {
      monitor.tell(Event::ForwardTo(Tag::Pong));
      Some(ctx.delegate(pong(monitor.clone()), Command::Pong))
    },
    | Command::UnPingable => None,
  })
}

fn pong(monitor: ActorRef<Event>) -> Behavior<Command> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Command>, msg| match msg {
    | Command::Ping => {
      monitor.tell(Event::ForwardTo(Tag::Ping));
      ctx.delegate(ping(monitor.clone()), Command::Ping)
    },
    | Command::Pong => {
      monitor.tell(Event::ResponseFrom(Tag::Pong, Command::Pong));
      Behaviors::same()
    },
    | Command::UnPingable => {
      monitor.tell(Event::ForwardTo(Tag::Ping));
      ctx.delegate(ping(monitor.clone()), Command::UnPingable)
    },
  })
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, serde_json::from_value(rows).expect("rows decode"))).collect()
}

fn replay(run: &str, rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));

  let kit = ActorTestKit::new(&format!("TypedContextDelegateResolver-{run}"));
  let events = kit.create_test_probe::<Event>();
  let unhandled = kit.create_unhandled_message_probe();
  let monitor = events.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |_ctx| ping(monitor.clone())));

  let system1 = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let system2 = ActorSystem::new(Behaviors::empty::<String>(), "sys2", Arc::new(ChannelBoundary::new()));
  let ref1 = system1.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let min_ref1 = system1.classic().downgrade().function_ref("minRef1", |_, _| {}).to_typed::<String>();
  let mut saved_serialized = String::new();

  let mut unhandled_total: i64 = 0;
  let mut state = Observed {
    active_behavior: String::from("Ping"),
    last_event: String::from("None"),
    unhandled_count: ItfInt::of(0),
    last_serialized: String::from("None"),
    last_resolved: String::from("None"),
  };

  let mut result = Ok(());
  for row in &rows {
    match row.action.as_str() {
      | "init" => {},
      | "delegatePongFromPing" => {
        actor.tell(Command::Pong);
        events.expect_message(Event::ForwardTo(Tag::Pong));
        events.expect_message(Event::ResponseFrom(Tag::Pong, Command::Pong));
        state.active_behavior = String::from("Pong");
        state.last_event = String::from("ResponseFromPong");
      },
      | "handlePongInPong" => {
        actor.tell(Command::Pong);
        events.expect_message(Event::ResponseFrom(Tag::Pong, Command::Pong));
        state.active_behavior = String::from("Pong");
        state.last_event = String::from("ResponseFromPong");
      },
      | "delegatePingFromPong" => {
        actor.tell(Command::Ping);
        events.expect_message(Event::ForwardTo(Tag::Ping));
        events.expect_message(Event::ResponseFrom(Tag::Ping, Command::Ping));
        state.active_behavior = String::from("Ping");
        state.last_event = String::from("ResponseFromPing");
      },
      | "delegateUnPingableFromPong" => {
        actor.tell(Command::UnPingable);
        events.expect_message(Event::ForwardTo(Tag::Ping));
        let fished = unhandled.fish_for_message(unhandled.remaining_or_default(), "unhandled UnPingable", |msg| {
          if msg.with_message::<Command, _>(|cmd| *cmd == Command::UnPingable).unwrap_or(false) {
            FishingOutcome::Complete
          } else {
            FishingOutcome::Fail(String::from("unexpected unhandled message"))
          }
        });
        unhandled_total += i64::try_from(fished.len()).expect("fished count fits i64");
        state.active_behavior = String::from("Ping");
        state.last_event = String::from("ForwardToPing");
        state.unhandled_count = ItfInt::of(unhandled_total);
      },
      | "handlePingInPing" => {
        actor.tell(Command::Ping);
        events.expect_message(Event::ResponseFrom(Tag::Ping, Command::Ping));
        state.active_behavior = String::from("Ping");
        state.last_event = String::from("ResponseFromPing");
      },
      | "serializeSameSystemRef" => {
        let serialized = ActorRefResolver::get(&system1).to_serialization_format(&ref1);
        assert!(serialized.starts_with("pekko://sys1/"));
        saved_serialized = serialized;
        state.last_serialized = String::from("Sys1");
      },
      | "resolveSameSystemRef" => {
        let resolved = ActorRefResolver::get(&system1).resolve_actor_ref::<String>(&saved_serialized);
        state.last_resolved = if resolved == ref1 { String::from("Ref1") } else { String::from("DeadLetters") };
      },
      | "serializeForeignCellRef" => {
        let outcome =
          panic::catch_unwind(AssertUnwindSafe(|| ActorRefResolver::get(&system2).to_serialization_format(&ref1)));
        state.last_serialized = match outcome {
          | Err(_) => String::from("Rejected"),
          | Ok(text) if text.starts_with("pekko://sys2/") => String::from("Sys2"),
          | Ok(_) => String::from("Sys1"),
        };
      },
      | "serializeMinimalRefOnOtherSystem" => {
        let serialized = ActorRefResolver::get(&system2).to_serialization_format(&min_ref1);
        state.last_serialized =
          if serialized.starts_with("pekko://sys2/") { String::from("Sys2") } else { String::from("Rejected") };
      },
      | "resolveInvalidOrForeign" => {
        let resolved = ActorRefResolver::get(&system2).resolve_actor_ref::<String>("pekko://sys1/system/ref1#bad");
        state.last_resolved =
          if resolved == system2.dead_letters::<String>() { String::from("DeadLetters") } else { String::from("Ref1") };
      },
      | other => panic!("unknown action in fixture: {other}"),
    }

    if state != row.state {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state.clone() }));
      break;
    }
  }

  drop(system1.terminate());
  drop(system2.terminate());
  result
}

#[test]
fn typed_context_delegate_resolver_replays_the_selected_runs() {
  let traces = runs(include_str!("typed_context_delegate_resolver_traces.json"));
  assert!(!traces.is_empty());
  for (name, rows) in traces {
    if let Err(diverged) = replay(&name, rows) {
      panic!("run {name} diverged at {}: model={:?}, actor={:?}", diverged.step, diverged.model, diverged.actor);
    }
  }
}

#[test]
fn typed_context_delegate_resolver_rejects_same_keeps_caller() {
  let traces = runs(include_str!("typed_context_delegate_resolver_same_keeps_caller_traces.json"));
  assert!(!traces.is_empty());
  for (name, rows) in traces {
    assert!(replay(&name, rows).is_err(), "mutant run {name} must diverge from real ActorContext::delegate");
  }
}

#[test]
fn typed_context_delegate_resolver_rejects_unhandled_skips_event() {
  let traces = runs(include_str!("typed_context_delegate_resolver_unhandled_skips_event_traces.json"));
  assert!(!traces.is_empty());
  for (name, rows) in traces {
    assert!(replay(&name, rows).is_err(), "mutant run {name} must diverge from real ActorContext::delegate");
  }
}

#[test]
fn typed_context_delegate_resolver_rejects_allows_foreign_cell() {
  let traces = runs(include_str!("typed_context_delegate_resolver_allows_foreign_cell_traces.json"));
  assert!(!traces.is_empty());
  for (name, rows) in traces {
    assert!(replay(&name, rows).is_err(), "mutant run {name} must diverge from real ActorRefResolver");
  }
}
