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

//! Replays the runs of `crates/actor-typed/kernel/specs/interface/typed_context_delegate_resolver_contract.qnt`
//! directly against real `fraktor-actor-typed-kernel` `ActorContext::delegate` and
//! `ActorRefResolver` (#264).

mod plain_context;

use plain_context::PlainContext;
use std::{
  error::Error,
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Debug, LogEvent, LogLevel as KernelLogLevel},
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  actor_system::ActorSystem,
  adapter::classic::ClassicActorRefOps,
  behavior::{Behavior, Behaviors, PartialReceive, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::stubbed::StubbedActorContext, test_probe::TestProbe, FishingOutcome,
};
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

#[derive(Debug, PartialEq, Eq)]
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
  Consumed,
  Fail,
  Identify,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tag {
  Ping,
  Pong,
  Failing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  ResponseFrom(Tag, Command),
  ForwardTo(Tag),
  Identified(Tag),
}

#[derive(Debug)]
struct DelegatedFailure;

impl fmt::Display for DelegatedFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("delegated failure")
  }
}

impl Error for DelegatedFailure {}

fn failing() -> Behavior<Command> {
  Behaviors::try_receive(|_ctx, _msg| Err(ActorError::from(DelegatedFailure)))
}

fn ping(monitor: ActorRef<Event>) -> Behavior<Command> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<Command>, msg| match msg {
    | Command::Ping => {
      monitor.tell(Event::ResponseFrom(Tag::Ping, Command::Ping));
      PartialReceive::Handled(Behaviors::same())
    },
    | Command::Pong => {
      monitor.tell(Event::ForwardTo(Tag::Pong));
      PartialReceive::Handled(ctx.delegate(pong(monitor.clone()), Command::Pong))
    },
    | unpingable @ Command::UnPingable => PartialReceive::Unhandled(unpingable),
    | Command::Consumed => PartialReceive::Handled(Behaviors::unhandled()),
    | Command::Fail => {
      monitor.tell(Event::ForwardTo(Tag::Failing));
      PartialReceive::Handled(ctx.delegate(failing(), Command::Fail))
    },
    | Command::Identify => {
      monitor.tell(Event::Identified(Tag::Ping));
      PartialReceive::Handled(Behaviors::same())
    },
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
    | Command::Consumed => {
      monitor.tell(Event::ForwardTo(Tag::Ping));
      ctx.delegate(ping(monitor.clone()), Command::Consumed)
    },
    | Command::Fail => {
      monitor.tell(Event::ForwardTo(Tag::Failing));
      ctx.delegate(failing(), Command::Fail)
    },
    | Command::Identify => {
      monitor.tell(Event::Identified(Tag::Pong));
      Behaviors::same()
    },
  })
}

fn active_behavior(actor: &ActorRef<Command>, events: &TestProbe<Event>) -> String {
  actor.tell(Command::Identify);
  match panic::catch_unwind(AssertUnwindSafe(|| events.receive_message())) {
    | Ok(Event::Identified(Tag::Ping)) => String::from("Ping"),
    | Ok(Event::Identified(Tag::Pong)) => String::from("Pong"),
    | Ok(other) => panic!("expected the active behavior to identify itself, got {other:?}"),
    | Err(_) => String::from("Stopped"),
  }
}

fn observed(
  active_behavior: &str,
  last_event: &str,
  unhandled_count: i64,
  last_serialized: &str,
  last_resolved: &str,
) -> Observed {
  Observed {
    active_behavior: String::from(active_behavior),
    last_event: String::from(last_event),
    unhandled_count: ItfInt::of(unhandled_count),
    last_serialized: String::from(last_serialized),
    last_resolved: String::from(last_resolved),
  }
}

fn diverged(step: &str, model: Observed, actor: Observed) -> Result<(), Box<Diverged>> {
  Err(Box::new(Diverged { step: String::from(step), model, actor }))
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, serde_json::from_value(rows).expect("rows decode"))).collect()
}

const DESER_LOGGER: &str = "org.apache.pekko.actor.LocalActorRefProvider.Deserialization";

fn take_deser_event(deser_logs: &Arc<Mutex<Vec<String>>>) -> String {
  let Some(text) = deser_logs.lock().unwrap().pop() else {
    return String::from("DeserDebugSuppressed");
  };
  if text.contains("of unknown (invalid) path") {
    String::from("DeserDebugInvalid")
  } else if text.contains("of foreign path") {
    String::from("DeserDebugForeign")
  } else if text.contains("doesn't match an active actor") {
    String::from("DeserDebugMissing")
  } else {
    String::from("DeserDebugSuppressed")
  }
}

fn replay(run: &str, rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));

  let kit = ActorTestKit::new(&format!("TypedContextDelegateResolver-{run}"));
  let events = kit.create_test_probe::<Event>();
  let unhandled = kit.create_unhandled_message_probe();
  let monitor = events.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| ping(monitor.clone()));
  // A supervised actor publishes its unhandled messages in an erased envelope
  // that `with_message::<Command>` cannot read, so only a run that fails a
  // delegator runs under the supervisor that resumes on the delegator's error.
  let actor = if rows.iter().any(|row| row.action == "delegateFailingFromPing") {
    kit.spawn(Behaviors::supervise(behavior).on_failure::<DelegatedFailure>(SupervisorStrategy::resume()))
  } else {
    kit.spawn(behavior)
  };

  let system1 = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let system2 = ActorSystem::new(Behaviors::empty::<String>(), "sys2", Arc::new(ChannelBoundary::new()));
  let ref1 = system1.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let min_ref1 = system1.classic().downgrade().function_ref("minRef1", |_, _| {}).to_typed::<String>();
  let mut saved_serialized = String::new();

  let mut plain = PlainContext { inner: StubbedActorContext::new("plain"), consumed_unhandled: 0 };
  let ctx: &mut dyn ActorContext<Command> = &mut plain;
  assert!(ctx.as_erased_context().is_none());
  let mut unhandled_total: i64 = 0;
  let mut state = observed(&active_behavior(&actor, &events), "None", 0, "None", "None");

  let deser_logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let captured_deser = Arc::clone(&deser_logs);
  let deser_listener = system2.classic().downgrade().function_ref(
    "mbt-deser-debug-listener",
    move |_: Option<&ClassicActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.logger_name() == Some(DESER_LOGGER) {
          captured_deser.lock().unwrap().push(event.message().unwrap_or_default().to_owned());
        }
      }
    },
  );
  system2.classic().event_stream().subscribe(Some(deser_listener.clone()), EventClass::of::<Debug>());

  let mut result = Ok(());
  for row in &rows {
    match row.action.as_str() {
      | "init" => {},
      | "delegatePongFromPing" => {
        actor.tell(Command::Pong);
        events.expect_message(Event::ForwardTo(Tag::Pong));
        events.expect_message(Event::ResponseFrom(Tag::Pong, Command::Pong));
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ResponseFromPong");
      },
      | "handlePongInPong" => {
        actor.tell(Command::Pong);
        events.expect_message(Event::ResponseFrom(Tag::Pong, Command::Pong));
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ResponseFromPong");
      },
      | "delegatePingFromPong" => {
        actor.tell(Command::Ping);
        events.expect_message(Event::ForwardTo(Tag::Ping));
        events.expect_message(Event::ResponseFrom(Tag::Ping, Command::Ping));
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ResponseFromPing");
      },
      | "delegateUnPingableFromPong" => {
        let ctx: &mut dyn ActorContext<Command> = &mut plain;
        drop(ctx.delegate(ping(events.actor_ref().clone()), Command::UnPingable));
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
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ForwardToPing");
        state.unhandled_count = ItfInt::of(unhandled_total);
      },
      | "delegateConsumedFromPong" => {
        let ctx: &mut dyn ActorContext<Command> = &mut plain;
        drop(ctx.delegate(ping(events.actor_ref().clone()), Command::Consumed));
        actor.tell(Command::Consumed);
        events.expect_message(Event::ForwardTo(Tag::Ping));
        let fished = unhandled.fish_for_message(unhandled.remaining_or_default(), "empty unhandled event", |msg| {
          if msg.recipient().path() == *actor.path() && msg.with_message::<Command, _>(|_| ()).is_none() {
            FishingOutcome::Complete
          } else {
            FishingOutcome::Fail(String::from("unexpected unhandled message"))
          }
        });
        unhandled_total += i64::try_from(fished.len()).expect("fished count fits i64");
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ConsumedByPing");
        state.unhandled_count = ItfInt::of(unhandled_total);
      },
      | "delegateFailingFromPing" => {
        actor.tell(Command::Fail);
        events.expect_message(Event::ForwardTo(Tag::Failing));
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ForwardToFailing");
      },
      | "handlePingInPing" => {
        actor.tell(Command::Ping);
        events.expect_message(Event::ResponseFrom(Tag::Ping, Command::Ping));
        state.active_behavior = active_behavior(&actor, &events);
        state.last_event = String::from("ResponseFromPing");
      },
      | "serializeSameSystemRef" => {
        let serialized = ActorRefResolver::get(&system1).to_serialization_format(&ref1);
        assert!(serialized.starts_with("fraktor://sys1/"));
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
          | Ok(text) if text.starts_with("fraktor://sys2/") => String::from("Sys2"),
          | Ok(_) => String::from("Sys1"),
        };
      },
      | "serializeMinimalRefOnOtherSystem" => {
        let serialized = ActorRefResolver::get(&system2).to_serialization_format(&min_ref1);
        state.last_serialized =
          if serialized.starts_with("fraktor://sys2/") { String::from("Sys2") } else { String::from("Rejected") };
      },
      | "resolveInvalidOrForeign" => {
        let resolved = ActorRefResolver::get(&system2).resolve_actor_ref::<String>("fraktor://sys1/system/ref1#bad");
        state.last_resolved =
          if resolved == system2.dead_letters::<String>() { String::from("DeadLetters") } else { String::from("Ref1") };
      },
      | "enableDeserDebug" => {
        system2.classic().event_stream().set_log_level(KernelLogLevel::Debug);
        state.last_event = String::from("DeserDebugOn");
      },
      | "disableDeserDebug" => {
        system2.classic().event_stream().set_log_level(KernelLogLevel::Info);
        state.last_event = String::from("DeserDebugOff");
      },
      | "resolveInvalidPath" => {
        deser_logs.lock().unwrap().clear();
        let resolved = ActorRefResolver::get(&system2).resolve_actor_ref::<String>("dummy/path");
        state.last_resolved =
          if resolved == system2.dead_letters::<String>() { String::from("DeadLetters") } else { String::from("Ref1") };
        state.last_event = take_deser_event(&deser_logs);
      },
      | "resolveForeignPath" => {
        deser_logs.lock().unwrap().clear();
        let foreign_path = system1.path().root().with_child("user").with_child("foo");
        let resolved = system2.classic().resolve_actor_ref(&foreign_path);
        state.last_resolved = if resolved.path() == system2.classic().dead_letters().path() {
          String::from("DeadLetters")
        } else {
          String::from("Empty")
        };
        state.last_event = take_deser_event(&deser_logs);
      },
      | "resolveMissingPath" => {
        deser_logs.lock().unwrap().clear();
        let missing_path = system2.path().root().with_child("user").with_child("missing");
        let resolved = system2.classic().resolve_actor_ref(&missing_path);
        state.last_resolved =
          if resolved.path() == missing_path { String::from("Empty") } else { String::from("DeadLetters") };
        state.last_event = take_deser_event(&deser_logs);
      },
      | other => panic!("unknown action in fixture: {other}"),
    }

    let plain_total = plain.inner.unhandled_messages().len() + plain.consumed_unhandled;
    let plain_count = ItfInt::of(i64::try_from(plain_total).expect("plain count fits i64"));
    if plain_count != row.state.unhandled_count {
      result = diverged(&row.action, row.state.clone(), Observed { unhandled_count: plain_count, ..state });
      break;
    }
    if state != row.state {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state }));
      break;
    }
  }

  system2.classic().event_stream().unsubscribe_all(Some(deser_listener));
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

fn only_run(json: &str) -> (String, Vec<Row>) {
  let mut traces = runs(json);
  assert_eq!(traces.len(), 1, "a mutant fixture holds the one run it breaks");
  traces.remove(0)
}

#[test]
fn typed_context_delegate_resolver_rejects_same_keeps_caller() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_same_keeps_caller_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "delegatePongFromPing",
      observed("Ping", "ResponseFromPong", 0, "None", "None"),
      observed("Pong", "ResponseFromPong", 0, "None", "None"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_unhandled_skips_event() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_unhandled_skips_event_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "delegateUnPingableFromPong",
      observed("Ping", "ForwardToPing", 0, "None", "None"),
      observed("Ping", "ForwardToPing", 1, "None", "None"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_consumed_unhandled_skips_event() {
  let (name, rows) =
    only_run(include_str!("typed_context_delegate_resolver_consumed_unhandled_skips_event_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "delegateConsumedFromPong",
      observed("Ping", "ConsumedByPing", 0, "None", "None"),
      observed("Ping", "ConsumedByPing", 1, "None", "None"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_unhandled_keeps_caller() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_unhandled_keeps_caller_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "delegateUnPingableFromPong",
      observed("Pong", "ForwardToPing", 1, "None", "None"),
      observed("Ping", "ForwardToPing", 1, "None", "None"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_failure_loses_type() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_failure_loses_type_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "delegateFailingFromPing",
      observed("Stopped", "ForwardToFailing", 0, "None", "None"),
      observed("Ping", "ForwardToFailing", 0, "None", "None"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_allows_foreign_cell() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_allows_foreign_cell_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "serializeForeignCellRef",
      observed("Ping", "None", 0, "Sys2", "Ref1"),
      observed("Ping", "None", 0, "Rejected", "Ref1"),
    ),
  );
}

#[test]
fn typed_context_delegate_resolver_rejects_skips_deser_debug_log() {
  let (name, rows) = only_run(include_str!("typed_context_delegate_resolver_skips_deser_debug_log_traces.json"));
  assert_eq!(
    replay(&name, rows),
    diverged(
      "resolveInvalidPath",
      observed("Ping", "DeserDebugSuppressed", 0, "None", "DeadLetters"),
      observed("Ping", "DeserDebugInvalid", 0, "None", "DeadLetters"),
    ),
  );
}
