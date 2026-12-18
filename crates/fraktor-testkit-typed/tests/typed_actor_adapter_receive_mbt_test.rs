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

//! Replays the runs of `crates/fraktor-actor-typed/specs/typed_actor_adapter_receive.qnt`
//! against a typed actor in a real system (#2321): the behavior it keeps on
//! `same` and `unhandled`, the supervisor signal it handles before the next
//! message, the logger it makes on first use, and the child `spawn` returns.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Info, LogEvent},
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  eventstream::UnhandledMessage,
  internal::{context::erased::RewrapBehaviorFn, supervision::SupervisorSignal},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

#[derive(Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl BigInt {
  fn as_u32(&self) -> u32 {
    self.value.parse().expect("valid Quint bigint")
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  behavior_version: BigInt,
  last_handled_by: BigInt,
  last_order: String,
  unhandled_count: BigInt,
  last_logger: String,
  child_delivered: BigInt,
  payload: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  behavior_version: u32,
  last_handled_by: u32,
  last_order: String,
  unhandled_count: u32,
  last_logger: String,
  child_delivered: u32,
  payload: String,
}

impl Row {
  fn observed(&self) -> Observed {
    Observed {
      behavior_version: self.behavior_version.as_u32(),
      last_handled_by: self.last_handled_by.as_u32(),
      last_order: self.last_order.clone(),
      unhandled_count: self.unhandled_count.as_u32(),
      last_logger: self.last_logger.clone(),
      child_delivered: self.child_delivered.as_u32(),
      payload: self.payload.clone(),
    }
  }
}

#[derive(Debug)]
struct Diverged {
  run: String,
  action: String,
  model: Observed,
  actor: Observed,
}

/// The inputs of the actor under replay.
enum Command {
  /// Answers `same`.
  Same,
  /// Answers `unhandled`.
  Unhandled,
  /// Answers the next behavior.
  Replace,
  /// Answers a deferred behavior that builds the next one.
  Deferred,
  /// Sends `Behind` to itself, then has a supervisor signal sent to it.
  SignalBehindMessage,
  /// The message `SignalBehindMessage` sends.
  Behind,
  /// Names its logger `custom`.
  SetLoggerName,
  /// Logs at info.
  Log,
  /// Sends a message to its child, spawning it first.
  TellChild(u32),
  /// Reports the version of its behavior and answers `same`.
  Peek,
}

/// Reports each supervisor signal the actor handles.
struct SignalRecorder(ActorRef<String>);

impl BehaviorInterceptor<Command> for SignalRecorder {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> Result<PartialReceive<Command>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_supervisor_signal(
    &self,
    _ctx: &mut dyn ActorContext<Command>,
    _signal: SupervisorSignal,
    _target: &Behavior<Command>,
    _rewrap: Option<RewrapBehaviorFn<'_, Command>>,
  ) -> Result<Behavior<Command>, ActorError> {
    self.0.tell(String::from("signal"));
    Ok(Behaviors::same())
  }
}

#[derive(Clone)]
struct Env {
  events: ActorRef<String>,
  child: Arc<Mutex<Option<ActorRef<u32>>>>,
}

/// The behavior of version `version`, which reports the version it handles
/// each input with.
fn versioned(version: u32, env: Env) -> Behavior<Command> {
  Behaviors::receive(move |ctx, command| match command {
    | Command::Same => {
      env.events.tell(format!("handled:{version}"));
      Behaviors::same()
    },
    | Command::Unhandled => {
      env.events.tell(format!("handled:{version}"));
      Behaviors::unhandled()
    },
    | Command::Replace => {
      env.events.tell(format!("handled:{version}"));
      versioned(version + 1, env.clone())
    },
    | Command::Deferred => {
      env.events.tell(format!("handled:{version}"));
      let env = env.clone();
      Behaviors::setup(move |_ctx| versioned(version + 1, env.clone()))
    },
    | Command::SignalBehindMessage => {
      ctx.self_ref().tell(Command::Behind);
      let signal = SupervisorSignal::ScheduledRestart { owner_id: u64::from(version) };
      drop(ctx.schedule_supervisor_signal(Duration::ZERO, signal));
      Behaviors::same()
    },
    | Command::Behind => {
      env.events.tell(format!("message:{version}"));
      Behaviors::same()
    },
    | Command::SetLoggerName => {
      ctx.set_logger_name("custom");
      env.events.tell(String::from("ack"));
      Behaviors::same()
    },
    | Command::Log => {
      ctx.log().info("logged");
      env.events.tell(String::from("ack"));
      Behaviors::same()
    },
    | Command::TellChild(n) => {
      let mut slot = env.child.lock().expect("child slot");
      let events = env.events.clone();
      let child = slot.get_or_insert_with(|| {
        ctx.spawn_anonymous(Behaviors::receive_message(move |n: u32| {
          events.tell(format!("child:{n}"));
          Behaviors::same()
        }))
      });
      child.tell(n);
      Behaviors::same()
    },
    | Command::Peek => {
      env.events.tell(format!("version:{version}"));
      Behaviors::same()
    },
  })
}

struct Harness {
  kit: ActorTestKit,
  actor: ActorRef<Command>,
  events: TestProbe<String>,
  unhandled: TestProbe<UnhandledMessage>,
  subscriber: ClassicActorRef,
  loggers: Arc<Mutex<Vec<String>>>,
  state: Observed,
}

fn parse(event: &str, prefix: &str) -> u32 {
  event.strip_prefix(prefix).unwrap_or_else(|| panic!("expected {prefix}<n>, got {event}")).parse().expect("a version")
}

impl Harness {
  fn new(run: &str) -> Self {
    let kit = ActorTestKit::new(&format!("TypedActorAdapterReceive-{run}"));
    let events = kit.create_test_probe::<String>();
    let unhandled = kit.create_unhandled_message_probe();
    let env = Env { events: events.actor_ref().clone(), child: Arc::new(Mutex::new(None)) };
    let recorder = events.actor_ref().clone();
    let actor =
      kit.spawn_named(Behaviors::intercept(move || SignalRecorder(recorder.clone()), versioned(1, env)), "receiving");
    let actor_path = actor.path().to_string();
    let loggers: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&loggers);
    let weak = kit.system().classic().downgrade();
    let subscriber =
      weak.function_ref("mbt-logger-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
        if let Some(event) = message.downcast_ref::<Info>() {
          if event.log_source() == actor_path {
            let name = event.logger_name().map_or_else(|| String::from("default"), str::to_owned);
            captured.lock().expect("loggers").push(name);
          }
        }
      });
    kit.system().classic().event_stream().subscribe(Some(subscriber.clone()), EventClass::of::<Info>());
    let state = Observed {
      behavior_version: 1,
      last_handled_by: 0,
      last_order: String::new(),
      unhandled_count: 0,
      last_logger: String::new(),
      child_delivered: 0,
      payload: String::from("none"),
    };
    Self { kit, actor, events, unhandled, subscriber, loggers, state }
  }

  fn peek_version(&mut self) {
    self.actor.tell(Command::Peek);
    self.state.behavior_version = parse(&self.events.receive_message(), "version:");
  }

  fn message(&mut self, command: Command) {
    self.actor.tell(command);
    self.state.last_handled_by = parse(&self.events.receive_message(), "handled:");
    self.state.payload = String::from("none");
  }

  fn deliver(&mut self, action: &str) {
    let adapters = self.kit.create_test_probe::<ActorRef<u32>>();
    let reply = adapters.actor_ref().clone();
    let ack = self.events.actor_ref().clone();
    let monitor = self.kit.create_test_probe::<String>();
    let observer = monitor.actor_ref().clone();
    let actor = self.kit.spawn(Behaviors::setup(move |ctx| {
      reply.tell(ctx.message_adapter(|n: u32| format!("adapted:{n}")));
      let ack = ack.clone();
      let behavior = Behaviors::receive_message_partial(move |message: String| match message.as_str() {
        | "handle" => {
          ack.tell(message);
          PartialReceive::Handled(Behaviors::same())
        },
        | "consume" => PartialReceive::Handled(Behaviors::unhandled()),
        | _ => PartialReceive::Unhandled(message),
      });
      Behaviors::monitor(observer.clone(), behavior)
    }));
    let adapter = adapters.receive_message();
    let upcast = actor.unsafe_upcast::<String>();
    match action {
      | "handleErased" => {
        upcast.tell(String::from("handle"));
        self.events.expect_message(String::from("handle"));
        self.unhandled.expect_no_message();
        self.state.payload = String::from("none");
        return;
      },
      | "consumeErased" => upcast.tell(String::from("consume")),
      | "declineUpcast" => upcast.tell(String::from("upcast:41")),
      | "declineAdapter" => adapter.tell(42),
      | other => panic!("unknown delivery: {other}"),
    }
    let event = self.unhandled.receive_message();
    self.state.payload = event.with_message::<String, _>(Clone::clone).unwrap_or_else(|| String::from("empty"));
    self.state.unhandled_count += 1;
    self.unhandled.expect_no_message();
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "handleErased" | "consumeErased" | "declineUpcast" | "declineAdapter" => self.deliver(action),
      | "messageSame" => {
        self.message(Command::Same);
        self.unhandled.expect_no_message();
      },
      | "messageUnhandled" => {
        self.message(Command::Unhandled);
        let event = self.unhandled.receive_message();
        assert_eq!(event.with_message::<Command, _>(|_| ()), None);
        self.state.payload = String::from("empty");
        self.unhandled.expect_no_message();
        self.state.unhandled_count += 1;
      },
      | "messageReplace" => self.message(Command::Replace),
      | "messageDeferred" => self.message(Command::Deferred),
      | "signalBehindMessage" => {
        self.actor.tell(Command::SignalBehindMessage);
        let first = self.events.receive_message();
        let second = self.events.receive_message();
        let (signal, message) = match (first.as_str(), second.as_str()) {
          | ("signal", message) => ("signal,message", message.to_owned()),
          | (message, "signal") => ("message,signal", message.to_owned()),
          | other => panic!("expected a signal and a message, got {other:?}"),
        };
        self.state.last_order = signal.to_owned();
        self.state.last_handled_by = parse(&message, "message:");
      },
      | "setLoggerName" => {
        self.actor.tell(Command::SetLoggerName);
        self.events.expect_message(String::from("ack"));
        self.loggers.lock().expect("loggers").clear();
        self.state.last_logger.clear();
      },
      | "logInfo" => {
        self.actor.tell(Command::Log);
        self.events.expect_message(String::from("ack"));
        self.state.last_logger = self.loggers.lock().expect("loggers").last().cloned().unwrap_or_default();
      },
      | "tellChild" => {
        let n = self.state.child_delivered + 1;
        self.actor.tell(Command::TellChild(n));
        assert_eq!(parse(&self.events.receive_message(), "child:"), n);
        self.events.expect_no_message();
        self.state.child_delivered += 1;
      },
      | other => panic!("unmapped Quint action: {other}"),
    }
    if action.starts_with("message") || action == "signalBehindMessage" {
      self.peek_version();
    }
  }

  fn finish(mut self) {
    self.kit.system().classic().event_stream().unsubscribe_all(Some(self.subscriber));
    self.kit.shutdown_test_kit();
  }
}

fn replay(json: &str) -> Result<(), Box<Diverged>> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(json).expect("fixture decodes");
  for (run, rows) in runs {
    assert_eq!(rows.first().map(|row| row.action.as_str()), Some("init"));
    let mut harness = Harness::new(&run);
    for row in &rows {
      harness.step(&row.action);
      if harness.state != row.observed() {
        let actor = harness.state.clone();
        harness.finish();
        return Err(Box::new(Diverged { run, action: row.action.clone(), model: row.observed(), actor }));
      }
    }
    harness.finish();
  }
  Ok(())
}

#[test]
fn typed_actor_adapter_receive_replays_the_runs() {
  if let Err(diverged) = replay(include_str!("typed_actor_adapter_receive_traces.json")) {
    panic!(
      "run {} diverged at {}: the model has {:?}, the actor {:?}",
      diverged.run, diverged.action, diverged.model, diverged.actor
    );
  }
}

#[test]
fn typed_actor_adapter_receive_rejects_a_message_before_pending_signals() {
  let json = include_str!("typed_actor_adapter_receive_message_before_pending_signals_traces.json");
  let diverged = replay(json).expect_err("the actor handles a waiting signal before the next message");
  assert_eq!(diverged.action, "signalBehindMessage");
  assert_eq!(diverged.actor.last_order, "signal,message");
}

#[test]
fn typed_actor_adapter_receive_rejects_same_replacing_the_behavior() {
  let json = include_str!("typed_actor_adapter_receive_same_replaces_the_behavior_traces.json");
  let diverged = replay(json).expect_err("the actor keeps its behavior on same");
  assert_eq!(diverged.action, "messageSame");
  assert_eq!(diverged.actor.behavior_version, 1);
}

#[test]
fn typed_actor_adapter_receive_rejects_unhandled_replacing_the_behavior() {
  let json = include_str!("typed_actor_adapter_receive_unhandled_replaces_the_behavior_traces.json");
  let diverged = replay(json).expect_err("the actor keeps its behavior on unhandled");
  assert_eq!(diverged.action, "messageUnhandled");
  assert_eq!(diverged.actor.behavior_version, 1);
}

#[test]
fn typed_actor_adapter_receive_rejects_a_logger_that_drops_its_name() {
  let json = include_str!("typed_actor_adapter_receive_logger_drops_name_set_before_first_use_traces.json");
  let diverged = replay(json).expect_err("the logger made on first use keeps the name set before");
  assert_eq!(diverged.action, "logInfo");
  assert_eq!(diverged.actor.last_logger, "custom");
}

#[test]
fn typed_actor_adapter_receive_rejects_a_child_reference_that_loses_messages() {
  let json = include_str!("typed_actor_adapter_receive_child_reference_loses_messages_traces.json");
  let diverged = replay(json).expect_err("the child receives what its reference sends");
  assert_eq!(diverged.action, "tellChild");
  assert_eq!(diverged.actor.child_delivered, 1);
}

#[test]
fn typed_actor_adapter_receive_rejects_empty_decline() {
  let json = include_str!("typed_actor_adapter_receive_empty_decline_traces.json");
  let diverged = replay(json).expect_err("a declined payload survives type erasure");
  assert_eq!(diverged.run, "erasedPayloadTest");
  assert_eq!(diverged.action, "declineUpcast");
  assert_eq!(diverged.model.unhandled_count, 2);
  assert_eq!(diverged.model.payload, "empty");
  assert_eq!(diverged.actor.payload, "upcast:41");
  let mut expected = diverged.model;
  expected.payload = String::from("upcast:41");
  assert_eq!(diverged.actor, expected);
}
