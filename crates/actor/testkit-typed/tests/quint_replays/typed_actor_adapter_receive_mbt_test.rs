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

//! Replays `typed_actor_adapter_receive.qnt` against a typed actor in a real
//! system (#2321): the behavior it keeps on `same` and `unhandled`, the
//! supervisor signal it handles behind the message that came first (#2492),
//! the logger it makes on first use, and the child `spawn` returns.
//!
//! The clock is manual and the replay runs the system on its own thread until
//! nothing is left, so it sees what each action did without waiting.

use std::{
  io, result,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Info, LogEvent},
    supervision::ActorError,
    UnhandledMessage as ClassicUnhandledMessage,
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
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/typed_actor_adapter_receive_contract.qnt";
const STEPS: usize = 8;

/// Fields of the spec's state that the actor and its system show.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  behavior_version: i64,
  last_handled_by: i64,
  last_order: String,
  unhandled_count: i64,
  last_logger: String,
  child_delivered: i64,
  payload: String,
}

#[derive(Clone)]
struct Record(Arc<Mutex<Observed>>);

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
  TellChild,
  /// Records the version of its behavior and answers `same`.
  Peek,
}

/// Records each supervisor signal the actor handles.
struct SignalRecorder(Record);

impl BehaviorInterceptor<Command> for SignalRecorder {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> result::Result<PartialReceive<Command>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_supervisor_signal(
    &self,
    _ctx: &mut dyn ActorContext<Command>,
    _signal: SupervisorSignal,
    _target: &Behavior<Command>,
    _rewrap: Option<RewrapBehaviorFn<'_, Command>>,
  ) -> result::Result<Behavior<Command>, ActorError> {
    self.0.took("signal");
    Ok(Behaviors::same())
  }
}

impl Record {
  fn new() -> Self {
    Self(Arc::new(Mutex::new(Observed {
      behavior_version: 1,
      last_handled_by: 0,
      last_order: String::new(),
      unhandled_count: 0,
      last_logger: String::new(),
      child_delivered: 0,
      payload: String::from("none"),
    })))
  }

  fn lock(&self) -> MutexGuard<'_, Observed> {
    self.0.lock().expect("no panic holds the record")
  }

  /// Adds `input` to the order in which the actor takes its inputs.
  fn took(&self, input: &str) {
    let order = &mut self.lock().last_order;
    if !order.is_empty() {
      order.push(',');
    }
    order.push_str(input);
  }

  fn handled_by(&self, version: i64) {
    let mut record = self.lock();
    record.last_handled_by = version;
    record.payload = String::from("none");
  }

  /// The behavior of version `version`, which records the version it handles
  /// each input with.
  fn versioned(&self, version: i64) -> Behavior<Command> {
    let record = self.clone();
    let child: Mutex<Option<ActorRef<()>>> = Mutex::default();
    Behaviors::receive(move |ctx, command| {
      match command {
        | Command::Same => record.handled_by(version),
        | Command::Unhandled => {
          record.handled_by(version);
          return Behaviors::unhandled();
        },
        | Command::Replace => {
          record.handled_by(version);
          return record.versioned(version + 1);
        },
        | Command::Deferred => {
          record.handled_by(version);
          let record = record.clone();
          return Behaviors::setup(move |_ctx| record.versioned(version + 1));
        },
        | Command::SignalBehindMessage => {
          record.lock().last_order.clear();
          ctx.self_ref().tell(Command::Behind);
          let signal = SupervisorSignal::ScheduledRestart { owner_id: 0 };
          drop(ctx.schedule_supervisor_signal(Duration::ZERO, signal));
        },
        | Command::Behind => {
          record.took("message");
          record.lock().last_handled_by = version;
        },
        | Command::SetLoggerName => {
          ctx.set_logger_name("custom");
          record.lock().last_logger.clear();
        },
        | Command::Log => ctx.log().info("logged"),
        | Command::TellChild => {
          let mut child = child.lock().expect("child");
          let record = record.clone();
          let child = child.get_or_insert_with(|| {
            ctx.spawn_anonymous(Behaviors::receive_message(move |()| {
              record.lock().child_delivered += 1;
              Behaviors::same()
            }))
          });
          child.tell(());
        },
        | Command::Peek => record.lock().behavior_version = version,
      }
      Behaviors::same()
    })
  }

  /// Hands `handle` and `consume` on as handled, and declines the rest.
  fn declining(&self) -> Behavior<String> {
    let record = self.clone();
    Behaviors::receive_message_partial(move |message: String| match message.as_str() {
      | "handle" => {
        record.lock().payload = String::from("none");
        PartialReceive::Handled(Behaviors::same())
      },
      | "consume" => PartialReceive::Handled(Behaviors::unhandled()),
      | _ => PartialReceive::Unhandled(message),
    })
  }

  /// Records what the system of `kit` publishes: the logs of the actor at
  /// `path`, and the messages that were left unhandled.
  fn listen(&self, kit: &ActorTestKit, path: String) {
    let record = self.clone();
    let system = kit.system().classic();
    let listener = system.downgrade().function_ref("events", move |_: Option<&ClassicActorRef>, event: Message| {
      if let Some(info) = event.downcast_ref::<Info>() {
        // The dead letter listener logs an unhandled message with this source too.
        if info.log_source() == path && info.message() == Some("logged") {
          record.lock().last_logger = info.logger_name().unwrap_or("default").to_owned();
        }
      } else if let Some(unhandled) = event.downcast_ref::<ClassicUnhandledMessage>() {
        let unhandled = UnhandledMessage::from_classic(unhandled.clone());
        let mut record = record.lock();
        record.unhandled_count += 1;
        record.payload = unhandled.with_message(String::clone).unwrap_or_else(|| String::from("empty"));
      }
    });
    for class in [EventClass::of::<Info>(), EventClass::of::<ClassicUnhandledMessage>()] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class), "the system publishes events");
    }
  }
}

struct Run {
  _kit: ActorTestKit,
  time: ManualTime,
  actor: ActorRef<Command>,
  /// An actor that hands its messages through two wrappers, and an adapter to it.
  declining: ActorRef<String>,
  adapter: ActorRef<u32>,
  record: Record,
}

impl Run {
  fn start() -> Self {
    let kit = ActorTestKit::with_setup("TypedActorAdapterReceive", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = Record::new();
    let recorder = record.clone();
    let actor =
      kit.spawn_named(Behaviors::intercept(move || SignalRecorder(recorder.clone()), record.versioned(1)), "receiving");
    record.listen(&kit, actor.path().to_string());
    let adapter = Arc::new(Mutex::new(None));
    let (made, inner) = (Arc::clone(&adapter), record.clone());
    let observer = kit.spawn(Behaviors::ignore::<String>());
    let declining = kit.spawn(Behaviors::setup(move |ctx| {
      *made.lock().expect("adapter") = Some(ctx.message_adapter(|n: u32| format!("adapted:{n}")));
      Behaviors::monitor(observer.clone(), inner.declining())
    }));
    time.time_passes(Duration::ZERO);
    let adapter = adapter.lock().expect("adapter").take().expect("the actor has started");
    Self { _kit: kit, time, actor, declining, adapter, record }
  }

  fn tell(&self, command: Command) {
    self.actor.tell(command);
    self.actor.tell(Command::Peek);
  }

  fn decline(&self, message: &str) {
    self.declining.unsafe_upcast::<String>().tell(message.to_owned());
  }
}

#[derive(Default)]
struct AdapterReceive(Option<Run>);

impl ReplayDriver for AdapterReceive {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "handleErased" => run.decline("handle"),
      | "consumeErased" => run.decline("consume"),
      | "declineUpcast" => run.decline("upcast:41"),
      | "declineAdapter" => run.adapter.tell(42),
      | "messageSame" => run.tell(Command::Same),
      | "messageUnhandled" => run.tell(Command::Unhandled),
      | "messageReplace" => run.tell(Command::Replace),
      | "messageDeferred" => run.tell(Command::Deferred),
      | "signalBehindMessage" => run.tell(Command::SignalBehindMessage),
      | "setLoggerName" => run.tell(Command::SetLoggerName),
      | "logInfo" => run.tell(Command::Log),
      | "tellChild" => run.tell(Command::TellChild),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    run.time.time_passes(Duration::ZERO);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AdapterReceive {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AdapterReceive> for Observed {
  fn from_driver(driver: &AdapterReceive) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.record.lock().clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(AdapterReceive::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("typed_actor_adapter_receive {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("typed_actor_adapter_receive {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_actor_adapter_receive_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected = [
    "consumeErased",
    "declineAdapter",
    "declineUpcast",
    "handleErased",
    "init",
    "logInfo",
    "messageDeferred",
    "messageReplace",
    "messageSame",
    "messageUnhandled",
    "setLoggerName",
    "signalBehindMessage",
    "tellChild",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the actor, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_actor_adapter_receive_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let expected: [(&str, &[Way]); 6] = [
    ("initEmptyDecline", &[("declineAdapter", &["payload"]), ("declineUpcast", &["payload"])]),
    ("initSignalsFirst", &[("signalBehindMessage", &["lastOrder"])]),
    ("initSameReplaces", &[("messageSame", &["behaviorVersion"])]),
    ("initUnhandledReplaces", &[("messageUnhandled", &["behaviorVersion"])]),
    ("initLoggerDropsName", &[("logInfo", &["lastLogger"])]),
    ("initChildLosesMessages", &[("tellChild", &["childDelivered"])]),
  ];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let ways: Vec<Divergence> = ways
      .iter()
      .map(|(action, fields)| ((*action).to_owned(), fields.iter().map(|f| (*f).to_owned()).collect()))
      .collect();
    assert_eq!(found, ways.into_iter().collect(), "`{mutant}` diverges only where its broken rule shows");
  }
}
