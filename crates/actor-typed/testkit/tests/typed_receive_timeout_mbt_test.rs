// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of
//! `crates/actor-typed/kernel/specs/interface/typed_receive_timeout_contract.qnt` on a typed
//! actor of a real system (#2625). The system runs on the test thread with a
//! clock the test moves, so the kernel's receive timeout passes only when a
//! step moves the clock past it. `deadlineRacing` puts the command in the
//! mailbox before it moves the clock, so the `ReceiveTimeout` the kernel
//! sends lands behind the command. The fixtures come from
//! `scripts/quint_fixtures/typed_receive_timeout.py`.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_port::Clock;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
const TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tag {
  A,
  B,
}

impl Tag {
  fn name(self) -> &'static str {
    match self {
      | Self::A => "a",
      | Self::B => "b",
    }
  }
}

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Set(Tag),
  Cancel,
  Ping,
  Stop,
  Timeout(Tag),
}

impl Command {
  fn of(name: &str) -> Self {
    match name {
      | "setA" => Self::Set(Tag::A),
      | "setB" => Self::Set(Tag::B),
      | "cancel" => Self::Cancel,
      | "ping" => Self::Ping,
      | "stop" => Self::Stop,
      | other => panic!("unknown command {other}"),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  alive: bool,
  delivered: Vec<String>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  observed: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

type Log = Arc<Mutex<Vec<String>>>;

fn timeout_actor(log: Log, cancels_on_timeout: bool) -> Behavior<Command> {
  Behaviors::receive(move |context, command: Command| {
    match command {
      | Command::Set(tag) => context.set_receive_timeout(TIMEOUT, Command::Timeout(tag)),
      | Command::Cancel => context.cancel_receive_timeout(),
      | Command::Ping => {},
      | Command::Stop => return Behaviors::stopped(),
      | Command::Timeout(tag) => {
        log.lock().unwrap_or_else(PoisonError::into_inner).push(tag.name().to_owned());
        if cancels_on_timeout {
          context.cancel_receive_timeout();
        }
      },
    }
    Behaviors::same()
  })
}

struct World {
  system: ActorSystem<()>,
  target: ActorRef<Command>,
  clock: ControlledClock,
}

impl World {
  fn new(log: Log, cancels_on_timeout: bool) -> Self {
    let slot: Arc<Mutex<Option<ActorRef<Command>>>> = Arc::default();
    let slot_in_setup = Arc::clone(&slot);
    let guardian: Behavior<()> = Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
      let target = context.spawn(timeout_actor(Arc::clone(&log), cancels_on_timeout), "timeout-target");
      *slot_in_setup.lock().unwrap_or_else(PoisonError::into_inner) = Some(target);
      Behaviors::ignore()
    });
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
    let clock = ControlledClock::default();
    let setup = setup.with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let system = ActorSystem::with_setup(guardian, "TypedReceiveTimeoutMbt", Arc::new(ChannelBoundary::new()), setup);
    system.classic().downgrade().run_until_idle();
    let target = slot.lock().unwrap_or_else(PoisonError::into_inner).take().expect("the guardian spawned the target");
    Self { system, target, clock }
  }

  /// Moves the clock past the timeout the behavior set.
  fn elapse(&self) {
    self.clock.0.fetch_add((TIMEOUT + TICK * 2).as_nanos() as u64, Ordering::SeqCst);
  }

  fn drive(&self) {
    self.system.classic().downgrade().run_until_idle();
  }
}

struct Replay {
  world: Option<World>,
  log: Log,
}

impl Replay {
  fn world(&self) -> &World {
    self.world.as_ref().expect("the actor is spawned")
  }

  fn step(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')').trim_matches('"')),
      | None => (action, ""),
    };
    match name {
      | "init" => {},
      | "spawnActor" => self.world = Some(World::new(Arc::clone(&self.log), argument == "true")),
      | "command" => {
        let world = self.world();
        world.target.tell(Command::of(argument));
        world.drive();
      },
      | "deadline" => {
        let world = self.world();
        world.elapse();
        world.drive();
      },
      | "deadlineRacing" => {
        let world = self.world();
        world.target.tell(Command::of(argument));
        world.elapse();
        world.drive();
      },
      | "staleTimeout" => {
        let world = self.world();
        let classic = world.target.classic_ref().expect("a local actor");
        classic.tell(ReceiveTimeout::new(TIMEOUT), classic.no_sender());
        world.drive();
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let alive =
      self.world.as_ref().is_some_and(|world| !world.target.classic_ref().expect("a local actor").is_terminated());
    Observed { alive, delivered: self.log.lock().unwrap_or_else(PoisonError::into_inner).clone() }
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay { world: None, log: Arc::default() };
  for row in rows {
    replay.step(&row.action);
    let real = replay.observe();
    if real != row.observed {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.observed.clone(), real }));
    }
  }
  Ok(())
}

#[test]
fn typed_receive_timeout_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_receive_timeout_traces.json"));
  assert_eq!(runs.len(), 12, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real actor at `step`, the model having delivered `model` and the actor
// `real`.
fn rejects(json: &str, run: &str, step: &str, model: &[&str], real: &[&str]) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model: broken, real: actual })
        if at == step && broken.delivered == model && actual.delivered == real => {},
      | Ok(()) => panic!("{run}: the actor follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken cancel keeps the message, so the `ReceiveTimeout` queued behind
// it hands the message over. The real actor drops it.
#[test]
fn typed_receive_timeout_rejects_a_cancel_that_keeps_the_message() {
  rejects(
    include_str!("typed_receive_timeout_cancel_keeps_message_traces.json"),
    "cancelRacingDeadlineTest",
    "deadlineRacing(\"cancel\")",
    &["a"],
    &[],
  );
}

// The broken actor hands over the message kept when the timeout passed. The
// real one reads it when it handles the `ReceiveTimeout`.
#[test]
fn typed_receive_timeout_rejects_reading_the_message_when_the_timeout_passes() {
  rejects(
    include_str!("typed_receive_timeout_reads_message_at_firing_traces.json"),
    "setRacingDeadlineTest",
    "deadlineRacing(\"setB\")",
    &["a"],
    &["b"],
  );
}

// The broken actor handles the `ReceiveTimeout` queued behind its stop. The
// real one stops first.
#[test]
fn typed_receive_timeout_rejects_a_stopped_actor_taking_a_queued_timeout() {
  rejects(
    include_str!("typed_receive_timeout_stopped_takes_queued_traces.json"),
    "stopRacingDeadlineTest",
    "deadlineRacing(\"stop\")",
    &["a"],
    &[],
  );
}

// The broken actor ignores the cancel its timeout handler makes. The real one
// keeps no message after it.
#[test]
fn typed_receive_timeout_rejects_ignoring_a_cancel_from_the_timeout_handler() {
  rejects(
    include_str!("typed_receive_timeout_handler_cancel_ignored_traces.json"),
    "cancelFromHandlerTest",
    "staleTimeout",
    &["a", "a"],
    &["a"],
  );
}
