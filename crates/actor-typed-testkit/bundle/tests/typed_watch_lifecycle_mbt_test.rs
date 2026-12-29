// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of
//! `crates/actor-typed/kernel/specs/interface/typed_watch_lifecycle_contract.qnt` on a real
//! typed watcher and target (#2297). The test kit's system runs on the test
//! thread, so each step tells its messages and then delivers until the
//! system is idle. `stopTargetRacing` delivers only until the target has
//! stopped, so the watcher's `DeathWatchNotification` is still queued when
//! the command is told behind it. The fixtures come from
//! `scripts/quint_fixtures/typed_watch_lifecycle.py`.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestKitSettings};
use serde::Deserialize;

const RACE_LIMIT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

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
  Watch(ActorRef<Stop>),
  WatchWith(ActorRef<Stop>, Tag),
  Unwatch(ActorRef<Stop>),
  StopSelf,
  Notice(Tag),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  alive: bool,
  delivered: Vec<String>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  watcher: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  real: Observed,
}

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, notice: &str) {
  log.lock().unwrap_or_else(PoisonError::into_inner).push(notice.to_owned());
}

fn target_behavior() -> Behavior<Stop> {
  Behaviors::receive(|_, Stop| Behaviors::stopped())
}

fn watcher_behavior(log: Log, handles: bool, rewatch: bool) -> Behavior<Command> {
  let signals = Arc::clone(&log);
  let rewatched = Arc::new(AtomicBool::new(false));
  Behaviors::receive_with_signal(
    move |context, command: Command| match command {
      | Command::Watch(target) => {
        context.watch(&target);
        Behaviors::same()
      },
      | Command::WatchWith(target, tag) => {
        context.watch_with(&target, Command::Notice(tag));
        Behaviors::same()
      },
      | Command::Unwatch(target) => {
        context.unwatch(&target);
        Behaviors::same()
      },
      | Command::StopSelf => Behaviors::stopped(),
      | Command::Notice(tag) => {
        record(&log, tag.name());
        Behaviors::same()
      },
    },
    move |context, signal| match signal {
      | Signal::Terminated(terminated) if handles => {
        record(&signals, "terminated");
        if rewatch && !rewatched.swap(true, Ordering::SeqCst) {
          context.watch(terminated.actor_ref());
        }
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

/// The arguments of an action, `spawnWatcher(true, false)` giving
/// `["true", "false"]`.
fn arguments(action: &str) -> Vec<String> {
  let inner = &action[action.find('(').expect("an argument list") + 1..action.len() - 1];
  inner.split(',').map(|argument| argument.trim().trim_matches('"').to_owned()).collect()
}

/// The real step a mutant's action stands for: the broken model claims the
/// watcher answers that step the way the mutant does.
fn driven(action: &str) -> &str {
  match action {
    | "bugRedefinitionOverwrites(\"watchB\")" => "tell(\"watchB\")",
    | "bugUnwatchKeepsInFlight" => "stopTargetRacing(\"unwatch\")",
    | "bugStoppingWatcherNotified" => "stopTargetRacing(\"stopSelf\")",
    | "bugNoDeathPact" => "stopTarget",
    | real => real,
  }
}

struct Replay {
  kit: ActorTestKit,
  system: WeakActorSystem,
  target: ActorRef<Stop>,
  watcher: Option<ActorRef<Command>>,
  log: Log,
}

impl Replay {
  fn new() -> Self {
    let kit = ActorTestKit::new("TypedWatchLifecycleMbt");
    let system = kit.system().classic().downgrade();
    let target = kit.spawn(target_behavior());
    Self { kit, system, target, watcher: None, log: Arc::default() }
  }

  fn observe(&self) -> Observed {
    let alive = self.watcher.as_ref().is_some_and(|watcher| !is_terminated(watcher));
    Observed { alive, delivered: self.log.lock().unwrap_or_else(PoisonError::into_inner).clone() }
  }

  fn watcher(&self) -> &ActorRef<Command> {
    self.watcher.as_ref().expect("the watcher is spawned")
  }

  fn command(&self, name: &str) -> Command {
    match name {
      | "watch" => Command::Watch(self.target.clone()),
      | "watchA" => Command::WatchWith(self.target.clone(), Tag::A),
      | "watchB" => Command::WatchWith(self.target.clone(), Tag::B),
      | "unwatch" => Command::Unwatch(self.target.clone()),
      | "stopSelf" => Command::StopSelf,
      | other => panic!("unknown watcher command {other}"),
    }
  }

  // Delivers until the target has stopped, and no further.
  fn deliver_until_target_stops(&self) {
    let settings = TestKitSettings::new();
    let deadline = Instant::now() + settings.dilated(RACE_LIMIT);
    while !is_terminated(&self.target) {
      assert!(Instant::now() < deadline, "the target stops");
      if !self.system.run_one() {
        self.system.await_envelope(settings.dilated(POLL));
      }
    }
  }

  fn step(&mut self, action: &str) {
    match driven(action) {
      | "init" => {},
      | spawn if spawn.starts_with("spawnWatcher(") => {
        let arguments = arguments(spawn);
        let behavior = watcher_behavior(Arc::clone(&self.log), arguments[0] == "true", arguments[1] == "true");
        self.watcher = Some(self.kit.spawn(behavior));
      },
      | tell if tell.starts_with("tell(") => self.watcher().tell(self.command(&arguments(tell)[0])),
      | "stopTarget" => self.target.tell(Stop),
      | racing if racing.starts_with("stopTargetRacing(") => {
        self.target.tell(Stop);
        self.deliver_until_target_stops();
        self.watcher().tell(self.command(&arguments(racing)[0]));
      },
      | other => panic!("unmapped Quint action {other}"),
    }
    self.system.run_until_idle();
  }
}

fn is_terminated<T>(actor: &ActorRef<T>) -> bool {
  actor.classic_ref().expect("a local actor").is_terminated()
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new();
  let mut result = Ok(());
  for row in rows {
    replay.step(&row.action);
    let real = replay.observe();
    if real != row.watcher {
      result = Err(Box::new(Diverged { step: row.action.clone(), model: row.watcher.clone(), real }));
      break;
    }
  }
  replay.kit.shutdown_test_kit();
  result
}

#[test]
fn typed_watch_lifecycle_replays_the_selected_runs() {
  let runs = runs(include_str!("typed_watch_lifecycle_traces.json"));
  assert_eq!(runs.len(), 12, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real watcher at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, real }) if at == step && parted(&model, &real) => {},
      | Ok(()) => panic!("{run}: the watcher follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken watcher takes a second registration with another message. The
// real one fails and stops.
#[test]
fn typed_watch_lifecycle_rejects_overwriting_a_registration() {
  rejects(
    include_str!("typed_watch_lifecycle_redefinition_overwrites_traces.json"),
    "bugRedefinitionOverwritesTest",
    "bugRedefinitionOverwrites(\"watchB\")",
    |model, real| model.alive && !real.alive,
  );
}

// The broken unwatch leaves the notification in flight. The real one
// cancels it.
#[test]
fn typed_watch_lifecycle_rejects_delivering_after_unwatch() {
  rejects(
    include_str!("typed_watch_lifecycle_unwatch_keeps_in_flight_traces.json"),
    "bugUnwatchKeepsInFlightTest",
    "bugUnwatchKeepsInFlight",
    |model, real| model.delivered == ["a"] && real.delivered.is_empty(),
  );
}

// The broken watcher takes the notification queued before it stopped. The
// real one stops first.
#[test]
fn typed_watch_lifecycle_rejects_notifying_a_stopping_watcher() {
  rejects(
    include_str!("typed_watch_lifecycle_stopping_watcher_notified_traces.json"),
    "bugStoppingWatcherNotifiedTest",
    "bugStoppingWatcherNotified",
    |model, real| model.delivered == ["terminated"] && real.delivered.is_empty(),
  );
}

// The broken watcher lives on after a `Terminated` it does not handle. The
// real one fails with a death pact.
#[test]
fn typed_watch_lifecycle_rejects_surviving_a_death_pact() {
  rejects(
    include_str!("typed_watch_lifecycle_no_death_pact_traces.json"),
    "bugNoDeathPactTest",
    "bugNoDeathPact",
    |model, real| model.alive && !real.alive,
  );
}
