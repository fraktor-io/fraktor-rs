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

//! Replays `specs/boundary/test_actor_watch_boundary.qnt` on a real test kit (#2410).
//!
//! `watch` and `unwatch` are the methods of [`TestKitBase`]; `send` and
//! `sendStop` tell its test actor a message, and the pilot stops the target
//! of the latter. `stopTestActor` tells it a `PoisonPill`. The targets are
//! children of another test actor, because `stop` leaves a child of a guardian
//! to the guardian, which stops it in a later turn. The system has no thread
//! of its own, so everything waits in the mailbox of the test actor until
//! `drive` runs the system. The compared state is whether the test actor
//! runs, the queue of the test, and the dead letters that carry a request.
//!
//! Each broken version of the model stands for one way to lose the order or a
//! request. The first one is the form before #2410, in which a request did not
//! wait behind the messages of the test.

use std::{collections::BTreeMap, io, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::{AllDeadLetters, DeadLetter},
    supervision::SupervisorStrategy,
    PoisonPill, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::{
  test_actors::echo_actor_props,
  test_kit::{un_watch::UnWatch, watch::Watch, AutoPilot, AutoPilotControl, TestKitBase},
  test_kit_extension::TestKitSettings,
  tests::{assert_invariant_rejects, assert_rejects_mutants, pick, run_mbt, MbtMutant},
};

const SPEC: &str = "specs/boundary/test_actor_watch_boundary.qnt";
const SEED: &str = "0x2410";
const SAMPLES: usize = 200;
const STEPS: usize = 20;
const TARGETS: i64 = 3;

/// A message to the test actor, as the model names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", content = "n")]
enum Asked {
  Plain(i64),
  StopTarget(i64),
  Watch(i64),
  UnWatch(i64),
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TestActorWatchState {
  open: bool,
  actor: Heard,
  letters: Vec<Asked>,
}

/// What the test finds in its queue.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Heard {
  messages: Vec<Asked>,
  notices: BTreeMap<i64, Vec<bool>>,
}

/// Stops the target of an [`Asked::StopTarget`] while the test actor handles
/// it.
struct StopTargets {
  system: WeakActorSystem,
  targets: BTreeMap<i64, ActorRef>,
}

impl AutoPilot for StopTargets {
  fn run(&mut self, _sender: &ActorRef, message: Message) -> AutoPilotControl {
    if let Some(Asked::StopTarget(target)) = message.downcast_ref::<Asked>() {
      self.system.stop(&self.targets[target]);
    }
    AutoPilotControl::KeepRunning
  }
}

struct TestActorWatchDriver {
  kit: TestKitBase,
  /// Hears of every dead letter.
  letters: TestKitBase,
  targets: BTreeMap<i64, ActorRef>,
  system: ActorSystem,
}

impl Default for TestActorWatchDriver {
  fn default() -> Self {
    let mut system = ActorSystem::new("TestActorWatchMbt", Arc::new(ChannelBoundary::new()));
    let kit = |name| TestKitBase::new(&system, TestKitSettings::from_system(&system), Some(name));
    let (watcher, letters, mut parent) = (kit("watcher"), kit("letters"), kit("parent"));
    let mut child = || parent.child_actor_of(echo_actor_props(), None, SupervisorStrategy::stopping_strategy());
    let targets: BTreeMap<_, _> = (1..=TARGETS).map(|target| (target, child())).collect();
    watcher.set_auto_pilot(Box::new(StopTargets { system: system.downgrade(), targets: targets.clone() }));
    system.event_stream().subscribe(Some(letters.test_actor()), EventClass::of::<AllDeadLetters>());
    system.run_until_idle();
    Self { kit: watcher, letters, targets, system }
  }
}

impl Drop for TestActorWatchDriver {
  fn drop(&mut self) {
    self.system.terminate_and_run();
  }
}

impl TestActorWatchDriver {
  fn target(&self, step: &dyn StepView) -> Result<ActorRef> {
    Ok(self.targets[&pick::<i64>(step, "t")?].clone())
  }

  /// Returns the number under which the model knows `target`.
  fn number_of(&self, target: &ActorRef) -> Result<i64> {
    let found = self.targets.iter().find(|(_, known)| *known == target).map(|(number, _)| *number);
    Ok(found.ok_or_else(|| io::Error::other(format!("{target:?} is not a target")))?)
  }

  /// Returns whether the test actor has not ended.
  fn is_open(&self) -> bool {
    !self.system.is_actor_terminated(&self.kit.test_actor())
  }

  /// Returns the request that `message` carries.
  fn request(&self, message: &Message) -> Result<Option<Asked>> {
    if let Some(watch) = message.downcast_ref::<Watch>() {
      return Ok(Some(Asked::Watch(self.number_of(watch.target())?)));
    }
    if let Some(unwatch) = message.downcast_ref::<UnWatch>() {
      return Ok(Some(Asked::UnWatch(self.number_of(unwatch.target())?)));
    }
    Ok(None)
  }
}

impl State<TestActorWatchDriver> for TestActorWatchState {
  fn from_driver(driver: &TestActorWatchDriver) -> Result<Self> {
    let mut heard =
      Heard { messages: Vec::new(), notices: driver.targets.keys().map(|target| (*target, Vec::new())).collect() };
    for received in driver.kit.queue.snapshot() {
      if let Some(terminated) = received.downcast_ref::<Terminated>() {
        let target = driver.number_of(terminated.target())?;
        heard.notices.entry(target).or_default().push(terminated.existence_confirmed());
      } else {
        let unexpected = || io::Error::other(format!("{:?} is in the queue", received.message()));
        heard.messages.push(*received.downcast_ref::<Asked>().ok_or_else(unexpected)?);
      }
    }
    let mut letters = Vec::new();
    for received in driver.letters.queue.snapshot() {
      let Some(letter) = received.downcast_ref::<DeadLetter>() else {
        continue;
      };
      if *letter.recipient() == driver.kit.test_actor() {
        letters.extend(driver.request(letter.message())?);
      }
    }
    Ok(Self { open: driver.is_open(), actor: heard, letters })
  }
}

impl ReplayDriver for TestActorWatchDriver {
  type State = TestActorWatchState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let test_actor = self.kit.test_actor();
    match step.action_taken() {
      | "init" => *self = Self::default(),
      | "send" => test_actor.tell(Asked::Plain(pick(step, "n")?), test_actor.no_sender()),
      | "sendStop" => test_actor.tell(Asked::StopTarget(pick(step, "t")?), test_actor.no_sender()),
      | "watch" => {
        let target = self.target(step)?;
        self.kit.watch(&target);
      },
      | "unwatch" => {
        let target = self.target(step)?;
        self.kit.unwatch(&target);
      },
      | "drive" => self.system.run_until_idle(),
      | "stopTestActor" => test_actor.tell(PoisonPill, test_actor.no_sender()),
      | other => return Err(io::Error::other(format!("unexpected test kit action `{other}`")).into()),
    }
    if !self.is_open() {
      // Nothing waits for a stopped test actor. The run hands over the dead letters.
      self.system.run_until_idle();
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestActorWatchDriver {
  type State = TestActorWatchState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_watch_matches_quint_spec() {
  run_mbt("test_actor_watch_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, TestActorWatchDriver::default())
    .expect("the watches of the test kit follow the model");
}

/// Returns whether only the notices differ.
fn notices_differ(model: &TestActorWatchState, rust: &TestActorWatchState) -> bool {
  model.actor.notices != rust.actor.notices
    && model.actor.messages == rust.actor.messages
    && model.letters == rust.letters
    && model.open == rust.open
}

/// Returns whether only the dead letters differ, by requests that the model
/// has less.
fn letters_are_missing(model: &TestActorWatchState, rust: &TestActorWatchState) -> bool {
  model.letters.len() < rust.letters.len() && model.actor == rust.actor && model.open == rust.open
}

/// Returns whether a request that overtook a message shows in the notices, or
/// one that overtook the `PoisonPill` in the dead letters.
fn a_message_was_overtaken(model: &TestActorWatchState, rust: &TestActorWatchState) -> bool {
  notices_differ(model, rust) || letters_are_missing(model, rust)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_lose_the_order_or_a_request() {
  let mutants = [
    MbtMutant {
      name: "a_request_overtakes_the_messages",
      from: "message: Message): List[Message] = messages.append(message)",
      to: "message: Message): List[Message] =
    if (isRequest(message))
      requestsOf(messages).append(message).concat(messages.select(other => not(isRequest(other))))
    else messages.append(message)",
      at: "drive",
      differs: a_message_was_overtaken,
    },
    MbtMutant {
      name: "a_stopped_test_actor_drops_a_watch",
      from: "= requestsOf([message])",
      to: "= if (message.kind == \"UnWatch\") [message] else []",
      at: "watch",
      differs: letters_are_missing,
    },
    MbtMutant {
      name: "a_test_actor_that_stops_drops_the_waiting_requests",
      from: "= requestsOf(messages)\n",
      to: "= []\n",
      at: "drive",
      differs: letters_are_missing,
    },
    MbtMutant {
      name: "an_unwatch_changes_nothing",
      from: "watching.filter(entry => entry._1 != t)",
      to: "watching",
      at: "drive",
      differs: notices_differ,
    },
  ];
  assert_rejects_mutants::<TestActorWatchDriver>(SPEC, SEED, SAMPLES, STEPS, &mutants);
  for mutant in &mutants {
    assert_invariant_rejects(SPEC, SEED, STEPS, mutant);
  }
}
