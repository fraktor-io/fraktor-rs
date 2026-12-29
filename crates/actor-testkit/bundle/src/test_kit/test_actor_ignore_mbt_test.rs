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

//! Model-based tests that replay `specs/interface/test_actor_ignore_contract.qnt` traces against
//! a real [`TestActor`] via `quint-connect`.
//!
//! `send` tells the picked number to a test actor started below `/system`, and
//! `setIgnore` tells it a `SetIgnore` with the picked filter; each step then
//! drives the system until it is idle. The `Reentrant` filter holds a weak
//! handle on the same test actor: it sends `ECHO` to it and installs a filter
//! that drops everything, from inside the filter. The compared state is the
//! queue of the test actor, read under its lock without taking anything.
//!
//! The negative control replays a copy of the spec in which a filter installed
//! from inside the filter applies at once instead of from its place in the
//! mailbox, so `ECHO` is dropped.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::{ActorRef, WeakActorRef},
  actor::actor_system::ActorSystem,
  message::Message,
};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{super::Ignore, spawn};
use crate::{
  test_kit::{set_ignore::SetIgnore, TestActorQueue, TestProbe},
  tests::{assert_rejected_as_named, pick, run_mbt, Mutant},
};

use core::any::Any;
use core::result;
use std::io;
const SPEC: &str = "specs/interface/test_actor_ignore_contract.qnt";
const SEED: &str = "0x1284";
const SAMPLES: usize = 60;
const STEPS: usize = 20;
const ECHO: i64 = 0;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum FilterTag {
  NoFilter,
  DropEven,
  DropAll,
  Reentrant,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TestActorIgnoreState {
  queue: Vec<i64>,
}

struct TestActorIgnoreDriver {
  sender: ActorRef,
  actor: ActorRef,
  queue: Arc<TestActorQueue>,
  runs: usize,
  // The probe keeps the sender's test actor alive for the whole run.
  _probe: TestProbe,
  system: ActorSystem,
}

impl Default for TestActorIgnoreDriver {
  fn default() -> Self {
    let mut system = ActorSystem::new("TestActorIgnoreMbt", Arc::new(ChannelBoundary::new()));
    let probe = TestProbe::with_name(&mut system, "sender");
    let (actor, queue) = spawn(&system, "ignore-0");
    Self { sender: probe.ref_handle(), actor, queue, runs: 0, _probe: probe, system }
  }
}

impl TestActorIgnoreDriver {
  /// Starts a fresh test actor for the next trace.
  fn restart(&mut self) {
    self.runs += 1;
    let (actor, queue) = spawn(&self.system, &format!("ignore-{}", self.runs));
    self.actor = actor;
    self.queue = queue;
  }

  /// Tells `message` to the test actor and drives the system until it is idle.
  fn deliver(&mut self, message: impl Any + Send + Sync) {
    self.actor.tell(message, self.sender.clone());
    self.system.run_until_idle();
  }

  /// The message of `ignoreNoMsg` for `NoFilter`, and that of `ignoreMsg` for
  /// the others.
  fn set_ignore(&self, filter: FilterTag) -> SetIgnore {
    match filter {
      | FilterTag::NoFilter => SetIgnore::none(),
      | FilterTag::DropEven => {
        SetIgnore::new(Box::new(|message| message.downcast_ref::<i64>().is_some_and(|m| m % 2 == 0)))
      },
      | FilterTag::DropAll => SetIgnore::new(Box::new(|_| true)),
      | FilterTag::Reentrant => SetIgnore::new(reentrant(self.actor.downgrade(), self.sender.clone())),
    }
  }
}

/// Sends `ECHO` to the same test actor and installs a filter that drops
/// everything, for every message other than `ECHO`, and keeps the message.
fn reentrant(actor: WeakActorRef, sender: ActorRef) -> Ignore {
  Box::new(move |message: &Message| {
    if message.downcast_ref::<i64>() == Some(&ECHO) {
      return false;
    }
    if let Some(actor) = actor.upgrade() {
      actor.tell(ECHO, sender.clone());
      actor.tell(SetIgnore::new(Box::new(|_| true)), sender.clone());
    }
    false
  })
}

impl State<TestActorIgnoreDriver> for TestActorIgnoreState {
  fn from_driver(driver: &TestActorIgnoreDriver) -> Result<Self> {
    let queue = driver
      .queue
      .snapshot()
      .iter()
      .map(|received| {
        received.downcast_ref::<i64>().copied().ok_or_else(|| io::Error::other("a queued message is not a number"))
      })
      .collect::<result::Result<Vec<_>, _>>()?;
    Ok(Self { queue })
  }
}

impl ReplayDriver for TestActorIgnoreDriver {
  type State = TestActorIgnoreState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.restart(),
      | "send" => self.deliver(pick::<i64>(step, "m")?),
      | "setIgnore" => {
        let set = self.set_ignore(pick::<FilterTag>(step, "f")?);
        self.deliver(set);
      },
      | other => return Err(io::Error::other(format!("unexpected test actor action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestActorIgnoreDriver {
  type State = TestActorIgnoreState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_ignore_matches_quint_spec() {
  run_mbt("test_actor_ignore_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, TestActorIgnoreDriver::default())
    .expect("the ignore filter follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_whose_filter_installs_another_at_once() {
  let mutant = Mutant::new(
    "set_ignore_at_once",
    SPEC,
    "pure def filterAfter(f: Filter, m: int): Filter = f",
    "pure def filterAfter(f: Filter, m: int): Filter = if (f == Reentrant and m != ECHO) DropAll else f",
  );
  // A filter installed from inside the filter applies from its place in the
  // mailbox on, as Pekko's `SetIgnore` does (#1284).
  assert_rejected_as_named(
    "test_actor_ignore_set_ignore_at_once",
    TestActorIgnoreDriver::default(),
    |model, rust| model.queue != rust.queue,
    |observed| run_mbt("test_actor_ignore_set_ignore_at_once", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
