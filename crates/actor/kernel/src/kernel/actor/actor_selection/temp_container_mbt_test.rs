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

//! Model-based tests that replay `specs/temp_container.qnt` traces against
//! the selections under `/temp` of a system, via `quint-connect`.
//!
//! Each trace gets a system with a recorder of dead letters and an actor
//! `holder` that keeps the sender of every message it gets, so that the reply
//! address of each ask stays reachable.
//!
//! - `ask`: asks `holder`, and records the reply address it kept.
//! - `finish(k)` and `bugFinish(k)`: tells the reply address of ask `k`
//!   directly, which ends the ask.
//! - `selectName(k)`: a message to `/temp/<name of k>`.
//! - `selectParent(k)` and `bugSelectParent(k)`: `/temp/../temp/<name of k>`.
//! - `selectGrandchild(k)`: `/temp/<name of k>/missing`.
//! - `selectWildcard`, `selectMissing`, `selectContainer`: `/temp/*`,
//!   `/temp/missing` and `/temp`.
//!
//! After each step the system runs until idle. `delivered` is read from what
//! the system did with the selection's message: the ask that ended with it,
//! 0 when a dead letter was published instead, -2 when neither happened, and
//! -1 when the step sent no selection. `pending` is the asks not ended yet.
//! `registered` is the asks whose reply address the system's `/temp` table
//! still finds by its name; `holder` keeps every address alive, so an ended
//! ask is missing from it only when the table let it go.
//!
//! The negative controls replay the spec's broken shapes; the implementation
//! sends both selections to dead letters, so the replay stops on `delivered`.

#![cfg(feature = "blocking-api")]

use crate::kernel::tests::dilated;
use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;
use std::sync::{mpsc, Mutex};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{dead_letter::DeadLetter, Actor, ActorContext, Props},
  event::EventClass,
  message::Message,
  pattern::AskFuture,
  sync::Arc,
  tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt, ChannelBoundary},
  timing::timeout::Timeout,
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/temp_container_contract.qnt";
const SEED: &str = "0x1648";
const SAMPLES: usize = 60;
const STEPS: usize = 10;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TempContainerState {
  started: i64,
  pending: BTreeSet<i64>,
  registered: BTreeSet<i64>,
  delivered: i64,
}

struct Holder {
  senders: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Holder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.senders.lock().expect("the senders are not poisoned").push(context.sender());
    Ok(())
  }
}

struct Ask {
  future: AskFuture,
  address: ActorRef,
  ended: bool,
}

struct World {
  system: ActorSystem,
  holder: ActorRef,
  senders: Arc<Mutex<Vec<ActorRef>>>,
  dead: mpsc::Receiver<()>,
  asks: Vec<Ask>,
  delivered: i64,
}

impl World {
  fn new() -> Result<Self> {
    let mut system = ActorSystem::new("TempContainerMbt", Arc::new(ChannelBoundary::new()));
    let (dead_to, dead) = mpsc::channel();
    let dead_recorder = system.function_ref("deadLetters", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<DeadLetter>() {
        match dead_to.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    assert!(
      system.event_stream().subscribe(Some(dead_recorder), EventClass::of::<DeadLetter>()),
      "the recorder subscribes"
    );
    let senders = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&senders);
    let holder = system
      .actor_of_named(Props::new(move || Holder { senders: Arc::clone(&kept) }), "holder")
      .map_err(|error| io::Error::other(format!("the holder does not start: {error:?}")))?;
    system.run_until_idle();
    let mut world = Self { system, holder, senders, dead, asks: Vec::new(), delivered: -1 };
    world.quiet();
    Ok(world)
  }

  fn ask(&mut self) -> Result {
    let future = self.holder.ask_with_timeout("ask", Timeout::new(dilated(Duration::from_secs(600))));
    self.system.run_until_idle();
    let address = self
      .senders
      .lock()
      .expect("the senders are not poisoned")
      .pop()
      .ok_or_else(|| io::Error::other("the holder kept no reply address"))?;
    self.asks.push(Ask { future, address, ended: false });
    self.quiet();
    Ok(())
  }

  fn ask_at(&self, k: i64) -> Result<&Ask> {
    let index = usize::try_from(k - 1)?;
    self.asks.get(index).ok_or_else(|| io::Error::other(format!("no ask {k}")).into())
  }

  fn finish(&mut self, k: i64) -> Result {
    let address = self.ask_at(k)?.address.clone();
    address.tell("direct", self.system.dead_letters());
    self.system.run_until_idle();
    self.mark_ended();
    self.quiet();
    Ok(())
  }

  fn name_of(&self, k: i64) -> Result<String> {
    Ok(self.ask_at(k)?.address.path().name().to_string())
  }

  fn select(&mut self, path: &str) {
    let selection = self.system.actor_selection_from_string(path);
    selection.tell("selected", self.system.dead_letters());
    self.system.run_until_idle();
    let reached = self.mark_ended();
    let dead = self.dead.try_iter().count();
    self.delivered = match (reached.as_slice(), dead) {
      | ([k], 0) => *k,
      | ([], 1) => 0,
      | ([], 0) => -2,
      | _ => -3,
    };
  }

  /// Marks the asks that ended since the last look, and returns those that
  /// ended with the selection's message.
  fn mark_ended(&mut self) -> Vec<i64> {
    let mut reached = Vec::new();
    for (index, ask) in self.asks.iter_mut().enumerate() {
      if ask.ended || !ask.future.is_completed() {
        continue;
      }
      ask.ended = true;
      let with_selection = ask
        .future
        .try_await_result(Duration::ZERO)
        .ok()
        .is_some_and(|message| message.downcast_ref::<&str>() == Some(&"selected"));
      if with_selection {
        reached.push(i64::try_from(index).unwrap_or(i64::MAX) + 1);
      }
    }
    reached
  }

  /// Forgets the dead letters earlier steps left and marks this step as one
  /// that sent no selection.
  fn quiet(&mut self) {
    while self.dead.try_recv().is_ok() {}
    self.delivered = -1;
  }

  fn registered(&self) -> Result<BTreeSet<i64>> {
    let tree = self.holder.actor_tree().ok_or_else(|| io::Error::other("the holder reaches no actor tree"))?;
    Ok(
      self
        .asks
        .iter()
        .enumerate()
        .filter(|(_, ask)| tree.temp_actor(ask.address.path().name()).is_some())
        .map(|(index, _)| i64::try_from(index).unwrap_or(i64::MAX) + 1)
        .collect(),
    )
  }

  fn pending(&self) -> BTreeSet<i64> {
    self
      .asks
      .iter()
      .enumerate()
      .filter(|(_, ask)| !ask.ended)
      .map(|(index, _)| i64::try_from(index).unwrap_or(i64::MAX) + 1)
      .collect()
  }
}

#[derive(Default)]
struct TempContainerDriver {
  world: Option<World>,
}

impl TempContainerDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }

  fn select_path(&mut self, path: &str) -> Result {
    self.world()?.select(path);
    Ok(())
  }

  fn select_name(&mut self, step: &dyn StepView, path: impl Fn(&str) -> String) -> Result {
    let k = pick_i64(step, "k")?;
    let world = self.world()?;
    let name = world.name_of(k)?;
    world.select(&path(&name));
    Ok(())
  }
}

impl State<TempContainerDriver> for TempContainerState {
  fn from_driver(driver: &TempContainerDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      started: i64::try_from(world.asks.len())?,
      pending: world.pending(),
      registered: world.registered()?,
      delivered: world.delivered,
    })
  }
}

impl ReplayDriver for TempContainerDriver {
  type State = TempContainerState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = Some(World::new()?);
        Ok(())
      },
      | "ask" => self.world()?.ask(),
      | "finish" | "bugFinish" => {
        let k = pick_i64(step, "k")?;
        self.world()?.finish(k)
      },
      | "selectName" => self.select_name(step, |name| format!("/temp/{name}")),
      | "selectParent" | "bugSelectParent" => self.select_name(step, |name| format!("/temp/../temp/{name}")),
      | "selectGrandchild" => self.select_name(step, |name| format!("/temp/{name}/missing")),
      | "selectWildcard" => self.select_path("/temp/*"),
      | "selectMissing" => self.select_path("/temp/missing"),
      | "selectContainer" => self.select_path("/temp"),
      | other => Err(io::Error::other(format!("unexpected temp container action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TempContainerDriver {
  type State = TempContainerState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn temp_container_matches_quint_spec() {
  run_mbt("temp_container_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, TempContainerDriver::default());
}

fn bug_config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("temp_container_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_reach_an_ended_or_walked_address() {
  assert_all_rejected(["stepBugFinish", "stepBugParent"].map(|step| {
    rejected_as_named(
      step,
      TempContainerDriver::default(),
      None,
      |model, rust| model.delivered != rust.delivered || model.registered != rust.registered,
      |observed| {
        if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
          ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(bug_config(step)), observed)
        } else {
          run_test(observed, bug_config(step))
        }
      },
    )
  }));
}
