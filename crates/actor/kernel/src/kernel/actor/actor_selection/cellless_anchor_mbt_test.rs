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

//! Model-based tests that replay `specs/selection_cellless_anchor.qnt`
//! traces against the selections of a system, via `quint-connect`.
//!
//! Each trace gets a system with a recorder of dead letters, a parent
//! `/user/p` with a child `c`, and an askee `/user/askee` that reports the
//! sender of what it gets.
//!
//! - `ask` and `answer`: the driver asks the askee, keeps the reply address
//!   the askee saw, and answers it with a plain message.
//! - `addFunction`: the parent creates a function reference that reports the
//!   selections it gets.
//! - `selectFromReply` and `bugSelectFromReply`: a message to
//!   `ActorSelection::from_path(<reply address>, "x/y")`.
//! - `selectFromFunction`, `selectUpFromFunction` and their `bug` forms:
//!   `"x"` and `".."` from the function reference.
//! - `selectThroughFunction` and `bugSelectThroughFunction`:
//!   `"<name of the function reference>/y"` from the parent.
//! - `selectFromDeadLetters`, `selectFromEmpty` and `selectChildOfCell`:
//!   `"x"` from dead letters and from the resolved `/user/p/missing`, and
//!   `"c"` from the parent.
//!
//! After each send the system runs until idle, and `delivered` names the one
//! place that got the message: the pending ask completed with the selection,
//! the function reference, the parent, the child, or a dead letter;
//! "dropped" when none did. The negative controls replay the spec's broken
//! sends; the selection reaches the reference instead, so the replay stops
//! on `delivered`.

use alloc::{format, string::String, vec::Vec};
use core::time::Duration;
use std::sync::mpsc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::{
    actor_selection::{ActorSelection, ActorSelectionMessage},
    dead_letter::DeadLetter,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  executor::Executor,
  message::Message,
  pattern::AskFuture,
  routing::{scatter_gather::ScatterGatherFirstCompletedRoutingLogic, Routee, RoutingLogic},
  sync::Arc,
  tests::{assert_all_rejected, rejected_as_named, run_mbt, ChannelBoundary},
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
use core::time;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/selection_cellless_anchor_contract.qnt";
const SEED: &str = "0x1919";
const SAMPLES: usize = 60;
const STEPS: usize = 10;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionCelllessAnchorState {
  reply: i64,
  function: i64,
  scatter_routee: i64,
  delivered: String,
}

struct Tagged {
  tag: &'static str,
  child: Option<Props>,
  reached: mpsc::Sender<&'static str>,
}

impl Actor for Tagged {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if let Some(child) = self.child.clone() {
      context.actor_of(child, "c").expect("the child name is free");
    };
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    match self.reached.send(self.tag) {
      | Ok(()) | Err(_) => {},
    }
    Ok(())
  }
}

struct Askee {
  senders: mpsc::Sender<ActorRef>,
}

impl Actor for Askee {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    drop(self.senders.send(context.sender()));
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  parent: ActorRef,
  askee: ActorRef,
  senders: mpsc::Receiver<ActorRef>,
  reached_to: mpsc::Sender<&'static str>,
  reached: mpsc::Receiver<&'static str>,
  dead: mpsc::Receiver<()>,
  reply_address: Option<ActorRef>,
  pending: Option<AskFuture>,
  answered: i64,
  function: Option<ActorRef>,
  scatter_routee: i64,
  delivered: String,
}

impl World {
  fn new() -> Result<Self> {
    let mut system = ActorSystem::new("SelectionCelllessAnchorMbt", Arc::new(ChannelBoundary::new()));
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
    let (reached_to, reached) = mpsc::channel();
    let child_reached = reached_to.clone();
    let child = Props::new(move || Tagged { tag: "child", child: None, reached: child_reached.clone() });
    let parent_reached = reached_to.clone();
    let parent = system
      .actor_of_named(
        Props::new(move || Tagged { tag: "parent", child: Some(child.clone()), reached: parent_reached.clone() }),
        "p",
      )
      .map_err(|error| io::Error::other(format!("the parent does not start: {error:?}")))?;
    let (senders_to, senders) = mpsc::channel();
    let askee = system
      .actor_of_named(Props::new(move || Askee { senders: senders_to.clone() }), "askee")
      .map_err(|error| io::Error::other(format!("the askee does not start: {error:?}")))?;
    system.run_until_idle();
    let mut world = Self {
      system,
      parent,
      askee,
      senders,
      reached_to,
      reached,
      dead,
      reply_address: None,
      pending: None,
      answered: 0,
      function: None,
      scatter_routee: 0,
      delivered: String::from("none"),
    };
    world.quiet();
    Ok(world)
  }

  fn ask(&mut self) -> Result {
    self.pending = Some(self.askee.ask("question"));
    self.system.run_until_idle();
    self.reply_address = Some(self.senders.try_recv().map_err(|_| io::Error::other("the askee saw no reply address"))?);
    self.quiet();
    Ok(())
  }

  fn answer(&mut self) -> Result {
    let reply_address = self.reply_address.clone().ok_or_else(|| io::Error::other("no reply address"))?;
    reply_address.tell("answer", self.askee.clone());
    self.system.run_until_idle();
    let pending = self.pending.take().ok_or_else(|| io::Error::other("no pending ask"))?;
    if !pending.is_completed() {
      return Err(io::Error::other("the answer did not complete the ask").into());
    }
    self.answered = 2;
    self.quiet();
    Ok(())
  }

  fn add_function(&mut self) {
    let reached = self.reached_to.clone();
    let function = Executor::lend(self.system.executor_for_test(), |executor| {
      executor.add_function_ref(&self.parent, move |_, message: Message| {
        if message.is::<ActorSelectionMessage>() {
          match reached.send("function") {
            | Ok(()) | Err(_) => {},
          }
        }
      })
    });
    self.function = Some(function.as_actor_ref());
    self.quiet();
  }

  fn select_scatter_gather(&mut self) {
    let logic = ScatterGatherFirstCompletedRoutingLogic::new(Duration::from_secs(1));
    let selected = logic.select(&Message::new("question"), &[Routee::NoRoutee]);
    self.scatter_routee = match selected {
      | SelectedRoutee::Owned(Routee::Custom(_)) => 1,
      | SelectedRoutee::Owned(Routee::ActorRef(_)) => 2,
      | _ => 0,
    };
    self.quiet();
  }

  fn function(&self) -> Result<ActorRef> {
    Ok(self.function.clone().ok_or_else(|| io::Error::other("no function reference"))?)
  }

  fn select(&mut self, anchor: ActorRef, path: &str) {
    ActorSelection::from_path(anchor, path).tell("ping", self.askee.clone());
    self.system.run_until_idle();
    let mut places: Vec<&'static str> = self.reached.try_iter().collect();
    places.extend(self.dead.try_iter().map(|()| "deadLetters"));
    let completed = self.pending.as_ref().is_some_and(AskFuture::is_completed);
    if completed {
      let answer = self.pending.take().and_then(|pending| pending.try_await_result(time::Duration::ZERO).ok());
      if answer.is_some_and(|message| message.is::<ActorSelectionMessage>()) {
        places.push("reply");
      }
      self.answered = 2;
    }
    self.delivered = match places.as_slice() {
      | [] => String::from("dropped"),
      | [place] => String::from(*place),
      | _ => format!("{places:?}"),
    };
  }

  /// Forgets what earlier steps left on the channels and marks this step as
  /// one that sent nothing.
  fn quiet(&mut self) {
    while self.reached.try_recv().is_ok() {}
    while self.dead.try_recv().is_ok() {}
    self.delivered = String::from("none");
  }

  fn reply(&self) -> i64 {
    if self.pending.is_some() {
      1
    } else {
      self.answered
    }
  }
}

#[derive(Default)]
struct SelectionCelllessAnchorDriver {
  world: Option<World>,
}

impl SelectionCelllessAnchorDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }
}

impl State<SelectionCelllessAnchorDriver> for SelectionCelllessAnchorState {
  fn from_driver(driver: &SelectionCelllessAnchorDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      reply: world.reply(),
      function: i64::from(world.function.is_some()),
      scatter_routee: world.scatter_routee,
      delivered: world.delivered.clone(),
    })
  }
}

impl ReplayDriver for SelectionCelllessAnchorDriver {
  type State = SelectionCelllessAnchorState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = Some(World::new()?);
        Ok(())
      },
      | "ask" => self.world()?.ask(),
      | "answer" => self.world()?.answer(),
      | "addFunction" => {
        self.world()?.add_function();
        Ok(())
      },
      | "selectScatterGather" | "bugSelectScatterGatherAsRef" => {
        self.world()?.select_scatter_gather();
        Ok(())
      },
      | "bugSelectFromScatterGather" => {
        // Scatter-gather routee is a `Routee::Custom`, never an `ActorRef`, so
        // no selection can be started from it.
        self.world()?.quiet();
        Ok(())
      },
      | "selectFromReply" | "bugSelectFromReply" => {
        let world = self.world()?;
        let reply_address = world.reply_address.clone().ok_or_else(|| io::Error::other("no reply address"))?;
        world.select(reply_address, "x/y");
        Ok(())
      },
      | "selectFromFunction" | "bugSelectFromFunction" => {
        let world = self.world()?;
        let function = world.function()?;
        world.select(function, "x");
        Ok(())
      },
      | "selectUpFromFunction" | "bugSelectUpFromFunction" => {
        let world = self.world()?;
        let function = world.function()?;
        world.select(function, "..");
        Ok(())
      },
      | "selectThroughFunction" | "bugSelectThroughFunction" => {
        let world = self.world()?;
        let path = format!("{}/y", world.function()?.path().name());
        let parent = world.parent.clone();
        world.select(parent, &path);
        Ok(())
      },
      | "selectFromDeadLetters" => {
        let world = self.world()?;
        let dead_letters = world.system.dead_letters();
        world.select(dead_letters, "x");
        Ok(())
      },
      | "selectFromEmpty" => {
        let world = self.world()?;
        let missing = world.system.resolve_actor_ref(&world.parent.path().with_child("missing"));
        world.select(missing, "x");
        Ok(())
      },
      | "selectChildOfCell" => {
        let world = self.world()?;
        let parent = world.parent.clone();
        world.select(parent, "c");
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected selection action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionCelllessAnchorDriver {
  type State = SelectionCelllessAnchorState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn selection_cellless_anchor_matches_quint_spec() {
  run_mbt(
    "selection_cellless_anchor_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    SelectionCelllessAnchorDriver::default(),
  );
}

fn bug_config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("selection_cellless_anchor_{step}"),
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
fn rust_rejects_traces_that_drop_or_walk_past_a_cellless_anchor() {
  assert_all_rejected(["stepBugReply", "stepBugFunction", "stepBugScatterGather"].map(|step| {
    rejected_as_named(
      step,
      SelectionCelllessAnchorDriver::default(),
      None,
      |model, rust| model.delivered != rust.delivered || model.scatter_routee != rust.scatter_routee,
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
