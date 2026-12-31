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

//! Model-based tests that replay `specs/selection_incarnation.qnt` traces
//! against the selections of a system, via `quint-connect`.
//!
//! Each trace gets a system with a recorder of dead letters. Incarnation `k`
//! is an actor named `anchor` under the user guardian that creates children
//! `child` and `child2` as it starts; each child reports `k` for every message
//! it gets.
//!
//! - `spawn`: creates the next incarnation of `anchor`.
//! - `spawnDrawingNext`: creates the next incarnation of `anchor`, and draws
//!   the identifier of the one after it before this one creates its children,
//!   as a creation on another thread does (#1952).
//! - `stop`: stops the live incarnation and runs until it terminated.
//! - `makeSelection`: the live incarnation makes
//!   `context.actor_selection_from_string("child")`, which the driver holds.
//! - `sendHeld` and `bugSendHeld`: a message to the held selection.
//! - `sendByUid(k)` and `bugSendByUid(k)`: a message to
//!   `/user/anchor/child#<uid of the child of k>`.
//! - `makeSelectionFromRef(k)`: the driver holds
//!   `ActorSelection::from_path(<handle of k>, "child")`.
//! - `sendDirect(k)`: a message to `ActorSelection::from_path(<handle of k>, "")`.
//! - `sendToParent(k)`, `bugSendToParent(k)` and `bugIdOrderSendToParent(k)`:
//!   a message to
//!   `ActorSelection::from_path(<handle of the child of k>, "..")`.
//! - `sendUpFromMissing` and `bugSendUpFromMissing`: a message to
//!   `ActorSelection::from_path(<resolved /user/anchor/missing>, "..")`.
//! - `identifyWildcardAll(k)`, `identifyWildcardSingle(k)`,
//!   `identifyWildcardFanOutMissing(k)`, `identifyWildcardSingleMissing(k)`,
//!   `identifyParentSibling(k)`, `identifyParentWildcard(k)`,
//!   `identifyMissing`, `identifyDeadLetters` and their `bug` forms:
//!   `Identify` sends exercising `*` / `?`, relative parent `..`, wildcard
//!   fan-out suppression, and `ActorIdentity(None)` (#1883).
//!
//! After each step the system runs until idle. `delivered` is read from what
//! the system did with the last message: the incarnation whose anchor or
//! child got it,
//! 0 when a dead letter was published instead, and -1 when the step sent
//! nothing. The other fields are the driver's own record of the trace.
//!
//! The negative controls replay the spec's broken sends, which reach
//! whichever incarnation holds the path, or the one that drew its identifier
//! before the child; the selection reaches dead letters instead, so the
//! replay stops on `delivered`.

use alloc::{format, string::String, vec::Vec};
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
  actor::{
    actor_selection::ActorSelection, dead_letter::DeadLetter, Actor, ActorContext, ActorIdentity, Identify, Props,
  },
  event::EventClass,
  executor::Executor,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt, ChannelBoundary},
};

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/selection_incarnation_contract.qnt";
const SEED: &str = "0x1434";
const SAMPLES: usize = 60;
const STEPS: usize = 10;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionIncarnationState {
  live: i64,
  held: i64,
  created: i64,
  delivered: i64,
  delivered_count: i64,
  identity_none_count: i64,
  dead_letter_count: i64,
  named: i64,
}

struct Child {
  incarnation: i64,
  received: mpsc::Sender<i64>,
}

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    match self.received.send(self.incarnation) {
      | Ok(()) | Err(_) => {},
    }
    Ok(())
  }
}

struct Anchor {
  incarnation: i64,
  received: mpsc::Sender<i64>,
  children: mpsc::Sender<(ActorRef, ActorRef)>,
  selection: Arc<Mutex<Option<ActorSelection>>>,
}

impl Actor for Anchor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let incarnation = self.incarnation;
    let received = self.received.clone();
    let child = context
      .actor_of(Props::new(move || Child { incarnation, received: received.clone() }), "child")
      .expect("the child name is free");
    let received2 = self.received.clone();
    let child2 = context
      .actor_of(Props::new(move || Child { incarnation, received: received2.clone() }), "child2")
      .expect("the child2 name is free");
    drop(self.children.send((child, child2)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"select") {
      *self.selection.lock().expect("the selection slot is not poisoned") =
        Some(context.actor_selection_from_string("child"));
    } else {
      match self.received.send(self.incarnation) {
        | Ok(()) | Err(_) => {},
      }
    };
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  received_to: mpsc::Sender<i64>,
  received: mpsc::Receiver<i64>,
  dead: mpsc::Receiver<()>,
  identify_reply_to: ActorRef,
  identify_replies: mpsc::Receiver<Option<ActorRef>>,
  selection: Arc<Mutex<Option<ActorSelection>>>,
  child_uids: Vec<i32>,
  anchors: Vec<ActorRef>,
  children: Vec<ActorRef>,
  children2: Vec<ActorRef>,
  live: Option<(i64, ActorRef)>,
  held: Option<(i64, ActorSelection)>,
  delivered: i64,
  delivered_count: i64,
  identity_none_count: i64,
  dead_letter_count: i64,
  named: i64,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("SelectionIncarnationMbt", Arc::new(ChannelBoundary::new()));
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
    let (id_to, identify_replies) = mpsc::channel();
    let identify_reply_to = system.function_ref("identifyReply", move |_: Option<&ActorRef>, message: Message| {
      if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
        drop(id_to.send(identity.actor_ref().cloned()));
      }
    });
    system.run_until_idle();
    let (received_to, received) = mpsc::channel();
    Self {
      system,
      received_to,
      received,
      dead,
      identify_reply_to,
      identify_replies,
      selection: Arc::new(Mutex::new(None)),
      child_uids: Vec::new(),
      anchors: Vec::new(),
      children: Vec::new(),
      children2: Vec::new(),
      live: None,
      held: None,
      delivered: -1,
      delivered_count: -1,
      identity_none_count: 0,
      dead_letter_count: 0,
      named: 0,
    }
  }

  fn spawn(&mut self, draws_next: bool) -> Result {
    let incarnation = i64::try_from(self.child_uids.len())? + 1;
    let (children_to, children) = mpsc::channel();
    let received = self.received_to.clone();
    let selection = Arc::clone(&self.selection);
    let anchor = self
      .system
      .actor_of_named(
        Props::new(move || Anchor {
          incarnation,
          received: received.clone(),
          children: children_to.clone(),
          selection: Arc::clone(&selection),
        }),
        "anchor",
      )
      .map_err(|error| io::Error::other(format!("the anchor does not start: {error:?}")))?;
    if draws_next {
      Executor::lend(self.system.executor_for_test(), |executor| executor.draw_actor_id_ahead(anchor.path()));
    }
    self.system.run_until_idle();
    let (child, child2) = children.try_recv().map_err(|_| io::Error::other("the anchor created no children"))?;
    self.child_uids.push(child.uid());
    self.children.push(child);
    self.children2.push(child2);
    self.anchors.push(anchor.clone());
    self.live = Some((incarnation, anchor));
    self.quiet();
    Ok(())
  }

  fn stop(&mut self) -> Result {
    let (_, anchor) = self.live.take().ok_or_else(|| io::Error::other("no live anchor to stop"))?;
    self.system.stop(&anchor);
    self.system.run_until_idle();
    self.quiet();
    Ok(())
  }

  fn make_selection(&mut self) -> Result {
    let (incarnation, anchor) = self.live.clone().ok_or_else(|| io::Error::other("no live anchor to select"))?;
    anchor.tell("select", anchor.clone());
    self.system.run_until_idle();
    let selection = self
      .selection
      .lock()
      .expect("the selection slot is not poisoned")
      .take()
      .ok_or_else(|| io::Error::other("the anchor made no selection"))?;
    self.held = Some((incarnation, selection));
    self.quiet();
    Ok(())
  }

  fn send_held(&mut self) -> Result {
    let (_, selection) = self.held.clone().ok_or_else(|| io::Error::other("no held selection"))?;
    self.send(&selection, 0);
    Ok(())
  }

  fn make_selection_from_ref(&mut self, incarnation: i64) -> Result {
    let anchor = Self::of_incarnation(&self.anchors, incarnation)?;
    self.held = Some((incarnation, ActorSelection::from_path(anchor, "child")));
    self.quiet();
    Ok(())
  }

  fn send_direct(&mut self, incarnation: i64) -> Result {
    let anchor = Self::of_incarnation(&self.anchors, incarnation)?;
    self.send(&ActorSelection::from_path(anchor, ""), incarnation);
    Ok(())
  }

  fn send_to_parent(&mut self, incarnation: i64) -> Result {
    let child = Self::of_incarnation(&self.children, incarnation)?;
    self.send(&ActorSelection::from_path(child, ".."), incarnation);
    Ok(())
  }

  fn send_up_from_missing(&mut self) {
    let root = self.system.dead_letters().path().parent();
    let missing = self.system.resolve_actor_ref(&root.with_child("user").with_child("anchor").with_child("missing"));
    self.send(&ActorSelection::from_path(missing, ".."), 0);
  }

  fn of_incarnation(handles: &[ActorRef], incarnation: i64) -> Result<ActorRef> {
    let index = usize::try_from(incarnation - 1)?;
    Ok(handles.get(index).cloned().ok_or_else(|| io::Error::other("no such incarnation"))?)
  }

  fn send_by_uid(&mut self, incarnation: i64) -> Result {
    let index = usize::try_from(incarnation - 1)?;
    let uid = self.child_uids.get(index).ok_or_else(|| io::Error::other("no such incarnation"))?;
    let selection = self.system.actor_selection_from_string(&format!("/user/anchor/child#{uid}"));
    self.send(&selection, incarnation);
    Ok(())
  }

  fn identify_from_anchor(&mut self, incarnation: i64, path: &str) -> Result {
    let anchor = Self::of_incarnation(&self.anchors, incarnation)?;
    self.identify(&ActorSelection::from_path(anchor, path), incarnation);
    Ok(())
  }

  fn identify_from_child(&mut self, incarnation: i64, path: &str) -> Result {
    let child = Self::of_incarnation(&self.children, incarnation)?;
    self.identify(&ActorSelection::from_path(child, path), incarnation);
    Ok(())
  }

  fn identify_system_path(&mut self, path: &str) {
    let selection = self.system.actor_selection_from_string(path);
    self.identify(&selection, 0);
  }

  fn incarnation_of(&self, actor: &ActorRef) -> Option<i64> {
    for (idx, ((anchor, child), child2)) in
      self.anchors.iter().zip(self.children.iter()).zip(self.children2.iter()).enumerate()
    {
      if actor == anchor || actor == child || actor == child2 {
        return i64::try_from(idx + 1).ok();
      }
    }
    None
  }

  fn identify(&mut self, selection: &ActorSelection, named: i64) {
    selection.tell(Identify::new(1_u64), self.identify_reply_to.clone());
    self.system.run_until_idle();
    let replies: Vec<Option<ActorRef>> = self.identify_replies.try_iter().collect();
    let dead = self.dead.try_iter().count();
    let mut some_incarnations = Vec::new();
    let mut none_count = 0_i64;
    for reply in replies {
      match reply {
        | Some(actor) => some_incarnations.push(self.incarnation_of(&actor).unwrap_or(-2)),
        | None => none_count += 1,
      }
    }
    self.delivered = match some_incarnations.as_slice() {
      | [] => 0,
      | [first, rest @ ..] if rest.iter().all(|inc| inc == first) => *first,
      | _ => -2,
    };
    self.delivered_count = i64::try_from(some_incarnations.len()).unwrap_or(-2);
    self.identity_none_count = none_count;
    self.dead_letter_count = i64::try_from(dead).unwrap_or(-2);
    self.named = named;
  }

  fn send(&mut self, selection: &ActorSelection, named: i64) {
    let sender = self.system.dead_letters();
    selection.tell("ping", sender);
    self.system.run_until_idle();
    let reached: Vec<i64> = self.received.try_iter().collect();
    let dead = self.dead.try_iter().count();
    self.delivered = match (reached.as_slice(), dead) {
      | ([incarnation], 0) => *incarnation,
      | ([], 1) => 0,
      | _ => -2,
    };
    self.delivered_count = i64::try_from(reached.len()).unwrap_or(-2);
    self.identity_none_count = 0;
    self.dead_letter_count = i64::try_from(dead).unwrap_or(-2);
    self.named = named;
  }

  /// Forgets what earlier steps left on the channels and marks this step as
  /// one that sent nothing.
  fn quiet(&mut self) {
    while self.received.try_recv().is_ok() {}
    while self.dead.try_recv().is_ok() {}
    while self.identify_replies.try_recv().is_ok() {}
    self.delivered = -1;
    self.delivered_count = -1;
    self.identity_none_count = 0;
    self.dead_letter_count = 0;
    self.named = 0;
  }
}

#[derive(Default)]
struct SelectionIncarnationDriver {
  world: Option<World>,
}

impl SelectionIncarnationDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }
}

impl State<SelectionIncarnationDriver> for SelectionIncarnationState {
  fn from_driver(driver: &SelectionIncarnationDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      live: world.live.as_ref().map_or(0, |(incarnation, _)| *incarnation),
      held: world.held.as_ref().map_or(0, |(incarnation, _)| *incarnation),
      created: i64::try_from(world.child_uids.len())?,
      delivered: world.delivered,
      delivered_count: world.delivered_count,
      identity_none_count: world.identity_none_count,
      dead_letter_count: world.dead_letter_count,
      named: world.named,
    })
  }
}

impl ReplayDriver for SelectionIncarnationDriver {
  type State = SelectionIncarnationState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = Some(World::new());
        Ok(())
      },
      | "spawn" => self.world()?.spawn(false),
      | "spawnDrawingNext" => self.world()?.spawn(true),
      | "stop" => self.world()?.stop(),
      | "makeSelection" => self.world()?.make_selection(),
      | "sendHeld" | "bugSendHeld" => self.world()?.send_held(),
      | "sendByUid" | "bugSendByUid" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.send_by_uid(incarnation)
      },
      | "makeSelectionFromRef" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.make_selection_from_ref(incarnation)
      },
      | "sendDirect" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.send_direct(incarnation)
      },
      | "sendUpFromMissing" | "bugSendUpFromMissing" => {
        self.world()?.send_up_from_missing();
        Ok(())
      },
      | "sendToParent" | "bugSendToParent" | "bugIdOrderSendToParent" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.send_to_parent(incarnation)
      },
      | "identifyWildcardAll" | "bugIdentifyWildcardAll" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_anchor(incarnation, "*")
      },
      | "identifyWildcardSingle" | "bugIdentifyWildcardSingleMatchesTwo" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_anchor(incarnation, "child?")
      },
      | "identifyWildcardFanOutMissing" | "bugIdentifyWildcardFanOutRepliesNone" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_anchor(incarnation, "*/missing")
      },
      | "identifyWildcardSingleMissing" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_anchor(incarnation, "child?/missing")
      },
      | "identifyParentSibling" | "bugIdentifyParentSibling" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_child(incarnation, "../child2")
      },
      | "identifyParentWildcard" => {
        let incarnation = pick_i64(step, "k")?;
        self.world()?.identify_from_child(incarnation, "../*")
      },
      | "identifyMissing" | "bugIdentifyMissingPublishesDeadLetter" | "bugIdentifyMissingDrops" => {
        self.world()?.identify_system_path("/user/anchor/missing");
        Ok(())
      },
      | "identifyDeadLetters" => {
        self.world()?.identify_system_path("/deadLetters");
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected selection incarnation action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionIncarnationDriver {
  type State = SelectionIncarnationState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn selection_incarnation_matches_quint_spec() {
  run_mbt(
    "selection_incarnation_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    SelectionIncarnationDriver::default(),
  );
}

fn bug_config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("selection_incarnation_{step}"),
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
fn rust_rejects_traces_that_deliver_to_a_later_incarnation() {
  assert_all_rejected(
    [
      "stepBugHeld",
      "stepBugUid",
      "stepBugParent",
      "stepBugIdOrder",
      "stepBugMissing",
      "stepBugWildcard",
      "stepBugWildcardFanOut",
      "stepBugParentSibling",
      "stepBugIdentifyMissing",
    ]
    .map(|step| {
      rejected_as_named(
        step,
        SelectionIncarnationDriver::default(),
        None,
        |model, rust| {
          model.delivered != rust.delivered
            || model.delivered_count != rust.delivered_count
            || model.identity_none_count != rust.identity_none_count
            || model.dead_letter_count != rust.dead_letter_count
        },
        |observed| {
          if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
            ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(bug_config(step)), observed)
          } else {
            run_test(observed, bug_config(step))
          }
        },
      )
    }),
  );
}
