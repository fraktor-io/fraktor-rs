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

//! Model-based tests that replay `specs/selection_forward_and_elements.qnt`
//! traces against [`ActorSelection::forward`], [`ActorSelection::from_elements`],
//! and [`ActorSelection::to_serialization_format`] via `quint-connect`.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::result;
use std::io;
use std::sync::mpsc;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Driver;
use quint_connect::Result;
use quint_connect::State;
use quint_connect::Step;
use serde::Deserialize;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_mutants_at;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::TraceMutant;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/selection_forward_and_elements_contract.qnt";
const SEED: &str = "0x1303";
const SAMPLES: usize = 40;
const STEPS: usize = 8;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionForwardState {
  delivered: String,
  senders: String,
  serialized: String,
  from_path_matches: bool,
}

#[derive(Clone, Copy)]
struct Payload;

struct ForwardRequest(ActorSelection);

struct Relay;

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<ForwardRequest>() {
      request.0.forward(Message::new(Payload), context);
    }
    Ok(())
  }
}

struct Origin;

impl Actor for Origin {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

struct Worker {
  tag: &'static str,
  reached: mpsc::Sender<(&'static str, ActorRef)>,
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Payload>() {
      drop(self.reached.send((self.tag, context.sender())));
    }
    Ok(())
  }
}

struct ParentActor {
  reached: mpsc::Sender<(&'static str, ActorRef)>,
  w1_slot: mpsc::Sender<ActorRef>,
}

impl Actor for ParentActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let w1_tx = self.reached.clone();
    let w1 =
      context.actor_of(Props::new(move || Worker { tag: "w1", reached: w1_tx.clone() }), "w1").expect("w1 starts");
    drop(self.w1_slot.send(w1));

    let w2_tx = self.reached.clone();
    context.actor_of(Props::new(move || Worker { tag: "w2", reached: w2_tx.clone() }), "w2").expect("w2 starts");

    let other_tx = self.reached.clone();
    context
      .actor_of(Props::new(move || Worker { tag: "other", reached: other_tx.clone() }), "other")
      .expect("other starts");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

struct DeadLetterObserver {
  dead_senders: mpsc::Sender<ActorRef>,
}

impl Actor for DeadLetterObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      if letter.message().is::<Payload>() {
        drop(self.dead_senders.send(letter.sender().clone()));
      }
    }
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  root: ActorRef,
  origin: ActorRef,
  relay: ActorRef,
  parent: ActorRef,
  w1: ActorRef,
  reached: mpsc::Receiver<(&'static str, ActorRef)>,
  dead: mpsc::Receiver<ActorRef>,
  delivered: String,
  senders: String,
  serialized: String,
  from_path_matches: bool,
}

impl World {
  fn new() -> Result<Self> {
    let mut system = ActorSystem::new("SelectionForwardSpec", Arc::new(ChannelBoundary::new()));
    let (reached_tx, reached) = mpsc::channel();
    let (dead_tx, dead) = mpsc::channel();
    let (w1_tx, w1_rx) = mpsc::channel();

    let observer = system.actor_of(Props::new(move || DeadLetterObserver { dead_senders: dead_tx.clone() }));
    if !system.event_stream().subscribe(Some(observer), EventClass::of::<DeadLetter>()) {
      return Err(io::Error::other("dead-letter observer did not subscribe").into());
    }

    let origin = system
      .actor_of_named(Props::new(|| Origin), "origin")
      .map_err(|err| io::Error::other(format!("origin failed to start: {err:?}")))?;
    let relay = system
      .actor_of_named(Props::new(|| Relay), "relay")
      .map_err(|err| io::Error::other(format!("relay failed to start: {err:?}")))?;
    let parent = system
      .actor_of_named(Props::new(move || ParentActor { reached: reached_tx.clone(), w1_slot: w1_tx.clone() }), "parent")
      .map_err(|err| io::Error::other(format!("parent failed to start: {err:?}")))?;
    system.run_until_idle();

    let w1 = w1_rx.try_recv().map_err(|_| io::Error::other("w1 child reference was not recorded"))?;
    let root_path =
      ActorPath::from_string("fraktor://SelectionForwardSpec/").ok_or_else(|| io::Error::other("root path invalid"))?;
    let root = system.resolve_actor_ref(&root_path);

    Ok(Self {
      system,
      root,
      origin,
      relay,
      parent,
      w1,
      reached,
      dead,
      delivered: String::from("none"),
      senders: String::from("none"),
      serialized: String::new(),
      from_path_matches: true,
    })
  }

  fn sender_tag(&self, sender: &ActorRef) -> &'static str {
    if sender == &self.origin {
      "origin"
    } else if sender == &self.relay {
      "relay"
    } else {
      "other"
    }
  }

  fn dispatch_forward(&mut self, selection: &ActorSelection) -> (String, String) {
    while self.reached.try_recv().is_ok() {}
    while self.dead.try_recv().is_ok() {}

    self.relay.tell(ForwardRequest(selection.clone()), self.origin.clone());
    self.system.run_until_idle();

    let mut hits: Vec<(&'static str, &'static str)> = Vec::new();
    while let Ok((target, sender)) = self.reached.try_recv() {
      hits.push((target, self.sender_tag(&sender)));
    }
    let mut dead_senders: Vec<&'static str> = Vec::new();
    while let Ok(sender) = self.dead.try_recv() {
      dead_senders.push(self.sender_tag(&sender));
    }
    if !hits.is_empty() && !dead_senders.is_empty() {
      hits.sort_by_key(|(target, _)| *target);
      let delivered = hits.iter().map(|(target, _)| *target).collect::<Vec<_>>().join(",");
      let senders = hits.iter().map(|(_, sender)| *sender).collect::<Vec<_>>().join(",");
      return (format!("{delivered}+deadLetters"), format!("{senders}+{}", dead_senders.join(",")));
    }
    if !hits.is_empty() {
      hits.sort_by_key(|(target, _)| *target);
      let delivered = hits.iter().map(|(target, _)| *target).collect::<Vec<_>>().join(",");
      let senders = hits.iter().map(|(_, sender)| *sender).collect::<Vec<_>>().join(",");
      return (delivered, senders);
    }
    if !dead_senders.is_empty() {
      return (String::from("deadLetters"), dead_senders.join(","));
    }

    (String::from("none"), String::from("none"))
  }

  fn record_forward(&mut self, anchor: ActorRef, elements: &[&str], equivalent_path: &str) {
    let from_elements = ActorSelection::from_elements(anchor.clone(), elements);
    let from_path = ActorSelection::from_path(anchor, equivalent_path);

    let (elem_delivered, elem_senders) = self.dispatch_forward(&from_elements);
    let (path_delivered, path_senders) = self.dispatch_forward(&from_path);

    let elem_serialized = from_elements.to_serialization_format();
    let path_serialized = from_path.to_serialization_format();

    self.delivered = elem_delivered;
    self.senders = elem_senders;
    self.serialized = elem_serialized;
    self.from_path_matches = from_elements == from_path
      && self.delivered == path_delivered
      && self.senders == path_senders
      && self.serialized == path_serialized;
  }
}

#[derive(Default)]
struct SelectionForwardDriver {
  world: Option<World>,
}

impl SelectionForwardDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }
}

impl State<SelectionForwardDriver> for SelectionForwardState {
  fn from_driver(driver: &SelectionForwardDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      delivered: world.delivered.clone(),
      senders: world.senders.clone(),
      serialized: world.serialized.clone(),
      from_path_matches: world.from_path_matches,
    })
  }
}

impl ReplayDriver for SelectionForwardDriver {
  type State = SelectionForwardState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = Some(World::new()?);
        Ok(())
      },
      | "forwardEmpty" => {
        let world = self.world()?;
        let anchor = world.w1.clone();
        world.record_forward(anchor, &["", ""], "///");
        Ok(())
      },
      | "forwardChildName" => {
        let world = self.world()?;
        let anchor = world.parent.clone();
        world.record_forward(anchor, &["w1"], "w1");
        Ok(())
      },
      | "forwardWildcard" | "bugForwardReplacesSenderWithRelay" => {
        let world = self.world()?;
        let anchor = world.parent.clone();
        world.record_forward(anchor, &["w*"], "w*");
        Ok(())
      },
      | "forwardParentChild" => {
        let world = self.world()?;
        let anchor = world.w1.clone();
        world.record_forward(anchor, &["..", "other"], "../other");
        Ok(())
      },
      | "forwardParentWildcard" | "bugFromElementsDivergesFromPath" | "bugSerializationDropsElements" => {
        let world = self.world()?;
        let anchor = world.w1.clone();
        world.record_forward(anchor, &["", "..", "", "w*", ""], "//..///w*/");
        Ok(())
      },
      | "forwardFromRoot" => {
        let world = self.world()?;
        let anchor = world.root.clone();
        world.record_forward(anchor, &["user", "parent", "w?"], "/user/parent/w?");
        Ok(())
      },
      | "forwardMissing" => {
        let world = self.world()?;
        let anchor = world.parent.clone();
        world.record_forward(anchor, &["missing"], "missing");
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected selection_forward_and_elements action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionForwardDriver {
  type State = SelectionForwardState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn selection_forward_and_elements_matches_quint_spec() {
  run_mbt(
    "selection_forward_and_elements_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    SelectionForwardDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_broken_forward_elements_and_serialization() {
  assert_rejects_mutants_at(
    "selection_forward_and_elements_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        TraceMutant {
          name: "forward_replaces_sender_with_relay",
          from: "forwardWildcard,",
          to: "bugForwardReplacesSenderWithRelay,",
          differs: |model: &SelectionForwardState, rust: &SelectionForwardState| {
            model.senders == "relay,relay" && rust.senders == "origin,origin"
          },
        },
        "bugForwardReplacesSenderWithRelay",
      ),
      (
        TraceMutant {
          name: "from_elements_diverges_from_path",
          from: "forwardParentWildcard,",
          to: "bugFromElementsDivergesFromPath,",
          differs: |model: &SelectionForwardState, rust: &SelectionForwardState| {
            !model.from_path_matches && model.delivered == "w1" && rust.from_path_matches && rust.delivered == "w1,w2"
          },
        },
        "bugFromElementsDivergesFromPath",
      ),
      (
        TraceMutant {
          name: "serialization_drops_elements",
          from: "forwardParentWildcard,",
          to: "bugSerializationDropsElements,",
          differs: |model: &SelectionForwardState, rust: &SelectionForwardState| {
            model.serialized == "fraktor://SelectionForwardSpec/user/parent/w1"
              && rust.serialized == "fraktor://SelectionForwardSpec/user/parent/w1/../w*"
          },
        },
        "bugSerializationDropsElements",
      ),
    ],
    SelectionForwardDriver::default,
  );
}
