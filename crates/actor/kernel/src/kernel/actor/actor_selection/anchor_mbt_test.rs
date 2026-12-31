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

//! Model-based tests that replay `specs/selection_anchor.qnt` traces against
//! `ActorSystem::actor_selection_from_string` and
//! `ActorContext::actor_selection_from_string` via `quint-connect`.

use alloc::format;
use alloc::string::String;
use core::result;
use std::io;
use std::sync::mpsc;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Driver;
use quint_connect::Result;
use quint_connect::State;
use quint_connect::Step;
use serde::Deserialize;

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

const SEED: &str = "0x0166";
const SAMPLES: usize = 40;
const STEPS: usize = 8;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionAnchorState {
  anchor: String,
  elements: String,
  delivered: String,
}

struct SelectChildRequest;

struct Tagged {
  tag: &'static str,
  child: Option<Props>,
  reached: mpsc::Sender<&'static str>,
  context_selections: Option<mpsc::Sender<ActorSelection>>,
}

impl Actor for Tagged {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if let Some(child) = self.child.clone() {
      context.actor_of(child, "c21").expect("c21 starts");
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<SelectChildRequest>().is_some() {
      if let Some(tx) = &self.context_selections {
        let selection = context.actor_selection_from_string("c21");
        drop(tx.send(selection));
      }
      return Ok(());
    }
    match self.reached.send(self.tag) {
      | Ok(()) | Err(_) => {},
    }
    Ok(())
  }
}

struct DeadLetterObserver {
  dead_letters: ActorRef,
  delivered: mpsc::Sender<&'static str>,
}

impl Actor for DeadLetterObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let tag = if letter.recipient() == &self.dead_letters { "deadLetters" } else { "wrongRoot" };
      match self.delivered.send(tag) {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  c2: ActorRef,
  reached: mpsc::Receiver<&'static str>,
  dead: mpsc::Receiver<&'static str>,
  context_selections: mpsc::Receiver<ActorSelection>,
  anchor: String,
  elements: String,
  delivered: String,
}

impl World {
  fn new() -> Result<Self> {
    let mut system = ActorSystem::new("ActorSelectionSpec", Arc::new(ChannelBoundary::new()));
    let (reached_tx, reached) = mpsc::channel();
    let (dead_tx, dead) = mpsc::channel();
    let (sel_tx, context_selections) = mpsc::channel();

    let dead_letters = system.dead_letters();
    let observer = system.actor_of(Props::new(move || DeadLetterObserver {
      dead_letters: dead_letters.clone(),
      delivered: dead_tx.clone(),
    }));
    if !system.event_stream().subscribe(Some(observer), EventClass::of::<DeadLetter>()) {
      return Err(io::Error::other("dead-letter observer did not subscribe").into());
    }

    let child_tx = reached_tx.clone();
    let c21_props =
      Props::new(move || Tagged { tag: "c21", child: None, reached: child_tx.clone(), context_selections: None });
    let c2 = system
      .actor_of_named(
        Props::new(move || Tagged {
          tag: "c2",
          child: Some(c21_props.clone()),
          reached: reached_tx.clone(),
          context_selections: Some(sel_tx.clone()),
        }),
        "c2",
      )
      .map_err(|err| io::Error::other(format!("c2 failed to start: {err:?}")))?;
    system.run_until_idle();

    Ok(Self {
      system,
      c2,
      reached,
      dead,
      context_selections,
      anchor: String::from("none"),
      elements: String::new(),
      delivered: String::from("none"),
    })
  }

  fn record_selection(&mut self, selection: &ActorSelection) {
    while self.reached.try_recv().is_ok() {}
    while self.dead.try_recv().is_ok() {}

    self.anchor = if selection.anchor() == &self.system.dead_letters() {
      String::from("deadLetters")
    } else if selection.anchor() == &self.c2 {
      String::from("lookupRoot")
    } else if selection.anchor().path().is_root() {
      String::from("rootGuardian")
    } else {
      String::from("other")
    };
    self.elements = selection.path().elements().join("/");

    selection.tell("ping", self.system.dead_letters());
    self.system.run_until_idle();

    self.delivered = match (self.reached.try_recv().ok(), self.dead.try_recv().ok()) {
      | (Some(tag), None) => String::from(tag),
      | (None, Some(tag)) => String::from(tag),
      | _ => String::from("none"),
    };
  }

  fn select_from_context_c2(&mut self) -> Result {
    self.c2.tell(SelectChildRequest, self.system.dead_letters());
    self.system.run_until_idle();
    let selection = self.context_selections.try_recv().map_err(|_| io::Error::other("no selection from c2 context"))?;
    self.record_selection(&selection);
    Ok(())
  }
}

#[derive(Default)]
struct SelectionAnchorDriver {
  world: Option<World>,
}

impl SelectionAnchorDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init").into())
  }
}

impl State<SelectionAnchorDriver> for SelectionAnchorState {
  fn from_driver(driver: &SelectionAnchorDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self { anchor: world.anchor.clone(), elements: world.elements.clone(), delivered: world.delivered.clone() })
  }
}

impl ReplayDriver for SelectionAnchorDriver {
  type State = SelectionAnchorState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.world = Some(World::new()?);
        Ok(())
      },
      | "selectRelativeEmpty" => {
        let world = self.world()?;
        let selection = ActorSelection::from_path(world.system.dead_letters(), "");
        world.record_selection(&selection);
        Ok(())
      },
      | "selectRelativeRoot" => {
        let world = self.world()?;
        let selection = world.system.actor_selection_from_string("/user/c2");
        world.record_selection(&selection);
        Ok(())
      },
      | "selectRelativeChild" => self.world()?.select_from_context_c2(),
      | "selectAbsoluteLocal" => {
        let world = self.world()?;
        let selection = world.system.actor_selection_from_string("fraktor://ActorSelectionSpec/user/c2");
        world.record_selection(&selection);
        Ok(())
      },
      | "selectAbsoluteForeignEmpty" | "bugSelectForeignAtRoot" => {
        let world = self.world()?;
        let selection = world.system.actor_selection_from_string("pekko://system@1.2.3.4:2552");
        world.record_selection(&selection);
        Ok(())
      },
      | "selectAbsoluteForeignPath" => {
        let world = self.world()?;
        let selection = world.system.actor_selection_from_string("pekko://OtherSystem/user/c2");
        world.record_selection(&selection);
        Ok(())
      },
      | "selectUnparseable" => {
        let world = self.world()?;
        let selection = world.system.actor_selection_from_string("pekko://");
        world.record_selection(&selection);
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected selection_anchor action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SelectionAnchorDriver {
  type State = SelectionAnchorState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn selection_anchor_matches_quint_spec() {
  run_mbt(
    "selection_anchor_matches_quint_spec",
    "../../crates/actor/kernel/specs/interface/selection_anchor_contract.qnt",
    None,
    SEED,
    SAMPLES,
    STEPS,
    SelectionAnchorDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_foreign_address_anchored_at_root() {
  assert_rejects_mutants_at(
    "selection_anchor_matches_quint_spec",
    "../../crates/actor/kernel/specs/interface/selection_anchor_contract.qnt",
    None,
    (SEED, SAMPLES, STEPS),
    &[(
      TraceMutant {
        name: "foreign_address_anchored_at_root",
        from: "selectAbsoluteForeignEmpty,",
        to: "bugSelectForeignAtRoot,",
        differs: |model: &SelectionAnchorState, rust: &SelectionAnchorState| {
          model.anchor == "rootGuardian"
            && model.delivered == "wrongRoot"
            && rust.anchor == "deadLetters"
            && rust.delivered == "deadLetters"
        },
      },
      "bugSelectForeignAtRoot",
    )],
    SelectionAnchorDriver::default,
  );
}
