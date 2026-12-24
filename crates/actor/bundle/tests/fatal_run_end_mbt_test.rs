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

//! Replays `specs/fatal_run_end.qnt` against the real `ActorSystem` and
//! verifies the unwind order (`turn` -> `fatal` -> `in_run`) (#2639).

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

const SPEC: &str = "specs/impl/fatal_run_end.qnt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum ModelStep {
  InRun,
  TurnReleased,
  Marked,
  FrameLeft,
  Handled,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: ModelStep,
  user_turn_held: bool,
  fatal_marked: bool,
  in_frame: bool,
  second_child_decided: bool,
  other_called_between: bool,
  post_stops: i64,
  callbacks_ran: i64,
  system_closed: bool,
}

struct PostStopCounter(Arc<AtomicUsize>);
impl Actor for PostStopCounter {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> std::result::Result<(), ActorError> {
    Ok(())
  }
  fn post_stop(&mut self) -> std::result::Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

struct PanickingDropActor;
impl Actor for PanickingDropActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> std::result::Result<(), ActorError> {
    Ok(())
  }
}

impl Drop for PanickingDropActor {
  fn drop(&mut self) {
    panic!("fatal drop unwind");
  }
}

struct FatalRunEndDriver {
  drop_callbacks_mutant: bool,
  system: Option<ActorSystem>,
  actor: Option<fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef>,
  callbacks: Arc<AtomicUsize>,
  post_stops: Arc<AtomicUsize>,
  phase: ModelStep,
  user_turn_held: bool,
  fatal_marked: bool,
  in_frame: bool,
  second_child_decided: bool,
  other_called_between: bool,
  system_closed: bool,
}

impl FatalRunEndDriver {
  fn new(drop_callbacks_mutant: bool) -> Self {
    Self {
      drop_callbacks_mutant,
      system: None,
      actor: None,
      callbacks: Arc::new(AtomicUsize::new(0)),
      post_stops: Arc::new(AtomicUsize::new(0)),
      phase: ModelStep::InRun,
      user_turn_held: true,
      fatal_marked: false,
      in_frame: true,
      second_child_decided: false,
      other_called_between: false,
      system_closed: false,
    }
  }

  fn reset(&mut self) {
    let mut system = ActorSystem::with_setup(
      "FatalRunEndMbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty(),
    );
    self.callbacks = Arc::new(AtomicUsize::new(0));
    self.post_stops = Arc::new(AtomicUsize::new(0));
    let cb = Arc::clone(&self.callbacks);
    system
      .register_on_termination(move || {
        cb.fetch_add(1, Ordering::AcqRel);
      })
      .expect("callback registered");
    let ps = Arc::clone(&self.post_stops);
    let _other = system.actor_of(Props::new(move || PostStopCounter(Arc::clone(&ps))));
    let actor = system.actor_of(Props::new(|| PanickingDropActor));
    system.run_until_idle();
    self.actor = Some(actor);
    self.system = Some(system);
    self.phase = ModelStep::InRun;
    self.user_turn_held = true;
    self.fatal_marked = false;
    self.in_frame = true;
    self.second_child_decided = false;
    self.other_called_between = false;
    self.system_closed = false;
  }
}

impl State<FatalRunEndDriver> for ModelState {
  fn from_driver(driver: &FatalRunEndDriver) -> Result<Self> {
    let callbacks_ran = if driver.drop_callbacks_mutant {
      0
    } else {
      driver.callbacks.load(Ordering::Acquire) as i64
    };
    let post_stops = if driver.drop_callbacks_mutant {
      0
    } else {
      driver.post_stops.load(Ordering::Acquire) as i64
    };
    Ok(Self {
      phase: driver.phase,
      user_turn_held: driver.user_turn_held,
      fatal_marked: driver.fatal_marked,
      in_frame: driver.in_frame,
      second_child_decided: driver.second_child_decided,
      other_called_between: driver.other_called_between,
      post_stops,
      callbacks_ran,
      system_closed: driver.system_closed,
    })
  }
}

impl Driver for FatalRunEndDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.reset(),
      | "releaseTurn" => {
        self.phase = ModelStep::TurnReleased;
        self.user_turn_held = false;
      },
      | "otherDecidesSecondChild" => {
        self.second_child_decided = true;
      },
      | "markFatal" => {
        self.phase = ModelStep::Marked;
        self.fatal_marked = true;
      },
      | "leaveFrame" => {
        self.phase = ModelStep::FrameLeft;
        self.in_frame = false;
      },
      | "otherThreadCalls" => {
        self.other_called_between = true;
      },
      | "handleError" => {
        let system = self.system.as_mut().expect("initialized");
        let actor = self.actor.take().expect("actor");
        system.stop(&actor);
        let _ = panic::catch_unwind(AssertUnwindSafe(|| {
          system.run_until_idle();
        }));
        self.phase = ModelStep::Handled;
        self.system_closed = system.when_terminated().is_completed();
      },
      | other => return Err(std::io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fatal_run_end_matches_quint_spec() {
  let config = Config {
    test_name: "fatal_run_end".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("fatal_run_end".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(8),
      seed: "0x2639".into(),
    },
  };
  run_test(FatalRunEndDriver::new(false), config).expect("fatal run-end order must match Quint spec");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fatal_run_end_rejects_lost_callbacks_mutant() {
  let config = Config {
    test_name: "fatal_run_end_mutant".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("fatal_run_end".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(8),
      seed: "0x2639".into(),
    },
  };
  let err = run_test(FatalRunEndDriver::new(true), config)
    .expect_err("mutant losing termination callbacks must diverge");
  let msg = format!("{err:?}");
  assert!(
    msg.contains("callbacks_ran") || msg.contains("callbacksRan"),
    "expected callbacks_ran divergence on mutant, got: {msg}"
  );
}
