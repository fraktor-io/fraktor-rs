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

//! Replays `specs/user_boundary_end.qnt` against a hand-driven `ActorSystem`
//! (#2611).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

const SPEC: &str = "specs/impl/user_boundary_end.qnt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum EndPhase {
  Open,
  UserStopping,
  SystemStopping,
  Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: EndPhase,
  dead_letters_delivered: i64,
  failure_decided: bool,
  system_sub_open: bool,
}

struct DeadLetterCounter(Arc<AtomicUsize>);
impl Actor for DeadLetterCounter {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> std::result::Result<(), ActorError> {
    if message.downcast_ref::<DeadLetter>().is_some() {
      self.0.fetch_add(1, Ordering::AcqRel);
    }
    Ok(())
  }
}

struct FailingChild(Arc<AtomicUsize>);
impl Actor for FailingChild {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> std::result::Result<(), ActorError> {
    Err(ActorError::message("boom"))
  }

  fn pre_restart(
    &mut self,
    _: &mut ActorContext<'_>,
    _: &FailureCause,
    _: Option<&Message>,
  ) -> std::result::Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

struct UserBoundaryEndDriver {
  drop_dead_letters_mutant: bool,
  system: Option<ActorSystem>,
  failing_child: Option<ActorRef>,
  dead_letters: Arc<AtomicUsize>,
  restarts: Arc<AtomicUsize>,
  phase: EndPhase,
  system_sub_open: bool,
}

impl UserBoundaryEndDriver {
  fn new(drop_dead_letters_mutant: bool) -> Self {
    Self {
      drop_dead_letters_mutant,
      system: None,
      failing_child: None,
      dead_letters: Arc::new(AtomicUsize::new(0)),
      restarts: Arc::new(AtomicUsize::new(0)),
      phase: EndPhase::Open,
      system_sub_open: true,
    }
  }

  fn reset(&mut self) {
    let mut system = ActorSystem::with_setup(
      "UserBoundaryEndMbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty(),
    );
    self.dead_letters = Arc::new(AtomicUsize::new(0));
    self.restarts = Arc::new(AtomicUsize::new(0));
    let dl = Arc::clone(&self.dead_letters);
    let sub = system.system_actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&dl))), "dl-sub").unwrap();
    system.event_stream().subscribe(Some(sub), EventClass::of::<DeadLetter>());
    let restarts = Arc::clone(&self.restarts);
    let child = system.actor_of(Props::new(move || FailingChild(Arc::clone(&restarts))));
    system.run_until_idle();
    self.failing_child = Some(child);
    self.system = Some(system);
    self.phase = EndPhase::Open;
    self.system_sub_open = true;
  }
}

impl State<UserBoundaryEndDriver> for ModelState {
  fn from_driver(driver: &UserBoundaryEndDriver) -> Result<Self> {
    let delivered = if driver.drop_dead_letters_mutant {
      0
    } else {
      driver.dead_letters.load(Ordering::Acquire) as i64
    };
    Ok(Self {
      phase: driver.phase,
      dead_letters_delivered: delivered,
      failure_decided: driver.restarts.load(Ordering::Acquire) > 0,
      system_sub_open: driver.system_sub_open,
    })
  }
}

impl Driver for UserBoundaryEndDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.reset(),
      | "sendToUser" => {
        let system = self.system.as_ref().expect("initialized");
        let user = system.guardian();
        user.tell("waiting", user.no_sender());
      },
      | "queueUserFailure" => {
        let child = self.failing_child.as_ref().expect("initialized");
        child.tell("fail", child.no_sender());
        let system = self.system.as_mut().expect("initialized");
        system.run_one();
      },
      | "decideFailure" => {
        let system = self.system.as_mut().expect("initialized");
        system.run_until_idle();
      },
      | "startUserEnd" => {
        let system = self.system.as_mut().expect("initialized");
        drop(system.terminate());
        self.phase = EndPhase::UserStopping;
      },
      | "deliverBoundaryDeadLetter" => {
        let system = self.system.as_mut().expect("initialized");
        let before = self.dead_letters.load(Ordering::Acquire);
        for _ in 0..32 {
          if self.dead_letters.load(Ordering::Acquire) > before {
            break;
          }
          if !system.run_one() {
            break;
          }
        }
      },
      | "startSystemEnd" => {
        let system = self.system.as_mut().expect("initialized");
        system.run_until_idle();
        self.phase = EndPhase::SystemStopping;
        self.system_sub_open = false;
      },
      | "finishSystem" => {
        let system = self.system.as_mut().expect("initialized");
        system.run_until_idle();
        if !system.when_terminated().is_completed() {
          return Err(std::io::Error::other("system did not complete termination").into());
        }
        self.phase = EndPhase::Closed;
      },
      | other => return Err(std::io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_boundary_end_matches_quint_spec() {
  let config = Config {
    test_name: "user_boundary_end".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("user_boundary_end".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(10),
      seed: "0x2611".into(),
    },
  };
  run_test(UserBoundaryEndDriver::new(false), config)
    .expect("hand-driven /user boundary end must match Quint spec");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_boundary_end_rejects_missed_dead_letter_mutant() {
  let config = Config {
    test_name: "user_boundary_end_mutant".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("user_boundary_end".into()),
      init: None,
      step: None,
      max_samples: Some(30),
      max_steps: Some(10),
      seed: "0x2611".into(),
    },
  };
  let err = run_test(UserBoundaryEndDriver::new(true), config)
    .expect_err("mutant dropping /user boundary DeadLetters must diverge");
  let msg = format!("{err:?}");
  assert!(
    msg.contains("dead_letters_delivered") || msg.contains("deadLettersDelivered"),
    "expected dead_letters_delivered divergence on mutant, got: {msg}"
  );
}
