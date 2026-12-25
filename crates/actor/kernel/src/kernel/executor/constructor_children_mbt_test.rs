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

use alloc::{format, vec::Vec};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::assert_rejects_mutants_with_start;
use crate::kernel::tests::pick_bool;
use crate::kernel::tests::run_mbt;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::TraceMutant;
use crate::kernel::tests::UnwindCatcher;

use crate::kernel::actor::supervision::ActorError;
use core::result;
use std::io;
const CHILD_NAME: &str = "worker";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Event {
  Factory(i64),
  ChildRegistered(i64),
  DuplicateRejected(i64),
  ChildStopped(i64),
  PreStarted(i64),
  PostRestarted(i64),
}

#[derive(Clone, Default)]
struct History {
  lifecycle: Vec<Event>,
  parent_stops: Vec<i64>,
  replies: Vec<i64>,
}

impl History {
  fn begin_factory(&mut self) -> i64 {
    let attempt = self.lifecycle.iter().filter(|event| matches!(event, Event::Factory(_))).count() as i64 + 1;
    self.lifecycle.push(Event::Factory(attempt));
    attempt
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  parent_alive: bool,
  child_present: bool,
  lifecycle: Vec<Event>,
  parent_stops: Vec<i64>,
  replies: Vec<i64>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct ModelState {
  obs: Observation,
}

#[derive(Clone)]
struct Ping(ActorRef);

struct Crash;

struct Child {
  attempt: i64,
  history: Arc<Mutex<History>>,
}

impl Actor for Child {
  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.history.lock().lifecycle.push(Event::ChildStopped(self.attempt));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<Ping>() {
      context.tell(&ping.0, self.attempt);
    };
    Ok(())
  }
}

struct Parent {
  attempt: i64,
  history: Arc<Mutex<History>>,
}

impl Parent {
  fn props(duplicate: bool, history: Arc<Mutex<History>>) -> Props {
    Props::with_context(move |context| {
      let attempt = history.lock().begin_factory();
      let child_history = Arc::clone(&history);
      let child = Props::new(move || Child { attempt, history: Arc::clone(&child_history) });
      context.actor_of(child, CHILD_NAME).expect("the constructor must be able to register its child");
      history.lock().lifecycle.push(Event::ChildRegistered(attempt));
      if duplicate && attempt == 1 {
        let result = context.actor_of(Props::empty(), CHILD_NAME);
        assert!(matches!(result, Err(ActorCreationError::InvalidName(_))), "expected a duplicate child name");
        history.lock().lifecycle.push(Event::DuplicateRejected(attempt));
        panic!("duplicate child name inside constructor");
      }
      Self { attempt, history: Arc::clone(&history) }
    })
  }
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    assert!(context.child(CHILD_NAME).is_some(), "the constructor's child must be visible in pre_start");
    self.history.lock().lifecycle.push(Event::PreStarted(self.attempt));
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> result::Result<(), ActorError> {
    self.history.lock().lifecycle.push(Event::PostRestarted(self.attempt));
    self.pre_start(context)?;
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    self.history.lock().parent_stops.push(self.attempt);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    assert!(!message.is::<Crash>(), "restart the constructed parent");
    if let Some(ping) = message.downcast_ref::<Ping>() {
      let child = context.child(CHILD_NAME).expect("the parent must still have its child");
      context.tell(&child, ping.clone());
    };
    Ok(())
  }
}

struct Replay {
  system: ActorSystem,
  supervisor: ActorRef,
  parent: Option<ActorRef>,
  probe: ActorRef,
  history: Arc<Mutex<History>>,
}

impl Replay {
  fn new() -> Self {
    let mut system = ActorSystem::with_failure_catcher(
      "ConstructorChildren",
      Arc::new(ChannelBoundary::new()),
      Arc::new(UnwindCatcher),
    );
    let supervisor = system.actor_of(Props::empty());
    let history = Arc::new(Mutex::new(History::default()));
    let replies = Arc::clone(&history);
    let probe = system.function_ref("replies", move |_: Option<&ActorRef>, message: Message| {
      replies.lock().replies.push(*message.downcast_ref::<i64>().expect("the child replies with its attempt"));
    });
    system.run_until_idle();
    Self { system, supervisor, parent: None, probe, history }
  }

  fn reserve(&mut self, duplicate: bool, retry: bool) {
    let strategy = if retry {
      SupervisorStrategy::one_for_one_restarting_initialization_failures(3)
    } else {
      SupervisorStrategy::default_strategy()
    };
    let props = Parent::props(duplicate, Arc::clone(&self.history));
    let parent = self.system.downgrade().try_spawn_child(&self.supervisor, props, Some("parent"), strategy);
    self.parent = Some(parent.expect("reserve the externally spawned parent"));
  }

  fn parent(&self) -> &ActorRef {
    self.parent.as_ref().expect("reserve must precede messages and stop")
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let (parent_alive, child_present) = replay.parent.as_ref().map_or((false, false), |parent| {
      let child = replay.system.resolve_actor_ref(&parent.path().with_child(CHILD_NAME));
      (!replay.system.is_actor_terminated(parent), !replay.system.is_actor_terminated(&child))
    });
    let History { lifecycle, parent_stops, replies } = replay.history.lock().clone();
    let obs = Observation { parent_alive, child_present, lifecycle, parent_stops, replies };
    Ok(Self { obs })
  }
}

impl ReplayDriver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" | "step" => {
        *self = Self::new();
        return Ok(());
      },
      | "reserve" => {
        self.reserve(pick_bool(step, "duplicate")?, pick_bool(step, "retry")?);
        return Ok(());
      },
      | "complete" => {},
      | "idle" => return Ok(()),
      | "ping" => self.parent().tell(Ping(self.probe.clone()), self.system.dead_letters()),
      | "crash" => self.parent().tell(Crash, self.system.dead_letters()),
      | "stop" => {
        let parent = self.parent().clone();
        self.system.stop(&parent);
      },
      | action => return Err(io::Error::other(format!("unknown constructor_children action: {action}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires the Quint CLI"]
fn replays_constructor_children() {
  run_mbt(
    "constructor_children",
    "../../crates/actor/bundle/specs/interface/constructor_children_contract.qnt",
    None,
    "0x487",
    64,
    8,
    Replay::new(),
  );
}

type Mutant = TraceMutant<'static, ModelState>;

// Negative controls (#857): the completion of the model takes one of the
// defects the spec names, and the real system rejects its traces.
#[test]
#[ignore = "requires the Quint CLI"]
fn constructor_children_rejects_each_mutant() {
  assert_rejects_mutants_with_start(
    "constructor_children",
    "../../crates/actor/bundle/specs/interface/constructor_children_contract.qnt",
    ("0x487", 64, 8),
    &[
      // The parent's constructor cannot create its first child. Every start
      // shows it in the lifecycle; a start that fails on a duplicate name and
      // is not retried also ends the parent in the implementation.
      Mutant {
        name: "reject-first-child",
        from: "action complete = completeUsing(Fixed)",
        to: "action complete = completeUsing(RejectFirstChild)",
        differs: |model, rust| {
          let registered = Event::ChildRegistered(1);
          !model.obs.lifecycle.contains(&registered) && rust.obs.lifecycle.contains(&registered)
        },
      },
      // A failed start that is stopped leaves its child behind.
      Mutant {
        name: "skip-stop-cleanup",
        from: "action complete = completeUsing(Fixed)",
        to: "action complete = completeUsing(SkipStopCleanup)",
        differs: |model, rust| model.obs.child_present != rust.obs.child_present,
      },
      // A retried start runs before the failed attempt's child has gone.
      Mutant {
        name: "retry-before-cleanup",
        from: "action complete = completeUsing(Fixed)",
        to: "action complete = completeUsing(RetryBeforeCleanup)",
        differs: |model, rust| model.obs.lifecycle != rust.obs.lifecycle,
      },
    ],
    |step| matches!(step.action_taken(), "init" | "step"),
    Replay::new,
  );
}
