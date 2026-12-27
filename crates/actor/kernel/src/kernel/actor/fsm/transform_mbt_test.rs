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

//! Model-based tests that replay `specs/fsm_transform.qnt` traces against a
//! real [`Fsm`] whose state 0 runs `Fsm::transform(func).using(and_then)`
//! (#1659).
//!
//! `func` answers `stay` to `go` and leaves every other event; `and_then`
//! turns every answer into `goto(1)` and counts its calls; a later state
//! function of state 0 counts the events it answers. State 1 stays.
//!
//! The compared state: the state the test handle reads, and the two counts.

use alloc::format;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use portable_atomic::{AtomicI64, Ordering};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::test_support::fsm::FsmHandle;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_mutants, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_transform_contract.qnt";
const TEST_NAME: &str = "fsm_transform_matches_quint_spec";
const SEED: &str = "0x1659";
const MAX_SAMPLES: usize = 100;
const MAX_STEPS: usize = 8;

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

fn machine(
  context: &mut ActorContext<'_>,
  and_then_calls: Arc<AtomicI64>,
  fell_through: Arc<AtomicI64>,
  handle: FsmHandle<i32, i32>,
) -> Fsm<i32, i32> {
  let mut fsm: Fsm<i32, i32> = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(
    0,
    Fsm::transform(|_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
      let Some(received) = word(event) else {
        return Ok(None);
      };
      match received {
        | "go" => Ok(Some(FsmState::stay())),
        | _ => Ok(None),
      }
    })
    .using(move |_state| {
      and_then_calls.fetch_add(1, Ordering::SeqCst);
      FsmState::goto(1)
    }),
  );
  fsm.when(0, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
    fell_through.fetch_add(1, Ordering::SeqCst);
    Ok(Some(FsmState::stay()))
  });
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
    Ok(Some(FsmState::stay()))
  });
  fsm.attach_handle(handle);
  fsm
}

struct World {
  system: ActorSystem,
  fsm: ActorRef,
  handle: FsmHandle<i32, i32>,
  and_then_calls: Arc<AtomicI64>,
  fell_through: Arc<AtomicI64>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("FsmTransformMbt", Arc::new(ChannelBoundary::new()));
    let and_then_calls = Arc::new(AtomicI64::new(0));
    let fell_through = Arc::new(AtomicI64::new(0));
    let handle = FsmHandle::new();
    let (calls, fell, machine_handle) = (and_then_calls.clone(), fell_through.clone(), handle.clone());
    let fsm = system.actor_of(Props::with_context(move |context| {
      machine(context, calls.clone(), fell.clone(), machine_handle.clone())
    }));
    system.run_until_idle();
    Self { system, fsm, handle, and_then_calls, fell_through }
  }

  fn send(&mut self, event: &'static str) {
    self.fsm.tell(event, self.system.dead_letters());
    self.system.run_until_idle();
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
  Init,
  SendGo,
  SendOther,
}

impl Action {
  fn of(step: &dyn StepView) -> Result<Self> {
    Ok(match step.action_taken() {
      | "init" => Self::Init,
      | "sendGo" => Self::SendGo,
      | "sendOther" => Self::SendOther,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    })
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FsmTransformState {
  state: i64,
  and_then_calls: i64,
  fell_through: i64,
}

struct FsmTransformDriver {
  world: World,
}

impl Default for FsmTransformDriver {
  fn default() -> Self {
    Self { world: World::new() }
  }
}

impl FsmTransformDriver {
  fn apply(&mut self, action: Action) {
    match action {
      | Action::Init => self.world = World::new(),
      | Action::SendGo => self.world.send("go"),
      | Action::SendOther => self.world.send("other"),
    }
  }

  fn observe(&self) -> FsmTransformState {
    let world = &self.world;
    FsmTransformState {
      state: world.handle.state_name().map_or(-1, i64::from),
      and_then_calls: world.and_then_calls.load(Ordering::SeqCst),
      fell_through: world.fell_through.load(Ordering::SeqCst),
    }
  }
}

impl State<FsmTransformDriver> for FsmTransformState {
  fn from_driver(driver: &FsmTransformDriver) -> Result<Self> {
    Ok(driver.observe())
  }
}

impl ReplayDriver for FsmTransformDriver {
  type State = FsmTransformState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.apply(Action::of(step)?);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FsmTransformDriver {
  type State = FsmTransformState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transform_matches_quint_spec() {
  run_mbt(TEST_NAME, SPEC, None, SEED, MAX_SAMPLES, MAX_STEPS, FsmTransformDriver::default());
}

fn observe_after(actions: &[Action]) -> FsmTransformState {
  let mut driver = FsmTransformDriver::default();
  for action in actions {
    driver.apply(*action);
  }
  driver.observe()
}

// The input of the model's `goIsTransformedTest` and of its negative
// control `bugIgnoresAndThenTest`.
#[test]
fn go_is_transformed_into_the_move_to_one() {
  assert_eq!(observe_after(&[Action::SendGo]), FsmTransformState { state: 1, and_then_calls: 1, fell_through: 0 });
}

// The input of the model's `unhandledFallsThroughTest` and of its negative
// control `bugCallsAndThenTest`.
#[test]
fn an_unhandled_event_falls_through_without_and_then() {
  let observed = observe_after(&[Action::SendOther]);
  assert_eq!(observed, FsmTransformState { state: 0, and_then_calls: 0, fell_through: 1 });
}

type Mutant = TraceMutant<'static, FsmTransformState>;

// Negative controls: each mutant puts one of the defects the spec names in
// place of the action it breaks, and the real machine rejects its traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transform_rejects_each_mutant() {
  assert_rejects_mutants(
    TEST_NAME,
    SPEC,
    None,
    (SEED, MAX_SAMPLES, MAX_STEPS),
    &[
      Mutant {
        name: "and-then-runs-for-an-unhandled-event",
        from: "action sendOther = all {",
        to: "action sendOther = sendOtherBugCallsAndThen\n  action sendOtherFixed = all {",
        differs: |model, rust| model != rust,
      },
      Mutant {
        name: "using-drops-and-then",
        from: "action sendGo = all {",
        to: "action sendGo = sendGoBugIgnoresAndThen\n  action sendGoFixed = all {",
        differs: |model, rust| model != rust,
      },
    ],
    FsmTransformDriver::default,
  );
}
