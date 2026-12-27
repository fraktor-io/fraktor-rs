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

//! Model-based tests that replay `specs/fsm_termination.qnt` traces against
//! the termination handler of a real [`Fsm`] actor via `quint-connect`.
//!
//! The machine has the states 1 and 2 and a counter as its data. Its handler
//! records every call. How the actions of the model run on the real system:
//!
//! - `stopFromState`, `stopWithData`, `stopWithReason`, `gotoMissing`, `tick`,
//!   `bump`: the event is sent to the machine and the system runs until idle.
//! - `stopExternally`: `ActorSystem::stop` of the machine, then the system runs
//!   until idle.
//! - `init`: a new system and machine.
//!
//! The compared state: the handler's calls, whether the actor runs, and, while
//! it runs, the state and data its test handle reads. The model's `reason` and
//! `sinceClear` are not observed; the calls show them.

use alloc::{format, vec::Vec};

use spin::Mutex;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::test_support::fsm::FsmHandle;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_mutants, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_termination_contract.qnt";
const TEST_NAME: &str = "fsm_termination_matches_quint_spec";
const SEED: &str = "0x302";
const MAX_SAMPLES: usize = 200;
const MAX_STEPS: usize = 12;

const NORMAL: i64 = 1;
const SHUTDOWN: i64 = 2;
const FAILURE: i64 = 3;
/// The data `stopWithData` names.
const STOP_DATA: i32 = 7;
/// A state with no state function.
const NOWHERE: i32 = 9;

type Calls = Arc<Mutex<Vec<(i64, i64, i64)>>>;

fn reason_code(reason: &FsmStopReason) -> i64 {
  match reason {
    | FsmStopReason::Normal => NORMAL,
    | FsmStopReason::Shutdown => SHUTDOWN,
    | FsmStopReason::Failure(_) => FAILURE,
  }
}

fn machine(context: &mut ActorContext<'_>, calls: Calls, handle: FsmHandle<i32, i32>) -> Fsm<i32, i32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, 0);
  for state in [1, 2] {
    fsm.when(state, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, data: &i32| {
      let Some(&received) = event.downcast_ref::<&'static str>() else {
        return Ok(None);
      };
      match received {
        | "stop" => Ok(Some(FsmState::stop())),
        | "stop-with-data" => Ok(Some(FsmState::stop_with_reason_and_data(FsmStopReason::failure("boom"), STOP_DATA))),
        | "stop-with-reason" => Ok(Some(FsmState::stop_with_reason(FsmStopReason::Shutdown))),
        | "miss" => Ok(Some(FsmState::goto(NOWHERE))),
        | "tick" => Ok(Some(FsmState::goto(3 - state))),
        | "bump" => Ok(Some(FsmState::stay().using((data + 1) % 3))),
        | _ => Ok(None),
      }
    });
  }
  fsm.on_termination(move |_context, reason, state, data| {
    calls.lock().push((reason_code(reason), i64::from(*state), i64::from(*data)));
  });
  fsm.attach_handle(handle);
  fsm
}

/// One system with the machine.
struct World {
  system: ActorSystem,
  fsm: ActorRef,
  handle: FsmHandle<i32, i32>,
  calls: Calls,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("FsmTerminationMbt", Arc::new(ChannelBoundary::new()));
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let handle = FsmHandle::new();
    let (machine_calls, machine_handle) = (calls.clone(), handle.clone());
    let fsm = system
      .actor_of(Props::with_context(move |context| machine(context, machine_calls.clone(), machine_handle.clone())));
    system.run_until_idle();
    Self { system, fsm, handle, calls }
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
  StopFromState,
  StopWithData,
  StopWithReason,
  StopExternally,
  GotoMissing,
  Tick,
  Bump,
}

impl Action {
  fn of(step: &dyn StepView) -> Result<Self> {
    Ok(match step.action_taken() {
      | "init" => Self::Init,
      | "stopFromState" => Self::StopFromState,
      | "stopWithData" => Self::StopWithData,
      | "stopWithReason" => Self::StopWithReason,
      | "stopExternally" => Self::StopExternally,
      | "gotoMissing" => Self::GotoMissing,
      | "tick" => Self::Tick,
      | "bump" => Self::Bump,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    })
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct FsmTerminationState {
  state: i64,
  data: i64,
  alive: bool,
  calls: Vec<(i64, i64, i64)>,
}

struct FsmTerminationDriver {
  world: World,
}

impl Default for FsmTerminationDriver {
  fn default() -> Self {
    Self { world: World::new() }
  }
}

impl FsmTerminationDriver {
  fn apply(&mut self, action: Action) {
    match action {
      | Action::Init => self.world = World::new(),
      | Action::StopFromState => self.world.send("stop"),
      | Action::StopWithData => self.world.send("stop-with-data"),
      | Action::StopWithReason => self.world.send("stop-with-reason"),
      | Action::StopExternally => {
        let fsm = self.world.fsm.clone();
        self.world.system.stop(&fsm);
        self.world.system.run_until_idle();
      },
      | Action::GotoMissing => self.world.send("miss"),
      | Action::Tick => self.world.send("tick"),
      | Action::Bump => self.world.send("bump"),
    }
  }

  fn observe(&self) -> FsmTerminationState {
    let world = &self.world;
    let alive = !world.system.is_actor_terminated(&world.fsm);
    let (state, data) = match (alive, world.handle.state_name(), world.handle.state_data()) {
      | (true, Some(state), Some(data)) => (i64::from(state), i64::from(data)),
      | _ => (-1, -1),
    };
    FsmTerminationState { state, data, alive, calls: world.calls.lock().clone() }
  }
}

impl State<FsmTerminationDriver> for FsmTerminationState {
  fn from_driver(driver: &FsmTerminationDriver) -> Result<Self> {
    Ok(driver.observe())
  }
}

impl ReplayDriver for FsmTerminationDriver {
  type State = FsmTerminationState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.apply(Action::of(step)?);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FsmTerminationDriver {
  type State = FsmTerminationState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_termination_matches_quint_spec() {
  run_mbt(TEST_NAME, SPEC, None, SEED, MAX_SAMPLES, MAX_STEPS, FsmTerminationDriver::default());
}

/// Runs `actions` from a fresh system and returns what the driver observed.
fn observe_after(actions: &[Action]) -> FsmTerminationState {
  let mut driver = FsmTerminationDriver::default();
  for action in actions {
    driver.apply(*action);
  }
  driver.observe()
}

// The input of the model's `missingStateKeepsReasonTest` and of its negative
// control `bugIgnoresGuardTest`.
#[test]
fn a_stop_after_a_missing_state_calls_the_handler_no_more() {
  use Action::*;
  let observed = observe_after(&[GotoMissing]);
  assert!(observed.alive);
  assert_eq!(observed.calls, [(FAILURE, 1, 0)]);
  let observed = observe_after(&[GotoMissing, StopExternally]);
  assert!(!observed.alive);
  assert_eq!(observed.calls, [(FAILURE, 1, 0)]);
}

// The input of the model's `stayRearmsTest` and of its negative control
// `bugKeepsReasonTest`.
#[test]
fn a_stay_after_a_missing_state_rearms_the_handler() {
  use Action::*;
  let observed = observe_after(&[GotoMissing, Bump, StopExternally]);
  assert_eq!(observed.calls, [(FAILURE, 1, 0), (SHUTDOWN, 1, 1)]);
}

// The input of the model's `stopWithDataTest` and of its negative control
// `bugOldDataTest`.
#[test]
fn a_stop_with_data_hands_the_new_data_to_the_handler() {
  use Action::*;
  let observed = observe_after(&[Tick, StopWithData]);
  assert_eq!(observed.calls, [(FAILURE, 2, i64::from(STOP_DATA))]);
  assert!(!observed.alive);
}

// The input of the model's `stopWithReasonTest` and of its negative control
// `bugHandsNormalTest`.
#[test]
fn a_stop_with_reason_hands_that_reason_to_the_handler() {
  use Action::*;
  let observed = observe_after(&[Tick, StopWithReason]);
  assert_eq!(observed.calls, [(SHUTDOWN, 2, 0)]);
  assert!(!observed.alive);
}

// The machine and its handler are released when the system is torn down.
#[test]
fn tearing_the_system_down_releases_the_handler() {
  let driver = FsmTerminationDriver::default();
  let calls = Arc::downgrade(&driver.world.calls);
  drop(driver);
  assert!(calls.upgrade().is_none(), "the handler still holds its calls");
}

type Mutant = TraceMutant<'static, FsmTerminationState>;

// Negative controls: each mutant puts one of the defects the spec names in
// place of the action it breaks, and the real machine rejects its traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_termination_rejects_each_mutant() {
  assert_rejects_mutants(
    TEST_NAME,
    SPEC,
    None,
    (SEED, MAX_SAMPLES, MAX_STEPS),
    &[
      Mutant {
        name: "terminate-ignores-the-recorded-reason",
        from: "action stopExternally = all {",
        to: "action stopExternally = stopExternallyBugIgnoresGuard\n  action stopExternallyFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
      Mutant {
        name: "handler-sees-the-old-data",
        from: "action stopWithData = all {",
        to: "action stopWithData = stopWithDataBugOldData\n  action stopWithDataFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
      Mutant {
        name: "handler-hears-normal-for-a-named-reason",
        from: "action stopWithReason = all {",
        to: "action stopWithReason = stopWithReasonBugHandsNormal\n  action stopWithReasonFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
      Mutant {
        name: "stay-keeps-the-reason",
        from: "action bump = all {",
        to: "action bump = bumpBugKeepsReason\n  action bumpFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
    ],
    FsmTerminationDriver::default,
  );
}
