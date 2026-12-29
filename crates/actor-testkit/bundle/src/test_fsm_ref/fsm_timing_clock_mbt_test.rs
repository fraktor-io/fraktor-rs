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

//! Replays the runs of `fsm_timing_replay` in
//! `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` that have a clock, with
//! `quint-connect`. The machine stands behind a [`TestFsmRef`], and its timers
//! are on the wheel of its system. The other runs are in
//! `fsm_timing_mbt_test.rs`.
//!
//! The message of `startTimedPoisonPill` is a real `PoisonPill`. The FSM sends
//! it without a mark (`FSM.scala:142-145`), so no generation protects the
//! machine: a reservation that was cancelled too late stops the actor.
//! `cancelInFailingHandler` has a handler that cancels the timer, moves the
//! clock past the deadline of the timer, and fails.

use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmTimeout, FsmView};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::{ActorContext, PoisonPill};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::traced_system_test::{failure_named, failure_of, ManualClock, TracedSystem, HANDLER_FAILURE};
use crate::test_fsm_ref::TestFsmRef;
use crate::tests::{assert_rejects_run_mutants, pick, replay_mbt, RunMutant, Traces};

const SPEC: &str = "../../actor/kernel/specs/interface/fsm_timing_contract.qnt";
const RUNS: &str = "fsm_timing_replay";
const NAMES: [&str; 2] = ["a", "b"];
const DEFAULT_TICK_MS: u64 = 10;
/// The state timeout that states 1 and 2 have by default. No run reaches it.
const DEFAULT: Duration = Duration::from_millis(1_000_000_000);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Override {
  OverrideAfter,
  OverrideInfinite,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Site {
  ReceiveHandler,
  TestTransition,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Repeat {
  FixedDelay,
  FixedRate,
}

/// The variables of the spec that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  alive: bool,
  state: i64,
  st_active: bool,
  t_a_on: bool,
  t_b_on: bool,
  timing: Timing,
}

#[derive(Deserialize)]
struct Timing {
  failure: String,
}

#[derive(Debug, PartialEq, Eq)]
struct Machine {
  state: i64,
  state_timer_active: bool,
  timers: BTreeSet<&'static str>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Seen {
  /// The machine, until it stops.
  machine: Option<Machine>,
  /// What the last call on the machine failed with.
  failure: String,
}

impl From<Model> for Seen {
  fn from(model: Model) -> Self {
    let on = NAMES.into_iter().zip([model.t_a_on, model.t_b_on]).filter(|(_, on)| *on);
    let timers = on.map(|(name, _)| name).collect();
    let machine = Machine { state: model.state, state_timer_active: model.st_active, timers };
    Self { machine: model.alive.then_some(machine), failure: model.timing.failure }
  }
}

/// Cancels a timer, lets its deadline pass, and fails.
#[derive(Clone)]
struct CancelLate {
  name: String,
  deadline: Duration,
}

impl CancelLate {
  fn fail(self, view: &FsmView<i64>, clock: &ManualClock) -> ! {
    view.cancel_timer(&self.name);
    clock.move_to(self.deadline);
    panic!("{HANDLER_FAILURE}");
  }
}

/// An event that leaves the state timer alone.
struct Goto(i64);

type OnTransition = Arc<Mutex<Option<CancelLate>>>;

fn machine(context: &mut ActorContext<'_>, clock: &Arc<ManualClock>, on_transition: &OnTransition) -> Fsm<i64, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  for (state, timeout) in [(0, None), (1, Some(DEFAULT)), (2, Some(DEFAULT))] {
    let clock = Arc::clone(clock);
    let receive = move |_: &mut ActorContext<'_>, view: &FsmView<i64>, message: &Message, _: &()| {
      if let Some(cancel) = message.downcast_ref::<CancelLate>() {
        cancel.clone().fail(view, &clock);
      }
      Ok(message.downcast_ref().map(|Goto(target)| FsmState::goto(*target).for_max(FsmTimeout::Infinite)))
    };
    fsm.when_with_state_timeout(state, timeout, receive);
  }
  let (clock, on_transition) = (Arc::clone(clock), Arc::clone(on_transition));
  fsm.on_transition_with_view(move |_, view, _, _| {
    let cancel = on_transition.lock().unwrap().take();
    if let Some(cancel) = cancel {
      cancel.fail(view, &clock);
    }
    Ok(())
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct World {
  // The handle reads the machine, so it goes before the system.
  fsm: TestFsmRef<i64, ()>,
  system: TracedSystem,
  clock: Arc<ManualClock>,
  on_transition: OnTransition,
  /// When the last pill is due.
  deadline: Duration,
  failure: &'static str,
}

impl World {
  fn new(tick_ms: u64) -> Self {
    let settings = SchedulerSettings::new(Duration::from_millis(tick_ms));
    let clock = Arc::new(ManualClock::default());
    let mut system = TracedSystem::new(
      "FsmTimingClock",
      (ActorSystemSetup::empty().with_setup(settings))
        .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let on_transition = OnTransition::default();
    let (of_machine, handler) = (Arc::clone(&clock), Arc::clone(&on_transition));
    let fsm = TestFsmRef::new(&mut system, move |context| machine(context, &of_machine, &handler));
    system.run_until_idle();
    Self { fsm, system, clock, on_transition, deadline: Duration::ZERO, failure: "" }
  }

  fn is_alive(&self) -> bool {
    !self.system.is_actor_terminated(&self.fsm.actor_ref())
  }

  fn cancel_late(&mut self, name: String, site: Site) -> &'static str {
    let cancel = CancelLate { name, deadline: self.deadline };
    match site {
      | Site::ReceiveHandler => {
        let (machine, sender) = (self.fsm.actor_ref(), self.system.dead_letters());
        match self.system.downgrade().receive_directly(&machine, Message::new(cancel), sender) {
          | RunOutcome::Failed { message, .. } => failure_named(&message.expect("a failure with a message")),
          | _ => "",
        }
      },
      | Site::TestTransition => {
        *self.on_transition.lock().unwrap() = Some(cancel);
        failure_of(|| self.fsm.set_state(Some(1), None, None))
      },
    }
  }

  fn act(&mut self, step: &dyn StepView) -> Result {
    let millis = |name| pick(step, name).map(Duration::from_millis);
    self.failure = match step.action_taken() {
      | "StartTimedPoisonPill" => {
        let (name, delay): (String, _) = (pick(step, "name")?, millis("delayMs")?);
        self.deadline = self.clock.monotonic() + delay;
        failure_of(|| self.fsm.start_single_timer(&name, Message::new(PoisonPill), delay))
      },
      | "StartZeroRepeat" => {
        let name: String = pick(step, "name")?;
        let message = Message::new(PoisonPill);
        match pick(step, "mode")? {
          | Repeat::FixedDelay => failure_of(|| self.fsm.start_timer_with_fixed_delay(&name, message, Duration::ZERO)),
          | Repeat::FixedRate => failure_of(|| self.fsm.start_timer_at_fixed_rate(&name, message, Duration::ZERO)),
        }
      },
      | "CancelInFailingHandler" => self.cancel_late(pick(step, "name")?, pick(step, "site")?),
      | "SetStateTimed" => {
        let timeout = match pick(step, "ov")? {
          | Override::OverrideAfter => millis("delayMs")?,
          | Override::OverrideInfinite => Duration::from_nanos(i64::MAX.unsigned_abs()),
        };
        let target = pick(step, "target")?;
        failure_of(|| self.fsm.set_state(Some(target), None, Some(timeout)))
      },
      | "AdvanceTimedClock" => {
        self.clock.move_to(millis("nowMs")?);
        ""
      },
      | "ReceiveOrdinary" => {
        assert_eq!(pick::<Override>(step, "ov")?, Override::OverrideInfinite, "`Goto` leaves the state timer alone");
        self.fsm.tell(Goto(pick(step, "target")?), self.system.dead_letters());
        self.failure
      },
      | other => return Err(io::Error::other(format!("unexpected command `{other}`")).into()),
    };
    self.system.run_until_idle();
    Ok(())
  }
}

#[derive(Default)]
struct Replay(Option<World>);

impl ReplayDriver for Replay {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["command"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => self.0 = Some(World::new(DEFAULT_TICK_MS)),
      | "InitWithTick" => self.0 = Some(World::new(pick(step, "tickMs")?)),
      | _ => self.0.as_mut().ok_or_else(|| io::Error::other("a run starts with its init"))?.act(step)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Seen {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let world = replay.0.as_ref().ok_or_else(|| io::Error::other("a run starts with its init"))?;
    let machine = world.is_alive().then(|| Machine {
      state: world.fsm.state_name(),
      state_timer_active: world.fsm.is_state_timer_active(),
      timers: NAMES.into_iter().filter(|name| world.fsm.is_timer_active(name)).collect(),
    });
    Ok(Self { machine, failure: world.failure.into() })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_timer_boundaries() {
  for run in [
    "cancelBeforePanicDoesNotDeliver",
    "cancelFromFailingTestTransitionDoesNotDeliver",
    "zeroFixedDelayCancelsOldReservation",
    "zeroFixedRateCancelsOldReservation",
    "defaultTickNamedDelayLimit",
    "configuredTickNamedDelayLimit",
    "stateDeadlineCheckedAfterTransition",
    "infiniteTimeoutSkipsDelayCheck",
  ] {
    if let Err(error) = replay_mbt(SPEC, None, Traces::Run { main: RUNS, run }, Replay::default()) {
      panic!("{run}: {error:#}");
    }
  }
}

/// The pill of the broken version stops the machine.
fn stops(model: &Seen, real: &Seen) -> bool {
  model.machine.is_none() && real.machine.is_some()
}

/// The broken version takes a delay that the machine refuses.
fn takes(model: &Seen, real: &Seen) -> bool {
  (model.failure.as_str(), real.failure.as_str()) == ("", "tooFar") && model.machine != real.machine
}

/// The broken version refuses a delay that the machine takes.
fn refuses(model: &Seen, real: &Seen) -> bool {
  (model.failure.as_str(), real.failure.as_str()) == ("tooFar", "") && model.machine != real.machine
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_rejects_timer_boundary_mutants() {
  const CLEARS: &str = "val deadlines = clearRes(timing.resA, timing.resB, name)";
  const CANCELS: &str = "val cancelled = clearRes(timing.resA, timing.resB, name)";
  const KEEPS: &str = "val cancelled = { resA: timing.resA, resB: timing.resB }";
  const LIMIT: &str = "delayMs <= delayLimitMs(tickMs)";
  let mutants = [
    // #378, #450: the cancellation waits until the failed handler is over.
    RunMutant {
      name: "M35-receive-cancels-late",
      from: CLEARS,
      to: "val deadlines = if (site == ReceiveHandler) { resA: timing.resA, resB: timing.resB } \
           else clearRes(timing.resA, timing.resB, name)",
      run: "cancelBeforePanicDoesNotDeliver",
      at: "AdvanceTimedClock",
      differs: stops,
    },
    RunMutant {
      name: "M36-transition-cancels-late",
      from: CLEARS,
      to: "val deadlines = if (site == TestTransition) { resA: timing.resA, resB: timing.resB } \
           else clearRes(timing.resA, timing.resB, name)",
      run: "cancelFromFailingTestTransitionDoesNotDeliver",
      at: "AdvanceTimedClock",
      differs: stops,
    },
    // #376: the refused replacement leaves the old reservation.
    RunMutant {
      name: "M37-zero-delay-keeps-the-old",
      from: CANCELS,
      to: KEEPS,
      run: "zeroFixedDelayCancelsOldReservation",
      at: "AdvanceTimedClock",
      differs: stops,
    },
    RunMutant {
      name: "M37-zero-rate-keeps-the-old",
      from: CANCELS,
      to: KEEPS,
      run: "zeroFixedRateCancelsOldReservation",
      at: "AdvanceTimedClock",
      differs: stops,
    },
    // #362: no limit.
    RunMutant {
      name: "M38-no-limit-of-a-named-delay",
      from: LIMIT,
      to: "true",
      run: "defaultTickNamedDelayLimit",
      at: "StartTimedPoisonPill",
      differs: takes,
    },
    RunMutant {
      name: "M38-no-limit-of-a-state-timeout",
      from: LIMIT,
      to: "true",
      run: "stateDeadlineRefusedAfterTransition",
      at: "SetStateTimed",
      differs: takes,
    },
    // #389: the limit of the default tick for every tick.
    RunMutant {
      name: "M39-named-limit-of-the-default-tick",
      from: LIMIT,
      to: "delayMs <= delayLimitMs(DefaultTickMs)",
      run: "configuredTickNamedDelayLimit",
      at: "StartTimedPoisonPill",
      differs: refuses,
    },
    RunMutant {
      name: "M39-state-limit-of-the-default-tick",
      from: LIMIT,
      to: "delayMs <= delayLimitMs(DefaultTickMs)",
      run: "stateDeadlineCheckedAfterTransition",
      at: "SetStateTimed",
      differs: refuses,
    },
  ];
  assert_rejects_run_mutants(SPEC, RUNS, &mutants, Replay::default);
}
