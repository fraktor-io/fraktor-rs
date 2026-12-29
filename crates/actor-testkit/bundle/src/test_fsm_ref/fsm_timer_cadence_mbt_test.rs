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

//! Replays random walks of `crates/actor/kernel/specs/interface/fsm_timer_cadence_contract.qnt` on
//! a [`TestFsmRef`] with `quint-connect`. The timer is on the wheel of the
//! system, and the replay moves its clock.
//!
//! The replay works out when the timer is due from the runs before. It moves
//! the clock a tick at a time to one tick before, where the machine must not
//! have heard the timer, and then to the time at which `fireTimer` or
//! `fireTimerLate` runs it. The model says what the clock shows then.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmView};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::traced_system_test::{ManualClock, TracedSystem};
use crate::test_fsm_ref::TestFsmRef;
use crate::tests::{assert_rejected_at, replay_mbt, Traces};

const SPEC: &str = "../../actor/kernel/specs/interface/fsm_timer_cadence_contract.qnt";
const WALKS: Traces<'static> =
  Traces::Walks { main: "fsm_timer_cadence", step: "step", seed: "0x553", samples: 100, steps: 10 };
const NAME: &str = "T";
const TICK: Duration = Duration::from_millis(10);
/// The unit of the spec's clock.
const UNIT: Duration = Duration::from_millis(100);
/// `DELAY` and `LAG` of the spec.
const DELAY: Duration = Duration::from_millis(200);
const LAG: Duration = UNIT;

#[derive(Deserialize)]
struct Model {
  w: World,
}

#[derive(Deserialize)]
struct World {
  now: u32,
  delivered: u32,
  timer: Timer,
}

#[derive(Deserialize)]
struct Timer {
  active: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Seen {
  now: Duration,
  delivered: u32,
  active: bool,
}

impl From<Model> for Seen {
  fn from(Model { w }: Model) -> Self {
    Self { now: w.now * UNIT, delivered: w.delivered, active: w.timer.active }
  }
}

#[derive(Clone, Copy)]
enum Mode {
  Single,
  FixedDelay,
  FixedRate,
}

/// The message of the timer.
struct Due;

fn machine(context: &mut ActorContext<'_>, delivered: &Arc<AtomicU32>) -> Fsm<i64, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  let delivered = Arc::clone(delivered);
  fsm.when(0, move |_: &mut ActorContext<'_>, _: &FsmView<i64>, message: &Message, _: &()| {
    if message.is::<Due>() {
      delivered.fetch_add(1, Ordering::Relaxed);
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct Machine {
  // The handle reads the machine, so it goes before the system.
  fsm: TestFsmRef<i64, ()>,
  system: TracedSystem,
  clock: Arc<ManualClock>,
  delivered: Arc<AtomicU32>,
  mode: Mode,
  due: Duration,
}

impl Machine {
  fn new() -> Self {
    let clock = Arc::new(ManualClock::default());
    let mut system = TracedSystem::new(
      "FsmTimerCadence",
      (ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)))
        .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let delivered = Arc::<AtomicU32>::default();
    let counted = Arc::clone(&delivered);
    let fsm = TestFsmRef::new(&mut system, move |context| machine(context, &counted));
    system.run_until_idle();
    Self { fsm, system, clock, delivered, mode: Mode::Single, due: Duration::ZERO }
  }

  fn start(&mut self, mode: Mode) {
    let message = Message::new(Due);
    match mode {
      | Mode::Single => self.fsm.start_single_timer(NAME, message, DELAY),
      | Mode::FixedDelay => self.fsm.start_timer_with_fixed_delay(NAME, message, DELAY),
      | Mode::FixedRate => self.fsm.start_timer_at_fixed_rate(NAME, message, DELAY),
    }
    self.mode = mode;
    self.due = self.clock.monotonic() + DELAY;
  }

  fn move_to(&mut self, at: Duration) {
    self.clock.move_to(at);
    self.system.run_until_idle();
  }

  fn fire(&mut self, lag: Duration) {
    let heard = self.delivered.load(Ordering::Relaxed);
    while self.clock.monotonic() + TICK < self.due {
      self.move_to(self.clock.monotonic() + TICK);
    }
    assert_eq!(self.delivered.load(Ordering::Relaxed), heard, "nothing comes a tick before the timer is due");
    let at = self.due + lag;
    self.move_to(at);
    self.due = if matches!(self.mode, Mode::FixedRate) { self.due + DELAY } else { at + DELAY };
  }
}

/// Plays the steps of a walk, and notes what it has played over all walks.
#[derive(Default)]
struct Replay {
  machine: Option<Machine>,
  played: Rc<RefCell<BTreeSet<String>>>,
}

impl ReplayDriver for Replay {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.played.borrow_mut().insert(action.into());
    if action == "init" {
      self.machine = Some(Machine::new());
      return Ok(());
    }
    let machine = self.machine.as_mut().ok_or_else(|| io::Error::other("a walk starts with its init"))?;
    match action {
      | "startSingleTimer" => machine.start(Mode::Single),
      | "startTimerWithFixedDelay" => machine.start(Mode::FixedDelay),
      | "startTimerAtFixedRate" => machine.start(Mode::FixedRate),
      | "fireTimer" => machine.fire(Duration::ZERO),
      | "fireTimerLate" => machine.fire(LAG),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Seen;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Seen {
  fn from_driver(replay: &Replay) -> Result<Self> {
    let machine = replay.machine.as_ref().ok_or_else(|| io::Error::other("a walk starts with its init"))?;
    Ok(Self {
      now: machine.clock.monotonic(),
      delivered: machine.delivered.load(Ordering::Relaxed),
      active: machine.fsm.is_timer_active(NAME),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timer_cadence_replays_random_walks() {
  let replay = Replay::default();
  let played = Rc::clone(&replay.played);
  if let Err(error) = replay_mbt(SPEC, None, WALKS, replay) {
    panic!("{error:#}");
  }
  let steps =
    ["init", "startSingleTimer", "startTimerWithFixedDelay", "startTimerAtFixedRate", "fireTimer", "fireTimerLate"];
  assert_eq!(*played.borrow(), steps.map(String::from).into(), "the walks take every step of the spec");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timer_cadence_rejects_each_mutant() {
  type Differs = fn(&Seen, &Seen) -> bool;
  let mutants: [(&str, Differs); 4] = [
    // The message of a single timer leaves it in the table.
    ("BugSingleKept", |model, real| !real.active && *model == Seen { active: true, ..*real }),
    // The first message of a repeating timer ends it.
    ("BugRepeatDropped", |model, real| real.active && *model == Seen { active: false, ..*real }),
    // A fixed rate counts from the late run.
    ("BugRateDrifts", |model, real| *model == Seen { now: real.now + LAG, ..*real }),
    // A fixed delay counts from the time at which the late run was due.
    ("BugDelayKeepsRate", |model, real| *real == Seen { now: model.now + LAG, ..*model }),
  ];
  for (bug, differs) in mutants {
    let broken = format!("Bug = \"{bug}\"");
    assert_rejected_at(bug, Replay::default(), &["fireTimer", "fireTimerLate"], differs, |driver| {
      replay_mbt(SPEC, Some((bug, &[("Bug = \"Fixed\"", &broken)])), WALKS, driver)
    });
  }
}
