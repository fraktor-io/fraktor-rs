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

//! #36, #2486: replays `crates/actor/kernel/specs/interface/fsm_state_timer_contract.qnt` traces
//! on a machine in a real system, via `quint-connect`.
//!
//! The state function answers every message with the timeout that the driver
//! names. `move` is a direct receive, so that the message takes no place in the
//! mailbox, as in the spec. `setState` makes the move of `TestFSMRef.setState` in
//! the same way, because the test kit first runs what waits in the mailbox.
//! `tick` moves the clock and the wheel by one tick and leaves what the wheel
//! sent in the mailbox. The mailbox is suspended between the steps. So the
//! system messages of `restart` and `stop` run alone, and `receive` runs one
//! message. The system has no other actor that a message could wait for, so its
//! dead letter listener is off and its logger is no actor.
//!
//! A timeout does not tell which timer sent it. So the replay counts the timeouts
//! that wait, those that the state function hears, and those that become dead
//! letters.

use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::result;
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::IgnoredAny, Deserialize};
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use crate::kernel::actor::fsm::{Fsm, FsmState, FsmTimeout, FsmTimerMark, FsmView, StateTimeout};
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::test_support::fsm::{FsmHandle, SyncSetState, SyncSetStateReply};
use crate::kernel::actor::{ActorContext, Props};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use crate::kernel::tests::{
  assert_all_rejected, pick_i64, rejected_as_named, run_mbt_with_step, ChannelBoundary, SteppedActor,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Clock;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_state_timer_contract.qnt";
const SEED: &str = "0x2486";
const SAMPLES: usize = 200;
const STEPS: usize = 30;
const TICK: Duration = Duration::from_millis(10);

/// What the replay compares after each step.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct Observed {
  alive: bool,
  /// What `isStateTimerActive` tells.
  active: bool,
  /// The timeouts in the mailbox.
  waiting: usize,
  /// The timeouts that the state function heard in the step.
  heard: usize,
  /// The timeouts that became dead letters in the step.
  lost: usize,
}

#[derive(Deserialize)]
struct SpecState {
  world: SpecWorld,
}

#[derive(Deserialize)]
struct SpecWorld {
  alive: bool,
  kept: Vec<IgnoredAny>,
  waiting: Vec<IgnoredAny>,
  heard: Vec<IgnoredAny>,
  lost: Vec<IgnoredAny>,
}

impl From<SpecState> for Observed {
  fn from(SpecState { world }: SpecState) -> Self {
    Self {
      alive: world.alive,
      active: !world.kept.is_empty(),
      waiting: world.waiting.len(),
      heard: world.heard.len(),
      lost: world.lost.len(),
    }
  }
}

/// The timeout that the spec picked. It writes `NEVER` as a negative number.
fn pick_timeout(step: &dyn StepView, name: &str) -> Result<Option<Duration>> {
  Ok(u32::try_from(pick_i64(step, name)?).ok().map(|ticks| TICK * ticks))
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

/// A message that the state function answers with a transition.
struct Move;

/// The answer of the state function, and what came of the last step.
#[derive(Default)]
struct LastStep {
  answer: Mutex<Option<Duration>>,
  heard: AtomicUsize,
  lost: AtomicUsize,
}

fn machine(
  context: &mut ActorContext<'_>,
  first: Option<Duration>,
  handle: &FsmHandle<i32, i32>,
  last: &Arc<LastStep>,
) -> Fsm<i32, i32> {
  let last = Arc::clone(last);
  let mut fsm = Fsm::new(context);
  fsm.attach_handle(handle.clone());
  fsm.start_with(0, 0);
  fsm.when_with_state_timeout(
    0,
    first,
    move |_context: &mut ActorContext<'_>, _view: &FsmView<'_, i32>, event: &Message, _data: &i32| {
      if event.is::<StateTimeout>() {
        last.heard.fetch_add(1, Ordering::SeqCst);
      }
      Ok(Some(FsmState::stay().for_max(last.answer.lock().map_or(FsmTimeout::Infinite, FsmTimeout::After))))
    },
  );
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  machine: ActorRef,
  stepped: SteppedActor,
  handle: FsmHandle<i32, i32>,
  last: Arc<LastStep>,
}

impl World {
  fn new(first: Option<Duration>) -> Self {
    let setup = ActorSystemSetup::empty()
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
    let clock = Arc::new(ManualClock::default());
    let mut system = ActorSystem::with_setup(
      "FsmStateTimer",
      Arc::new(ChannelBoundary::new()),
      (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let last = Arc::new(LastStep::default());
    let noted = Arc::clone(&last);
    let losses = system.function_ref("losses", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<FsmTimerMark>()) {
        noted.lost.fetch_add(1, Ordering::SeqCst);
      }
    });
    assert!(system.event_stream().subscribe(Some(losses), EventClass::of::<DeadLetter>()));
    let handle = FsmHandle::new();
    let (of_the_machine, seen_by) = (Arc::clone(&last), handle.clone());
    let machine =
      system.actor_of(Props::with_context(move |context| machine(context, first, &seen_by, &of_the_machine)));
    system.run_until_idle();
    let stepped = SteppedActor::new(machine.clone());
    Self { system, clock, machine, stepped, handle, last }
  }

  fn make_move(&self, answer: Option<Duration>) {
    *self.last.answer.lock() = answer;
    let message = Message::new(Move);
    let outcome = self.system.downgrade().receive_directly(&self.machine, message, self.system.dead_letters());
    assert!(matches!(outcome, RunOutcome::Completed), "the state function answers the message");
  }

  fn set_state(&self, timeout: Option<Duration>) {
    let reply = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "reply", SyncSetStateReply::Unprocessed));
    let request = Message::new(SyncSetState::<i32, i32> {
      state: None,
      data: None,
      timeout,
      stop_reason: None,
      reply: Arc::clone(&reply),
    });
    let nothing_waits_before_it = AtomicBool::new(true);
    let done = self.system.downgrade().run_sync_set_state(&self.machine, &nothing_waits_before_it, request, reply);
    assert_eq!(done, Ok(None), "the machine makes the move");
  }

  fn tick(&self) {
    *self.clock.0.lock() += TICK;
    while matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {}
  }

  fn receive(&mut self, answer: Option<Duration>) {
    *self.last.answer.lock() = answer;
    self.stepped.receive(&mut self.system);
  }

  fn stop(&mut self) {
    let sent = self.machine.send_system_message(SystemMessage::Terminate);
    assert!(sent.is_ok_and(|enqueued| enqueued), "the machine is alive");
    self.system.run_until_idle();
  }

  fn observe(&self) -> Observed {
    Observed {
      alive: !self.system.is_actor_terminated(&self.machine),
      active: self.handle.is_state_timer_active(),
      waiting: self.machine.mailbox_endpoint().map_or(0, |mailbox| mailbox.number_of_messages()),
      heard: self.last.heard.load(Ordering::SeqCst),
      lost: self.last.lost.load(Ordering::SeqCst),
    }
  }

  fn take(&mut self, step: &dyn StepView) -> Result {
    self.last.heard.store(0, Ordering::SeqCst);
    self.last.lost.store(0, Ordering::SeqCst);
    match step.action_taken() {
      | "move" => self.make_move(pick_timeout(step, "timeout")?),
      | "setState" => self.set_state(pick_timeout(step, "timeout")?),
      | "tick" => self.tick(),
      | "receive" => self.receive(pick_timeout(step, "timeout")?),
      | "restart" => self.stepped.restart(&mut self.system),
      | "stop" => self.stop(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct StateTimerDriver {
  world: Option<World>,
}

impl State<StateTimerDriver> for Observed {
  fn from_driver(driver: &StateTimerDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(world.observe())
  }
}

impl ReplayDriver for StateTimerDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.world = Some(World::new(pick_timeout(step, "first")?));
      return Ok(());
    }
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init"))?.take(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StateTimerDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_state_timer_matches_quint_spec() {
  for step in ["step", "restartStep"] {
    run_mbt_with_step("fsm_state_timer", SPEC, step, SEED, SAMPLES, STEPS, StateTimerDriver::default());
  }
}

/// The state function of the model hears a timeout that the machine drops.
fn hears_more(model: &Observed, rust: &Observed) -> bool {
  model.heard > rust.heard
}

/// The state function of the machine hears a timeout that the model drops.
fn hears_less(model: &Observed, rust: &Observed) -> bool {
  hears_more(rust, model)
}

/// The wheel of the model sends a timeout that the machine took back.
fn sends_more(model: &Observed, rust: &Observed) -> bool {
  (model.alive, model.active) == (rust.alive, rust.active) && model.waiting + model.lost > rust.waiting + rust.lost
}

/// The wheel of the machine sends a timeout that the model took back.
fn sends_less(model: &Observed, rust: &Observed) -> bool {
  sends_more(rust, model)
}

/// Only the machine still has a timer in its place.
fn has_no_timer(model: &Observed, rust: &Observed) -> bool {
  let rest = |observed: &Observed| (observed.alive, observed.waiting, observed.heard, observed.lost);
  rest(model) == rest(rust) && !model.active && rust.active
}

fn rejected(step: &str, at: &str, differs: fn(&Observed, &Observed) -> bool) -> result::Result<(), String> {
  let config = Config {
    test_name: format!("fsm_state_timer_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  rejected_as_named(step, StateTimerDriver::default(), Some(at), differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
    } else {
      run_test(observed, config)
    }
  })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_machine_rejects_the_broken_state_timers() {
  assert_all_rejected([
    rejected("stepBugIgnoresTheGeneration", "receive", hears_more),
    rejected("stepBugLooksAtTheOwner", "receive", hears_less),
    rejected("stepBugMessageKeepsTheGeneration", "receive", hears_more),
    rejected("stepBugMessageKeepsTheReservation", "tick", sends_more),
    rejected("stepBugEndKeepsTheReservation", "tick", sends_more),
    rejected("stepBugArmingTakesBackTheOld", "tick", sends_less),
    rejected("stepBugTimeoutClearsThePlace", "receive", has_no_timer),
    rejected("stepBugEndClearsThePlace", "stop", has_no_timer),
  ]);
}
