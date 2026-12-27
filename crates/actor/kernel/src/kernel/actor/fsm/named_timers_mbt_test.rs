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

//! #36, #2486: replays `crates/actor/kernel/specs/interface/fsm_named_timers_contract.qnt` traces
//! on a machine in a real system, via `quint-connect`.
//!
//! The state function does what the driver asks with the view of its machine: it
//! starts and cancels timers, says which names are active, or stops. The driver
//! asks in a direct receive, so that the request takes no place in the mailbox,
//! as in the spec. `tick` moves the clock and the wheel by one tick and leaves
//! what the wheel sent in the mailbox. The mailbox is suspended between the
//! steps. So the system messages of `restart` run alone, and `receive` runs one
//! message. The system has no other actor that a message could wait for, so its
//! dead letter listener is off and its logger is no actor.
//!
//! The message of a timer carries the number of the call that asked for it, and
//! tells whether something still holds it: the scheduler, which has to send it,
//! or the mailbox. A `PoisonPill` carries nothing, so the replay compares only
//! what it does. The answer to an `Identify` ends as a dead letter, because the
//! message of a timer has no sender.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::result;
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use crate::kernel::actor::fsm::{Fsm, FsmState, FsmView, FSM_TIMER_MAX_DELAY};
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::{ActorContext, ActorIdentity, Identify, PoisonPill, Props};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, pick_enum, pick_value, rejected_as_named, run_mbt_with_step, ChannelBoundary, Held,
  HeldPayloads, SteppedActor,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/fsm_named_timers_contract.qnt";
const SEED: &str = "0x2440";
const SAMPLES: usize = 200;
const STEPS: usize = 40;
const TICK: Duration = Duration::from_millis(10);
const NAMES: [&str; 2] = ["a", "b"];

/// What the replay compares after each step.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct Observed {
  alive: bool,
  active: BTreeSet<String>,
  /// The events and questions that the scheduler or the mailbox holds.
  held: BTreeSet<i64>,
  /// The events the state function handled in the step.
  heard: BTreeSet<i64>,
  /// The questions the cell of the actor answered in the step.
  answered: BTreeSet<i64>,
}

#[derive(Deserialize)]
struct SpecState {
  world: SpecWorld,
}

#[derive(Deserialize)]
struct SpecWorld {
  alive: bool,
  table: Vec<SpecTimer>,
  reserved: Vec<SpecMessage>,
  waiting: Vec<SpecMessage>,
  heard: BTreeSet<i64>,
  answered: BTreeSet<i64>,
}

#[derive(Deserialize)]
struct SpecTimer {
  id: i64,
  name: String,
  carries: Carries,
}

#[derive(Deserialize)]
struct SpecMessage {
  timer: SpecTimer,
}

#[derive(PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Carries {
  Event,
  Question,
  Pill,
}

/// How a timer goes on.
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Way {
  Single,
  FixedDelay,
  FixedRate,
}

/// Why the scheduler refuses a timer.
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Refusal {
  ZeroPeriod,
  TooLong,
}

impl From<SpecState> for Observed {
  fn from(SpecState { world }: SpecState) -> Self {
    let held = world.reserved.into_iter().chain(world.waiting).map(|message| message.timer);
    Self {
      alive: world.alive,
      active: world.table.into_iter().map(|timer| timer.name).collect(),
      held: held.filter(|timer| timer.carries != Carries::Pill).map(|timer| timer.id).collect(),
      heard: world.heard,
      answered: world.answered,
    }
  }
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

type StateCall = dyn Fn(&FsmView<'_, i32>) -> FsmState<i32, i32> + Send + Sync;

/// Something the state function does with the view of its machine.
struct Request(Box<StateCall>);

/// What happened in the last step.
#[derive(Default)]
struct LastStep {
  heard: Mutex<BTreeSet<i64>>,
  answered: Mutex<BTreeSet<i64>>,
}

fn machine(context: &mut ActorContext<'_>, last: Arc<LastStep>) -> Fsm<i32, i32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, move |_context: &mut ActorContext<'_>, view: &FsmView<'_, i32>, event: &Message, _data: &i32| {
    if let Some(Request(run)) = event.downcast_ref() {
      return Ok(Some(run(view)));
    }
    let Some(held) = event.downcast_ref::<Held<i64>>() else {
      return Ok(None);
    };
    last.heard.lock().insert(*held.value());
    Ok(Some(FsmState::stay()))
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  machine: ActorRef,
  stepped: SteppedActor,
  payloads: HeldPayloads<i64>,
  asked: i64,
  last: Arc<LastStep>,
}

impl World {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty()
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
    let clock = Arc::new(ManualClock::default());
    let mut system = ActorSystem::with_setup(
      "FsmNamedTimers",
      Arc::new(ChannelBoundary::new()),
      (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let last = Arc::new(LastStep::default());
    let noted = Arc::clone(&last);
    let answers = system.function_ref("answers", move |_: Option<&ActorRef>, message: Message| {
      let identity = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref());
      let Some(identity) = identity.filter(|identity: &&ActorIdentity| identity.actor_ref().is_some()) else {
        return;
      };
      if let Some(question) = identity.correlation_id().downcast_ref::<Held<i64>>() {
        noted.answered.lock().insert(*question.value());
      }
    });
    assert!(system.event_stream().subscribe(Some(answers), EventClass::of::<DeadLetter>()));
    let of_the_machine = Arc::clone(&last);
    let machine = system.actor_of(Props::with_context(move |context| machine(context, Arc::clone(&of_the_machine))));
    system.run_until_idle();
    let stepped = SteppedActor::new(machine.clone());
    Self { system, clock, machine, stepped, payloads: HeldPayloads::default(), asked: 0, last }
  }

  fn request(&self, run: impl Fn(&FsmView<'_, i32>) -> FsmState<i32, i32> + Send + Sync + 'static) {
    let request = Message::new(Request(Box::new(run)));
    let outcome = self.system.downgrade().receive_directly(&self.machine, request, self.system.dead_letters());
    assert!(matches!(outcome, RunOutcome::Completed), "the state function does what the driver asks");
  }

  /// Calls that ask for a timer are numbered in their order, as in the spec.
  fn message(&mut self, carries: &Carries) -> Message {
    self.asked += 1;
    let payload = self.payloads.make(self.asked);
    match carries {
      | Carries::Event => Message::new(payload),
      | Carries::Question => Message::new(Identify::new(payload)),
      | Carries::Pill => Message::new(PoisonPill),
    }
  }

  fn start(&mut self, name: String, way: Way, delay: Duration, carries: &Carries) {
    let message = self.message(carries);
    self.request(move |view| {
      match way {
        | Way::Single => view.start_single_timer(&name, message.clone(), delay),
        | Way::FixedDelay => view.start_timer_with_fixed_delay(&name, message.clone(), delay),
        | Way::FixedRate => view.start_timer_at_fixed_rate(&name, message.clone(), delay),
      }
      .expect("the scheduler takes the timer");
      FsmState::stay()
    });
  }

  fn refuse(&mut self, name: String, refusal: Refusal) {
    let message = self.message(&Carries::Event);
    self.request(move |view| {
      let refused = match refusal {
        | Refusal::ZeroPeriod => view.start_timer_at_fixed_rate(&name, message.clone(), Duration::ZERO),
        | Refusal::TooLong => view.start_single_timer(&name, message.clone(), FSM_TIMER_MAX_DELAY + TICK),
      };
      let named = match refusal {
        | Refusal::ZeroPeriod => matches!(refused, Err(ScheduleError::InvalidPeriod(_))),
        | Refusal::TooLong => matches!(refused, Err(ScheduleError::DelayTooLong(_))),
      };
      assert!(named, "the scheduler refuses the timer, not {refused:?}");
      FsmState::stay()
    });
  }

  fn cancel(&self, name: String) {
    self.request(move |view| {
      view.cancel_timer(&name);
      FsmState::stay()
    });
  }

  fn tick(&self) {
    *self.clock.0.lock() += TICK;
    while matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {}
  }

  fn stop(&mut self) {
    self.request(|_view| FsmState::stop());
    self.system.run_until_idle();
  }

  fn active_names(&self) -> BTreeSet<String> {
    let active = Arc::new(Mutex::new(BTreeSet::new()));
    let noted = Arc::clone(&active);
    self.request(move |view| {
      noted.lock().extend(NAMES.into_iter().filter(|name| view.is_timer_active(name)).map(String::from));
      FsmState::stay()
    });
    let names = active.lock().clone();
    names
  }

  fn observe(&self) -> Observed {
    let alive = !self.system.is_actor_terminated(&self.machine);
    Observed {
      alive,
      active: if alive { self.active_names() } else { BTreeSet::new() },
      held: self.payloads.still_held(),
      heard: self.last.heard.lock().clone(),
      answered: self.last.answered.lock().clone(),
    }
  }

  fn take(&mut self, step: &dyn StepView) -> Result {
    self.last.heard.lock().clear();
    self.last.answered.lock().clear();
    match step.action_taken() {
      | "start" => {
        let delay = TICK * pick_value::<u32>(step, "ticks")?;
        self.start(pick_value(step, "name")?, pick_enum(step, "way")?, delay, &pick_enum(step, "carries")?);
      },
      | "refuse" => self.refuse(pick_value(step, "name")?, pick_enum(step, "reason")?),
      | "cancel" => self.cancel(pick_value(step, "name")?),
      | "tick" => self.tick(),
      | "receive" => self.stepped.receive(&mut self.system),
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
struct NamedTimersDriver {
  world: Option<World>,
}

impl State<NamedTimersDriver> for Observed {
  fn from_driver(driver: &NamedTimersDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(world.observe())
  }
}

impl ReplayDriver for NamedTimersDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.world = Some(World::new());
      return Ok(());
    }
    self.world.as_mut().ok_or_else(|| io::Error::other("no system before init"))?.take(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for NamedTimersDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_named_timers_match_quint_spec() {
  for step in ["step", "restartStep", "repeatStep"] {
    run_mbt_with_step("fsm_named_timers", SPEC, step, SEED, SAMPLES, STEPS, NamedTimersDriver::default());
  }
}

/// Both sides agree on the actor and on what came of the step, so they differ
/// only in what is active or held.
fn same_step(model: &Observed, rust: &Observed) -> bool {
  (model.alive, &model.heard, &model.answered) == (rust.alive, &rust.heard, &rust.answered)
}

/// The model handled an event that the machine drops.
fn hears_more(model: &Observed, rust: &Observed) -> bool {
  !model.heard.is_empty() && rust.heard.is_empty()
}

/// The machine handled an event that the model drops.
fn hears_less(model: &Observed, rust: &Observed) -> bool {
  hears_more(rust, model)
}

/// The cell of the actor took a message that the model drops.
fn takes_less_for_the_cell(model: &Observed, rust: &Observed) -> bool {
  model.alive && model.answered.is_empty() && (!rust.alive || !rust.answered.is_empty())
}

/// A timer that the machine took back goes on in the model. The model holds its
/// message longer, or its machine ends at the `PoisonPill` of that timer.
fn takes_back_less(model: &Observed, rust: &Observed) -> bool {
  let ends = !model.alive && rust.alive;
  ends || same_step(model, rust) && model.active == rust.active && model.held.is_superset(&rust.held)
}

/// The model ended a timer that goes on. Its name is active no more, and its
/// message is held only where the next one waits already.
fn takes_back_more(model: &Observed, rust: &Observed) -> bool {
  let loses_a_name = rust.active.is_superset(&model.active) && rust.active != model.active;
  same_step(model, rust) && loses_a_name && rust.held.is_superset(&model.held)
}

/// A name is active only in the model.
fn names_more(model: &Observed, rust: &Observed) -> bool {
  same_step(model, rust) && model.held == rust.held && model.active.is_superset(&rust.active)
}

/// A name is active only on the machine.
fn names_less(model: &Observed, rust: &Observed) -> bool {
  names_more(rust, model)
}

fn rejected(step: &str, at: Option<&str>, differs: fn(&Observed, &Observed) -> bool) -> result::Result<(), String> {
  let config = Config {
    test_name: format!("fsm_named_timers_{step}"),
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
  rejected_as_named(step, NamedTimersDriver::default(), at, differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
    } else {
      run_test(observed, config)
    }
  })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_machine_rejects_the_broken_steps() {
  assert_all_rejected([
    rejected("stepBugIgnoresTheGeneration", Some("receive"), hears_more),
    rejected("stepBugIgnoresTheOwner", Some("receive"), hears_more),
    rejected("stepBugLooksAtTheNewest", Some("receive"), hears_less),
    rejected("stepBugDropsForTheCell", Some("receive"), takes_less_for_the_cell),
    // A timer that goes on shows at once by the message it holds. The replay does
    // not see that of a `PoisonPill`, nor that of a repeating timer while another
    // one of its messages waits in the mailbox. Those show at a later step.
    rejected("stepBugStartKeepsTheOld", None, takes_back_less),
    rejected("stepBugRefusalKeepsTheOld", None, takes_back_less),
    rejected("stepBugEndKeepsAll", None, takes_back_less),
    rejected("stepBugEndsARepeating", Some("receive"), takes_back_more),
    rejected("stepBugRefusalClearsTheName", Some("refuse"), names_less),
    rejected("stepBugSingleKeepsTheName", Some("receive"), names_more),
    rejected("stepBugQuestionClearsTheName", Some("receive"), names_less),
  ]);
}
