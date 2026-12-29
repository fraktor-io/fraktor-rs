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

//! Replays random walks of `crates/actor/kernel/specs/interface/fsm_timer_boundaries_contract.qnt`
//! on a [`TestFsmRef`] with `quint-connect`. The timers are on the wheel of the
//! system, whose tick is the one of the spec, and the replay moves its clock.
//!
//! - `startSingle` sends an event on which the machine starts the timer, so the requester of the
//!   event is the sender that the timer's message must not have.
//! - `startRepeat`, `rejectLongNamed` and `startAtLimit` start the timer from outside, and
//!   `rejectLongState` and `armState` set the state from outside.
//! - A named timer is `scheduled` as long as its message exists, because only the scheduler holds
//!   it.
//! - `stoppedFires` counts the dead letters to the machine after its stop.
//!
//! The negative controls are the broken steps of the spec, `stepSingleTable` to
//! `stepStopState`. Their actions `movePastDeadline`, `startNamed`,
//! `changeState` and `stopWith` do what `advanceNamed`, `rejectLongNamed`,
//! `rejectLongState` and `stopActor` do.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::fsm::{
  Fsm, FsmState, FsmTimeout, FsmView, SubscribeTransitionCallBack, Transition,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::traced_system_test::{failure_of, ManualClock, TracedSystem};
use crate::test_fsm_ref::TestFsmRef;
use crate::tests::{assert_rejected_at, replay_mbt, Traces};

const SPEC: &str = "../../actor/kernel/specs/interface/fsm_timer_boundaries_contract.qnt";
const SEED: &str = "0x2474";
const SAMPLES: usize = 200;
const STEPS: usize = 12;
const NAME: &str = "a";
/// The constants of the spec.
const TICK: Duration = Duration::from_millis(20);
const LIMIT: Duration = Duration::from_millis(20 * 2_147_483_647);
const PERIOD: Duration = Duration::from_millis(40);
const STATE_DELAY: Duration = Duration::from_millis(1_000_000_000);

/// The variable `seen` of the spec.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  alive: bool,
  state: i64,
  st_active: bool,
  timers: Vec<String>,
  scheduled: Vec<String>,
  /// The way of the timer's message in the step, as (to, from).
  dispatch: Vec<(String, String)>,
  failure: String,
  noticed: Vec<i64>,
  stopped_fires: usize,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Seen {
  seen: Observation,
}

/// The names of the timers that stand, of which there is at most one.
fn named(stands: bool) -> Vec<String> {
  Vec::from_iter(stands.then(|| String::from(NAME)))
}

/// The way of a message of the timer to the machine.
fn sent_by(from: &str) -> Vec<(String, String)> {
  vec![(String::from("Machine"), String::from(from))]
}

/// The message of the named timer. The token tells whether it still exists.
struct Named {
  _token: Arc<()>,
}

/// Has the machine start its timer, with this message.
struct Start(Message);

/// Leads to state 1 with a state timeout.
struct Arm;

/// What the machine and its observer report of a step.
#[derive(Default)]
struct Notes {
  dispatch: Vec<(String, String)>,
  noticed: Vec<i64>,
  dead_letters: Vec<ActorRef>,
}

type Shared = Arc<Mutex<Notes>>;

fn machine(context: &mut ActorContext<'_>, notes: &Shared) -> Fsm<i64, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  for state in [0, 1] {
    let notes = Arc::clone(notes);
    fsm.when(state, move |context: &mut ActorContext<'_>, view: &FsmView<i64>, message: &Message, _: &()| {
      if let Some(Start(message)) = message.downcast_ref() {
        view.start_single_timer(NAME, message.clone(), PERIOD)?;
      } else if message.is::<Arm>() {
        return Ok(Some(FsmState::goto(1).for_max(FsmTimeout::After(STATE_DELAY))));
      } else if message.is::<Named>() {
        let from = if context.sender() == context.system().dead_letters() { "DeadLetters" } else { "Starter" };
        notes.lock().unwrap().dispatch.extend(sent_by(from));
      }
      Ok(Some(FsmState::stay()))
    });
  }
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct World {
  // The handle reads the machine, so it goes before the system.
  fsm: TestFsmRef<i64, ()>,
  system: TracedSystem,
  clock: Arc<ManualClock>,
  requester: ActorRef,
  notes: Shared,
  token: Weak<()>,
  failure: &'static str,
}

impl World {
  fn new() -> Self {
    let settings = SchedulerSettings::new(TICK);
    let clock = Arc::new(ManualClock::default());
    let mut system = TracedSystem::new(
      "FsmTimerBoundaries",
      (ActorSystemSetup::empty().with_setup(settings))
        .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let notes = Shared::default();
    let (of_machine, observed) = (Arc::clone(&notes), Arc::clone(&notes));
    let fsm = TestFsmRef::new(&mut system, move |context| machine(context, &of_machine));
    let observer = system.function_ref("observer", move |_: Option<&ActorRef>, message: Message| {
      let mut notes = observed.lock().unwrap();
      if let Some(notice) = message.downcast_ref::<Transition<i64>>() {
        notes.noticed.push(notice.to);
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        notes.dead_letters.push(letter.recipient().clone());
      }
    });
    assert!(system.event_stream().subscribe(Some(observer.clone()), EventClass::of::<DeadLetter>()));
    fsm.tell(SubscribeTransitionCallBack(observer), system.dead_letters());
    let requester = system.function_ref("requester", |_: Option<&ActorRef>, _: Message| {});
    system.run_until_idle();
    Self { fsm, system, clock, requester, notes, token: Weak::new(), failure: "" }
  }

  /// The message of a new start.
  fn message(&mut self) -> Message {
    let token = Arc::new(());
    self.token = Arc::downgrade(&token);
    Message::new(Named { _token: token })
  }

  fn start_single(&mut self, delay: Duration) {
    let message = self.message();
    self.failure = failure_of(|| self.fsm.start_single_timer(NAME, message, delay));
  }

  fn set_state(&mut self, timeout: Duration) {
    self.failure = failure_of(|| self.fsm.set_state(Some(1), None, Some(timeout)));
  }

  fn act(&mut self, action: &str) -> Result {
    if action == "same" {
      return Ok(());
    }
    self.failure = "";
    *self.notes.lock().unwrap() = Notes::default();
    let now = self.clock.monotonic();
    match action {
      | "startSingle" => {
        let start = Start(self.message());
        self.fsm.tell(start, self.requester.clone());
      },
      | "startRepeat" => {
        let message = self.message();
        self.fsm.start_timer_with_fixed_delay(NAME, message, PERIOD);
      },
      | "rejectLongNamed" | "startNamed" => self.start_single(LIMIT + TICK),
      | "startAtLimit" => self.start_single(LIMIT),
      | "advanceNamed" | "movePastDeadline" | "afterCancel" => self.clock.move_to(now + PERIOD),
      | "cancelRepeat" => self.fsm.cancel_timer(NAME),
      | "rejectLongState" | "changeState" => self.set_state(LIMIT + TICK),
      | "armState" => self.set_state(LIMIT),
      | "armBeforeStop" => self.fsm.tell(Arm, self.requester.clone()),
      | "stopActor" | "stopWith" => self.system.stop(&self.fsm.actor_ref()),
      | "driveAfterStop" => self.clock.move_to(if now.is_zero() { PERIOD } else { STATE_DELAY }),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn see(&self) -> Observation {
    let notes = self.notes.lock().unwrap();
    let machine = self.fsm.actor_ref();
    let alive = !self.system.is_actor_terminated(&machine);
    Observation {
      alive,
      state: if alive { self.fsm.state_name() } else { 0 },
      st_active: alive && self.fsm.is_state_timer_active(),
      timers: named(alive && self.fsm.is_timer_active(NAME)),
      scheduled: named(self.token.strong_count() > 0),
      dispatch: notes.dispatch.clone(),
      failure: self.failure.into(),
      noticed: notes.noticed.clone(),
      stopped_fires: notes.dead_letters.iter().filter(|recipient| **recipient == machine).count(),
    }
  }
}

/// Plays the steps of a walk, and notes what it has played over all walks.
#[derive(Default)]
struct Replay {
  world: Option<World>,
  played: Rc<RefCell<BTreeSet<String>>>,
}

impl ReplayDriver for Replay {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      self.world = Some(World::new());
    } else {
      self.world.as_mut().ok_or_else(|| io::Error::other("a walk starts with its init"))?.act(action)?;
    }
    self.played.borrow_mut().insert(action.into());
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
    let world = replay.world.as_ref().ok_or_else(|| io::Error::other("a walk starts with its init"))?;
    Ok(Self { seen: world.see() })
  }
}

fn walk<D: Driver + ReplayDriver<State = <D as Driver>::State>>(step: &str, driver: D) -> Result {
  let walks = Traces::Walks { main: "fsm_timer_boundaries", step, seed: SEED, samples: SAMPLES, steps: STEPS };
  replay_mbt(SPEC, None, walks, driver)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timer_boundaries_replays_random_walks() {
  let replay = Replay::default();
  let played = Rc::clone(&replay.played);
  if let Err(error) = walk("step", replay) {
    panic!("{error:#}");
  }
  let steps = [
    "init",
    "startSingle",
    "startRepeat",
    "rejectLongNamed",
    "startAtLimit",
    "advanceNamed",
    "cancelRepeat",
    "afterCancel",
    "rejectLongState",
    "armState",
    "armBeforeStop",
    "stopActor",
    "driveAfterStop",
    "same",
  ];
  assert_eq!(*played.borrow(), steps.map(String::from).into(), "the walks take every step of the spec");
}

/// Whether the model shows what the machine shows with one change.
fn is_changed(model: &Seen, real: &Seen, change: fn(&mut Observation)) -> bool {
  let mut changed = real.seen.clone();
  change(&mut changed);
  model != real && model.seen == changed
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timer_boundaries_rejects_each_broken_step() {
  type Differs = fn(&Seen, &Seen) -> bool;
  // The step, the action in it that is broken, and what then differs.
  let broken: [(&str, &str, Differs); 8] = [
    // The message of a single timer leaves it in the table.
    ("stepSingleTable", "movePastDeadline", |model, real| is_changed(model, real, |seen| seen.timers = named(true))),
    // A single timer fires a second time.
    ("stepSingleDuplicate", "movePastDeadline", |model, real| {
      is_changed(model, real, |seen| seen.dispatch = sent_by("DeadLetters"))
    }),
    // The first message of a repeating timer ends it.
    ("stepRepeatTable", "movePastDeadline", |model, real| {
      is_changed(model, real, |seen| (seen.timers, seen.scheduled) = (named(false), named(false)))
    }),
    // The message has the sender of the event that started its timer.
    ("stepWrongSender", "movePastDeadline", |model, real| {
      is_changed(model, real, |seen| seen.dispatch = sent_by("Starter"))
    }),
    // A named timer takes a delay over the limit.
    ("stepLongNamed", "startNamed", |model, real| {
      is_changed(model, real, |seen| {
        (seen.timers, seen.scheduled) = (named(true), named(true));
        seen.failure.clear();
      })
    }),
    // The limit of a state timeout is checked before the transition.
    ("stepEarlyState", "changeState", |model, real| {
      is_changed(model, real, |seen| (seen.state, seen.noticed) = (0, Vec::new()))
    }),
    // The stop leaves the named timer on the scheduler.
    ("stepStopNamed", "stopWith", |model, real| is_changed(model, real, |seen| seen.scheduled = named(true))),
    // The stop leaves the state timeout on the scheduler.
    ("stepStopState", "driveAfterStop", |model, real| is_changed(model, real, |seen| seen.stopped_fires = 1)),
  ];
  for (step, at, differs) in broken {
    assert_rejected_at(step, Replay::default(), &[at], differs, |driver| walk(step, driver));
  }
}
