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

//! Replays random walks of `crates/actor/kernel/specs/interface/test_fsm_ref_contract.qnt` on a
//! real [`TestFsmRef`] with `quint-connect`.
//!
//! The machine has the states of the spec: 1 without a state timeout, 2 with a
//! default one, 3 with a default over the limit, and no state function for 9.
//! It answers every event with a move to the target and the data of the step,
//! or with a `stay` when the target has no state function. An answer arms no
//! state timeout, because the spec leaves that out.
//!
//! The system has a [`HeldScheduler`]. `timerDue` and `stateTimerDue` let it
//! take the task, and a later `receiveNamedMark` or `receiveStateMark` runs it,
//! so the machine receives the marks of the spec in any order, also those of a
//! former instance.
//!
//! - `deliver` calls `TestFsmRef::set_state` for the route `Sync`, tells the public
//!   `FsmControl::SetState` for `Queued`, and hands it to the machine for `Direct`.
//! - `setStateStartingTimer` calls `set_state`, and the transition handler of the machine starts
//!   the timer.
//! - `restart` sends an event on which the machine fails.
//!
//! The reservations have the numbers of the spec by their order on the
//! scheduler. An earlier state timeout of the machine may still stand there
//! after an ordinary message. The spec counts it out, because its generation is
//! over, and so does the replay.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmTimeout, FsmView, FSM_TIMER_MAX_DELAY};
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::test_support::fsm::{FsmControl, FsmDataSlot};
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::de::IgnoredAny;
use serde::Deserialize;

use super::held_scheduler_test::{HeldScheduler, Reservation};
use super::traced_system_test::{failure_of, TracedSystem};
use crate::test_fsm_ref::TestFsmRef;
use crate::tests::{assert_rejected_at, pick, replay_mbt, Traces};

const SPEC: &str = "../../actor/kernel/specs/interface/test_fsm_ref_contract.qnt";
const WALKS: Traces<'static> = walks("test_fsm_ref", "step");
const SEED: &str = "0x181";
const SAMPLES: usize = 200;
const STEPS: usize = 25;
/// The delays only tell the reservations apart. No clock moves in the replay.
const NAMED: Duration = Duration::from_secs(1);
const DEFAULT: Duration = Duration::from_secs(2);
const FINITE: Duration = Duration::from_secs(3);
/// A delay that the scheduler refuses.
const OVER_LIMIT: Duration = FSM_TIMER_MAX_DELAY.saturating_add(Duration::from_nanos(1));

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Timeout {
  Omitted,
  Disabled,
  Finite,
  OverLimit,
}

impl Timeout {
  fn delay(self) -> Option<Duration> {
    match self {
      | Self::Omitted => None,
      | Self::Disabled => Some(Duration::from_nanos(i64::MAX.unsigned_abs())),
      | Self::Finite => Some(FINITE),
      | Self::OverLimit => Some(OVER_LIMIT),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Route {
  Sync,
  Queued,
  Direct,
}

#[derive(Deserialize)]
struct NamedMark {
  eid: usize,
}

#[derive(Deserialize)]
struct StateMark {
  sid: usize,
}

/// The variables of the spec that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  snap_state: i64,
  snap_data: i64,
  st_active: bool,
  eligible: BTreeSet<usize>,
  timers: BTreeMap<String, IgnoredAny>,
  last_action: String,
  last_call: String,
}

/// What a step leaves behind.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Seen {
  state: i64,
  data: i64,
  state_timer_active: bool,
  /// The state timeouts to come that the machine will take.
  state_timeouts: BTreeSet<usize>,
  timers: BTreeSet<String>,
  /// Whether the state function got the message of a timer in the step.
  took_a_mark: bool,
  /// Whether `set_state` panicked in the step.
  panicked: bool,
}

impl From<Model> for Seen {
  fn from(model: Model) -> Self {
    Self {
      state: model.snap_state,
      data: model.snap_data,
      state_timer_active: model.st_active,
      state_timeouts: model.eligible,
      timers: model.timers.into_keys().collect(),
      took_a_mark: ["acceptNamed", "acceptState"].contains(&model.last_action.as_str()),
      panicked: model.last_call == "moved-panicked",
    }
  }
}

/// Moves the machine to the target with the data, if the target has a state
/// function.
#[derive(Clone, Copy)]
struct Event {
  target: i64,
  data: i64,
}

impl Event {
  fn picked(step: &dyn StepView) -> Result<Self> {
    Ok(Self { target: pick(step, "target")?, data: pick(step, "nextData")? })
  }
}

/// The message of a named timer.
struct Named;

/// Makes the machine fail.
struct Crash;

/// What the driver tells the machine beside its messages, and what it hears.
#[derive(Default)]
struct Notes {
  /// How the state function answers the message of a timer.
  answer: Option<Event>,
  took_a_mark: bool,
  /// The timer that the next transition handler starts.
  starts: Option<String>,
}

type Shared = Arc<Mutex<Notes>>;

fn react(notes: &Shared, message: &Message) -> FsmState<i64, i64> {
  assert!(!message.is::<Crash>(), "the replay restarts the machine");
  let Event { target, data } = message.downcast_ref().copied().unwrap_or_else(|| {
    let mut notes = notes.lock().unwrap();
    notes.took_a_mark = true;
    notes.answer.take().expect("the driver receives one mark in a step")
  });
  let next = if (1..=3).contains(&target) { FsmState::goto(target).using(data) } else { FsmState::stay() };
  next.for_max(FsmTimeout::Infinite)
}

fn machine(context: &mut ActorContext<'_>, start: i64, notes: &Shared) -> Fsm<i64, i64> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(start, 0);
  for (state, timeout) in [(1, None), (2, Some(DEFAULT)), (3, Some(OVER_LIMIT))] {
    let notes = Arc::clone(notes);
    let receive =
      move |_: &mut ActorContext<'_>, _: &FsmView<i64>, message: &Message, _: &i64| Ok(Some(react(&notes, message)));
    fsm.when_with_state_timeout(state, timeout, receive);
  }
  // The shape before #448 moves the machine here on an event in state 9.
  let unhandled = Arc::clone(notes);
  fsm.when_unhandled(move |_, _, message, _| Ok(Some(react(&unhandled, message))));
  let notes = Arc::clone(notes);
  fsm.on_transition_with_view(move |_, view, _, _| {
    let started = notes.lock().unwrap().starts.take();
    if let Some(name) = started {
      view.start_single_timer(&name, Message::new(Named), NAMED)?;
    }
    Ok(())
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct World {
  // The handle reads the machine, so it goes before the system.
  fsm: TestFsmRef<i64, i64>,
  system: TracedSystem,
  scheduler: Arc<HeldScheduler>,
  notes: Shared,
  /// The names of the named timers, by the number of their start.
  starts: Vec<String>,
  /// The first state timeout of the running instance.
  instance: usize,
  /// The first state timeout of the running generation.
  generation: usize,
  panicked: bool,
}

impl World {
  fn new(start: i64) -> Self {
    let scheduler = Arc::new(HeldScheduler::default());
    let held = Arc::clone(&scheduler);
    let supplied = SchedulerSetup::new(move |_, _, _| Arc::clone(&held) as Arc<dyn Scheduler>);
    let mut system = TracedSystem::new("TestFsmRef", ActorSystemSetup::empty().with_setup(supplied));
    let notes = Shared::default();
    let of_machine = Arc::clone(&notes);
    let fsm = TestFsmRef::new(&mut system, move |context| machine(context, start, &of_machine));
    system.run_until_idle();
    Self { fsm, system, scheduler, notes, starts: Vec::new(), instance: 0, generation: 0, panicked: false }
  }

  fn named(&self) -> Vec<Reservation> {
    self.scheduler.reservations().into_iter().filter(|reservation| reservation.delay == NAMED).collect()
  }

  fn state_timeouts(&self) -> Vec<Reservation> {
    self.scheduler.reservations().into_iter().filter(|reservation| reservation.delay != NAMED).collect()
  }

  /// The machine gets an ordinary message, after which no earlier state timeout
  /// counts.
  fn ordinary(&mut self, send: impl FnOnce(&mut Self)) {
    self.generation = self.state_timeouts().len();
    send(self);
    self.system.run_until_idle();
  }

  fn tell<M: Send + Sync + 'static>(&mut self, message: M) {
    self.ordinary(|world| world.fsm.tell(message, world.system.dead_letters()));
  }

  fn set_state(&mut self, state: Option<i64>, data: Option<i64>, timeout: Option<Duration>) {
    let failure = failure_of(|| self.fsm.set_state(state, data, timeout));
    assert!(["", "tooFar"].contains(&failure), "a `set_state` fails only on its delay");
    self.panicked = !failure.is_empty();
  }

  fn deliver(&mut self, route: Route, state: Option<i64>, data: Option<i64>, timeout: Option<Duration>) {
    // The number 0 leaves the numbers of the `TestFsmRef` alone.
    let control = FsmControl::SetState { sequence: 0, state, data: data.map(FsmDataSlot::new), timeout };
    match route {
      | Route::Sync => self.set_state(state, data, timeout),
      | Route::Queued => self.tell(control),
      | Route::Direct => self.ordinary(|world| {
        let (machine, sender) = (world.fsm.actor_ref(), world.system.dead_letters());
        let outcome = world.system.downgrade().receive_directly(&machine, Message::new(control), sender);
        assert!(matches!(outcome, RunOutcome::Completed), "the machine does what the driver asks");
      }),
    }
  }

  fn starts(&mut self, name: String, start: impl FnOnce(&mut Self, &str)) {
    let booked = self.named().len();
    start(self, &name);
    if self.named().len() > booked {
      self.starts.push(name);
    }
  }

  /// Hands the message of a timer to the machine, and says whether the state
  /// function got it.
  fn receive(&mut self, reservation: &Reservation, answer: Event) -> bool {
    self.notes.lock().unwrap().answer = Some(answer);
    reservation.run();
    self.system.run_until_idle();
    self.notes.lock().unwrap().took_a_mark
  }

  /// Takes one step after the first, and names it for the list of what has been
  /// played.
  fn act(&mut self, step: &dyn StepView) -> Result<String> {
    self.panicked = false;
    *self.notes.lock().unwrap() = Notes::default();
    let action = step.action_taken();
    let mut played = String::from(action);
    match action {
      | "sendEvent" | "bugUnhandledInMissingState" => self.tell(Event::picked(step)?),
      | "deliver" => {
        let Event { target, data } = Event::picked(step)?;
        let (route, timeout) = (pick::<Route>(step, "route")?, pick::<Timeout>(step, "arg")?);
        let state = pick::<bool>(step, "useName")?.then_some(target);
        let data = pick::<bool>(step, "useData")?.then_some(data);
        self.deliver(route, state, data, timeout.delay());
        played += &format!(" {route:?}");
      },
      | "setStateStartingTimer" => {
        let target = pick(step, "target")?;
        self.starts(pick(step, "name")?, |world, name| {
          world.notes.lock().unwrap().starts = Some(name.into());
          world.set_state(Some(target), None, None);
        });
      },
      | "bugQueueSetState" => self.set_state(Some(pick(step, "target")?), None, None),
      | "startTimer" => {
        let repeats = pick(step, "repeat")?;
        self.starts(pick(step, "name")?, |world, name| {
          if repeats {
            world.fsm.start_timer_with_fixed_delay(name, Message::new(Named), NAMED);
          } else {
            world.fsm.start_single_timer(name, Message::new(Named), NAMED);
          }
        });
      },
      | "cancelTimer" => self.fsm.cancel_timer(&pick::<String>(step, "name")?),
      | "timerDue" => {
        let name = pick::<String>(step, "name")?;
        let number = self.starts.iter().rposition(|started| *started == name);
        self.named()[number.expect("the spec has started the timer")].take();
      },
      | "stateTimerDue" => self.state_timeouts()[pick::<usize>(step, "sid")?].take(),
      | "receiveNamedMark" => {
        let booked = self.state_timeouts().len();
        let NamedMark { eid } = pick(step, "m")?;
        if self.receive(&self.named()[eid], Event::picked(step)?) {
          self.generation = booked;
        } else {
          played += " drops";
        }
      },
      | "receiveStateMark" => {
        let StateMark { sid } = pick(step, "m")?;
        if !self.receive(&self.state_timeouts()[sid], Event::picked(step)?) {
          played += " drops";
        } else if sid < self.instance {
          played += " of a former instance";
        }
      },
      | "restart" => {
        self.tell(Crash);
        self.instance = self.generation;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(if self.panicked { played + " panics" } else { played })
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
    if step.action_taken() == "init" {
      self.world = Some(World::new(pick(step, "start")?));
    } else {
      let played = self.world.as_mut().ok_or_else(|| io::Error::other("a walk starts with its init"))?.act(step)?;
      self.played.borrow_mut().insert(played);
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
    let world = replay.world.as_ref().ok_or_else(|| io::Error::other("a walk starts with its init"))?;
    let state_timeouts = world.state_timeouts();
    Ok(Self {
      state: world.fsm.state_name(),
      data: world.fsm.state_data(),
      state_timer_active: world.fsm.is_state_timer_active(),
      state_timeouts: (world.generation..state_timeouts.len()).filter(|sid| state_timeouts[*sid].waits()).collect(),
      timers: ["a", "b"].into_iter().filter(|name| world.fsm.is_timer_active(name)).map(String::from).collect(),
      took_a_mark: world.notes.lock().unwrap().took_a_mark,
      panicked: world.panicked,
    })
  }
}

/// The steps of a walk of `step`.
const PLAYED: [&str; 15] = [
  "cancelTimer",
  "deliver Direct",
  "deliver Queued",
  "deliver Sync",
  "deliver Sync panics",
  "receiveNamedMark",
  "receiveNamedMark drops",
  "receiveStateMark",
  "receiveStateMark drops",
  "receiveStateMark of a former instance",
  "restart",
  "sendEvent",
  "startTimer",
  "stateTimerDue",
  "timerDue",
];

/// The walks of the action `step` of the module `main`.
const fn walks<'a>(main: &'a str, step: &'a str) -> Traces<'a> {
  Traces::Walks { main, step, seed: SEED, samples: SAMPLES, steps: STEPS }
}

fn assert_plays(walks: Traces<'_>, steps: BTreeSet<&str>) {
  let replay = Replay::default();
  let played = Rc::clone(&replay.played);
  if let Err(error) = replay_mbt(SPEC, None, walks, replay) {
    panic!("{error:#}");
  }
  let played = played.borrow();
  assert_eq!(
    played.iter().map(String::as_str).collect::<BTreeSet<_>>(),
    steps,
    "the walks take every step of the spec"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_fsm_ref_replays_random_walks() {
  assert_plays(WALKS, PLAYED.into());
}

/// #380: the timer that a transition handler starts is in the table when
/// `set_state` returns.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_fsm_ref_replays_the_moves_that_start_a_timer() {
  let mut steps = BTreeSet::from(PLAYED);
  steps.extend(["setStateStartingTimer", "setStateStartingTimer panics"]);
  assert_plays(walks("test_fsm_ref_replay", "replayStep"), steps);
}

/// The steps that may move the machine to another state.
const MOVES: [&str; 4] = ["sendEvent", "deliver", "receiveNamedMark", "receiveStateMark"];

/// Whether the state, the data and the outcome of the step are the same.
fn same_move(model: &Seen, real: &Seen) -> bool {
  (model.state, model.data, model.panicked) == (real.state, real.data, real.panicked)
}

/// The broken version still has a timer that the machine has ended.
fn keeps_a_timer(model: &Seen, real: &Seen) -> bool {
  let standing = |seen: &Seen| (seen.timers.clone(), seen.state_timeouts.clone());
  same_move(model, real)
    && standing(model) != standing(real)
    && model.timers.is_superset(&real.timers)
    && model.state_timeouts.is_superset(&real.state_timeouts)
}

/// The broken version has ended a timer that the machine still has.
fn loses_a_timer(model: &Seen, real: &Seen) -> bool {
  keeps_a_timer(real, model)
}

/// The broken version takes a mark that the machine drops.
fn takes_a_mark(model: &Seen, real: &Seen) -> bool {
  model.took_a_mark && !real.took_a_mark
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_fsm_ref_rejects_each_mutant() {
  type Edits = &'static [(&'static str, &'static str)];
  type Differs = fn(&Seen, &Seen) -> bool;
  let mutants: [(&str, Edits, &[&str], Differs); 8] = [
    (
      "cancel-keeps-the-timer",
      &[("timers' = without(timers, name),", "timers' = timers,")],
      &["cancelTimer"],
      keeps_a_timer,
    ),
    (
      "named-mark-of-any-generation",
      &[("timers.keys().contains(m.name) and timers.get(m.name).gen == m.gen", "timers.keys().contains(m.name)")],
      &["receiveNamedMark"],
      takes_a_mark,
    ),
    (
      "state-mark-of-any-generation",
      &[("if (m.gen == generation) acceptState", "if (true) acceptState")],
      &["receiveStateMark"],
      takes_a_mark,
    ),
    (
      "restart-keeps-the-timers",
      &[("timers' = Map(),\n    timerGen' = timerGen,", "timers' = timers,\n    timerGen' = timerGen,")],
      &["restart"],
      keeps_a_timer,
    ),
    ("default-timeout-ignored", &[("if (target == 2) Finite else if", "if")], &MOVES, loses_a_timer),
    ("missing-state-keeps-the-timers", &[("not(registered) and not(failed)", "false")], &MOVES, keeps_a_timer),
    (
      "second-failure-ends-the-timers",
      &[("not(registered) and not(failed)", "not(registered)")],
      &MOVES,
      loses_a_timer,
    ),
    // #370: `set_state` first cancels the state timer, as a queued one does. Its
    // generation is one ahead from there on, so it judges the later marks wrongly.
    (
      "set-state-cancels-first",
      &[
        ("val retained = if (route == Sync) eligible else Set()", "val retained = Set()"),
        ("stActive' = (arms or (route == Sync and stActive)),", "stActive' = arms,"),
        ("generation' = if (route == Sync) generation else generation + 1,", "generation' = generation + 1,"),
        ("firstLiveSid' = if (route == Sync) firstLiveSid else nextSid,", "firstLiveSid' = nextSid,"),
      ],
      &["deliver", "receiveStateMark"],
      |model, real| {
        let slot = real.state_timer_active && !model.state_timer_active;
        loses_a_timer(model, real) || slot && same_move(model, real) || model.took_a_mark != real.took_a_mark
      },
    ),
  ];
  for (name, edits, at, differs) in mutants {
    assert_rejected_at(name, Replay::default(), at, differs, |driver| {
      replay_mbt(SPEC, Some((name, edits)), WALKS, driver)
    });
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_fsm_ref_rejects_the_shapes_before_the_fixes() {
  // #380: the timer waits for the next message. Where it replaces one of the
  // same name, the old mark is what differs.
  let starts = "kept.put(started, { gen: timerGen + 1, repeat: false, eid: nextEid }),";
  assert_rejected_at(
    "transition-timer-deferred",
    Replay::default(),
    &["setStateStartingTimer", "receiveNamedMark"],
    |model, real| loses_a_timer(model, real) || takes_a_mark(model, real),
    |driver| {
      replay_mbt(
        SPEC,
        Some(("transition-timer-deferred", &[(starts, "kept,")])),
        walks("test_fsm_ref_replay", "replayStep"),
        driver,
      )
    },
  );
  // #390: `set_state` returns before the machine has moved.
  assert_rejected_at(
    "queued-set-state",
    Replay::default(),
    &["bugQueueSetState"],
    |model, real| model.state != real.state && model.data == real.data && model.timers == real.timers,
    |driver| replay_mbt(SPEC, None, walks("test_fsm_ref_replay", "queuedStep"), driver),
  );
  // #448: the machine moves on an event in state 9, where Pekko fails.
  assert_rejected_at(
    "event-without-a-state-function",
    Replay::default(),
    &["bugUnhandledInMissingState"],
    |model, real| model.state != 9 && (real.state, real.data) == (9, 0),
    |driver| replay_mbt(SPEC, None, walks("test_fsm_ref_replay", "unhandledStep"), driver),
  );
}
