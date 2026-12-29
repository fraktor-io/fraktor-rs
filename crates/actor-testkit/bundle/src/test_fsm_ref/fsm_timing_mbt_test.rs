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

//! Replays `crates/actor/kernel/specs/interface/fsm_timing_contract.qnt` on a machine in a real
//! system with `quint-connect`: random walks of `step`, and the runs of
//! `fsm_timing_replay` that a walk seldom takes. The runs with a clock are in
//! `fsm_timing_clock_mbt_test.rs`.
//!
//! The machine has the states of the spec: 0 without a state timeout, 1 and 2
//! with a default one, and no state function for 9. An event carries the answer
//! that the state function gives to it. A message of a timer finds its answer
//! in [`Notes`], because the driver knows it only when the machine receives
//! the message.
//!
//! The system has a [`HeldScheduler`]. `namedTimerDue` and `stateTimerDue` let
//! it take the task. A later `receiveNamedMark` or `receiveStateMark` runs the
//! task, which sends the message, and the calling-thread dispatcher hands it to
//! the machine at once. So the marks of the spec are the tasks that have been
//! taken and have not run, and the machine receives them in any order. When the
//! machine has stopped, nothing receives a mark any more, and the task runs as
//! soon as it is due.
//!
//! The driver starts and cancels the named timers in the name of a requester,
//! which must not become the sender of their messages. `restartActor` sends a
//! `Kill`, and the parent restarts the machine.
//!
//! The random walks are played on a second system too. There a pool of threads
//! runs every actor, and nobody drives them. After each step the driver waits
//! until the pool has nothing left to run. A message that waits for a run that
//! nobody has asked for shows as a difference of that step, or in the system,
//! which then cannot end with its trace.
//!
//! The spec counts the starts of named timers and of state timeouts. The
//! reservations have the same numbers here, by their order on the scheduler. The
//! replay compares those of the running instance. The spec keeps only the last
//! state timeout, and so does the comparison (`fsm_state_timer.qnt` has the
//! case in which an earlier one still stands beside it).

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem;
use std::rc::Rc;
use std::result;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FsmTimeout, FsmView, StateTimeout};
use fraktor_actor_kernel::kernel::actor::logging::Warning;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::test_support::fsm::{FsmControl, FsmHandle, FsmTimerKind};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::held_scheduler_test::{HeldScheduler, Reservation};
use super::traced_system_test::{Threads, TracedSystem};
use crate::tests::{assert_rejected_at, assert_rejects_run_mutants, pick, replay_mbt, RunMutant, Traces};

const SPEC: &str = "../../actor/kernel/specs/interface/fsm_timing_contract.qnt";
const RUNS: &str = "fsm_timing_replay";
const WALKS: Traces<'static> =
  Traces::Walks { main: "fsm_timing", step: "step", seed: "0x198", samples: 200, steps: 25 };
const NAMES: [&str; 2] = ["a", "b"];
/// The delays only tell the reservations apart. No clock moves in the replay.
const NAMED: Duration = Duration::from_secs(1);
const DEFAULT: Duration = Duration::from_secs(2);
const OVERRIDE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Kind {
  Goto,
  Stay,
  Unhandled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Override {
  #[serde(rename = "NoOverride")]
  None,
  #[serde(rename = "OverrideAfter")]
  After,
  #[serde(rename = "OverrideInfinite")]
  Infinite,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Handler {
  DefaultUnhandled,
  CustomUnhandledA,
  CustomUnhandledB,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Unhandled {
  UnhandledEventA,
  UnhandledEventB,
}

/// Where the message of a named timer comes from and goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Endpoint {
  Machine,
  DeadLetters,
  Starter,
}

/// The variables of the spec that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  alive: bool,
  state: i64,
  st_active: bool,
  live_sid: i64,
  st_issued: bool,
  t_a_on: bool,
  t_a_eid: usize,
  t_b_on: bool,
  t_b_eid: usize,
  last_action: String,
  named_dispatch: Vec<(Endpoint, Endpoint)>,
  delivered_replies: Vec<i64>,
  unhandled_dispatch: String,
}

/// What a step leaves behind.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Seen {
  /// The state of the machine and the names in its timer table, until it stops.
  machine: Option<(i64, BTreeSet<&'static str>)>,
  /// `isStateTimerActive`, which a stop leaves as it was.
  state_timer_active: bool,
  /// The named timers of the running instance that stand on the scheduler.
  named: BTreeSet<usize>,
  /// The state timeout of the running instance that the scheduler has to take.
  state_timeout: Option<usize>,
  /// The way of the named timer's message in the step, as (to, from).
  dispatch: Vec<(Endpoint, Endpoint)>,
  timed_out: bool,
  replies: Vec<i64>,
  /// Who took the event of `receiveUnhandled`.
  unhandled: String,
}

impl From<Model> for Seen {
  fn from(model: Model) -> Self {
    let rows = [("a", model.t_a_on, model.t_a_eid), ("b", model.t_b_on, model.t_b_eid)];
    let table = || rows.iter().filter(|(_, on, _)| *on);
    Self {
      machine: model.alive.then(|| (model.state, table().map(|&(name, ..)| name).collect())),
      state_timer_active: model.st_active,
      named: table().map(|&(.., number)| number).collect(),
      state_timeout: usize::try_from(model.live_sid).ok().filter(|_| !model.st_issued),
      dispatch: model.named_dispatch,
      timed_out: model.last_action == "acceptState",
      replies: model.delivered_replies,
      unhandled: model.unhandled_dispatch,
    }
  }
}

/// How the state function answers.
#[derive(Clone, Copy)]
struct Answer {
  kind: Kind,
  target: i64,
  timeout: Override,
}

impl Answer {
  fn picked(step: &dyn StepView) -> Result<Self> {
    Ok(Self { kind: pick(step, "kind")?, target: pick(step, "target")?, timeout: pick(step, "ov")? })
  }

  /// The delay of the state timeout, if the answer leads to one.
  fn delay(self) -> Duration {
    match (self.kind, self.timeout) {
      | (Kind::Goto | Kind::Stay, Override::After) => OVERRIDE,
      | _ => DEFAULT,
    }
  }

  fn state(self) -> Option<FsmState<i64, ()>> {
    let state = match self.kind {
      | Kind::Goto => FsmState::goto(self.target),
      | Kind::Stay => FsmState::stay(),
      | Kind::Unhandled => return None,
    };
    Some(match self.timeout {
      | Override::None => state,
      | Override::After => state.for_max(FsmTimeout::After(OVERRIDE)),
      | Override::Infinite => state.for_max(FsmTimeout::Infinite),
    })
  }
}

enum Event {
  Move { answer: Answer, replies: bool },
  Stop { replies: bool },
  Replace(Handler),
  Unhandled(Unhandled),
}

impl Event {
  fn state(&self) -> Option<FsmState<i64, ()>> {
    let (state, replies) = match self {
      | Self::Move { answer, replies } => (answer.state()?, *replies),
      | Self::Stop { replies } => (FsmState::stop(), *replies),
      | Self::Replace(_) | Self::Unhandled(_) => return None,
    };
    Some(if replies { state.replying(1_i64).replying(2_i64) } else { state })
  }
}

/// The message of a named timer, with the number of its start.
struct Named(usize);

/// What the machine shows of a step from the inside.
#[derive(Default)]
struct Notes {
  /// How the state function answers the message of a timer.
  answer: Option<Answer>,
  dispatch: Vec<(Endpoint, Endpoint)>,
  named: Vec<usize>,
  timed_out: bool,
  replies: Vec<i64>,
  /// Who took the events that the state function left.
  unhandled: Vec<&'static str>,
}

type Shared = Arc<Mutex<Notes>>;

fn replace_unhandled(handler: Handler, notes: &Shared) -> FsmState<i64, ()> {
  let (event, target, name) = match handler {
    | Handler::DefaultUnhandled => return FsmState::stay().clear_unhandled(),
    | Handler::CustomUnhandledA => (Unhandled::UnhandledEventA, 1, "customA"),
    | Handler::CustomUnhandledB => (Unhandled::UnhandledEventB, 2, "customB"),
  };
  let notes = Arc::clone(notes);
  FsmState::stay().with_unhandled(move |_, _, message, _| {
    let takes = matches!(message.downcast_ref(), Some(Event::Unhandled(sent)) if *sent == event);
    Ok(takes.then(|| {
      notes.lock().unwrap().unhandled.push(name);
      FsmState::goto(target)
    }))
  })
}

fn machine(context: &mut ActorContext<'_>, initial: i64, notes: &Shared) -> Fsm<i64, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(initial, ());
  for (state, timeout) in [(0, None), (1, Some(DEFAULT)), (2, Some(DEFAULT))] {
    let notes = Arc::clone(notes);
    let receive = move |context: &mut ActorContext<'_>, _: &FsmView<i64>, message: &Message, _: &()| {
      match message.downcast_ref::<Event>() {
        | Some(&Event::Replace(handler)) => return Ok(Some(replace_unhandled(handler, &notes))),
        | Some(event) => return Ok(event.state()),
        | None => {},
      }
      let mut notes = notes.lock().unwrap();
      if let Some(&Named(number)) = message.downcast_ref() {
        let sender = context.sender();
        let from = if sender == context.system().dead_letters() { Endpoint::DeadLetters } else { Endpoint::Starter };
        notes.dispatch.push((Endpoint::Machine, from));
        notes.named.push(number);
      } else {
        assert!(message.is::<StateTimeout>(), "the machine receives what the driver knows");
        notes.timed_out = true;
      }
      Ok(notes.answer.take().expect("the driver receives one mark in a step").state())
    };
    fsm.when_with_state_timeout(state, timeout, receive);
  }
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct Parent;

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// A machine, and the marks that the spec has in its mailbox.
struct World {
  system: TracedSystem,
  scheduler: Arc<HeldScheduler>,
  machine: ActorRef,
  handle: FsmHandle<i64, ()>,
  requester: ActorRef,
  notes: Shared,
  /// The names of the named timers, by the number of their start.
  starts: Vec<&'static str>,
  named_marks: Vec<usize>,
  state_marks: Vec<usize>,
  /// How many named timers and state timeouts the instances before the running one have booked.
  before: (usize, usize),
}

impl World {
  /// Has the actors run on `threads`, or drives them by hand.
  fn new(initial: i64, threads: Option<&Arc<Threads>>) -> Self {
    let scheduler = Arc::new(HeldScheduler::default());
    let held = Arc::clone(&scheduler);
    let supplied = SchedulerSetup::new(move |_, _, _| Arc::clone(&held) as Arc<dyn Scheduler>);
    let setup = ActorSystemSetup::empty().with_setup(supplied);
    let mut system = match threads {
      | Some(threads) => TracedSystem::on_threads("FsmTimingOnThreads", setup, threads),
      | None => TracedSystem::new("FsmTiming", setup),
    };
    let notes = Shared::default();
    let (seen, warned) = (Arc::clone(&notes), Arc::clone(&notes));
    let requester = system.function_ref("requester", move |_: Option<&ActorRef>, message: Message| {
      let mut notes = seen.lock().unwrap();
      if let Some(&Named(number)) = message.downcast_ref() {
        notes.dispatch.push((Endpoint::Starter, Endpoint::Machine));
        notes.named.push(number);
      } else if let Some(&reply) = message.downcast_ref::<i64>() {
        notes.replies.push(reply);
      }
    });
    let warnings = system.function_ref("warnings", move |_: Option<&ActorRef>, _: Message| {
      warned.lock().unwrap().unhandled.push("default");
    });
    assert!(system.event_stream().subscribe(Some(warnings), EventClass::of::<Warning>()));
    let parent = system.actor_of(Props::new(|| Parent));
    system.rest();
    let handle = FsmHandle::new();
    let (attached, noted) = (handle.clone(), Arc::clone(&notes));
    let props = Props::with_context(move |context| {
      let mut fsm = machine(context, initial, &noted);
      fsm.attach_handle(attached.clone());
      fsm
    });
    let restarts =
      SupervisorStrategy::one_for_one(100).with_logging_enabled(false).with_decider(|_, _| Directive::Restart);
    let props = props.with_dispatcher(system.dispatcher());
    let machine = system.downgrade().spawn_child(&parent, props, Some("machine"), restarts);
    system.rest();
    Self {
      system,
      scheduler,
      machine,
      handle,
      requester,
      notes,
      starts: Vec::new(),
      named_marks: Vec::new(),
      state_marks: Vec::new(),
      before: (0, 0),
    }
  }

  fn named(&self) -> Vec<Reservation> {
    self.scheduler.reservations().into_iter().filter(|reservation| reservation.delay == NAMED).collect()
  }

  fn state_timeouts(&self) -> Vec<Reservation> {
    self.scheduler.reservations().into_iter().filter(|reservation| reservation.delay != NAMED).collect()
  }

  fn is_alive(&self) -> bool {
    !self.system.is_actor_terminated(&self.machine)
  }

  fn tell(&mut self, event: Event) {
    self.machine.tell(event, self.requester.clone());
    self.system.rest();
  }

  fn control(&mut self, control: FsmControl<i64, ()>) {
    self.machine.tell(control, self.requester.clone());
    self.system.rest();
  }

  fn start(&mut self, name: &str, repeats: bool) {
    let kind = if repeats { FsmTimerKind::FixedRate } else { FsmTimerKind::Single };
    let message = Message::new(Named(self.starts.len()));
    self.starts.push(NAMES.into_iter().find(|known| *known == name).expect("a name of the spec"));
    self.control(FsmControl::StartTimer { sequence: 0, name: name.into(), kind, message, delay: NAMED });
    assert_eq!(self.named().len(), self.starts.len(), "a start books one named timer");
  }

  fn named_due(&mut self, name: &str) {
    let number = self.starts.iter().rposition(|started| *started == name).expect("the spec has started the timer");
    let reservation = &self.named()[number];
    reservation.take();
    if self.is_alive() {
      self.named_marks.push(number);
    } else {
      reservation.run();
      self.system.rest();
    }
  }

  fn state_due(&mut self) {
    let booked = self.state_timeouts();
    let last = booked.last().expect("the spec has booked a state timeout");
    last.take();
    if self.is_alive() {
      self.state_marks.push(booked.len() - 1);
    } else {
      last.run();
      self.system.rest();
    }
  }

  fn receive(&mut self, marks: fn(&mut Self) -> &mut Vec<usize>, i: usize, answer: Answer) -> usize {
    let marks = marks(self);
    let number = marks[i];
    let first = marks.iter().position(|mark| *mark == number).expect("the mark is one of them");
    marks.remove(first);
    self.notes.lock().unwrap().answer = Some(answer);
    number
  }

  fn receive_named(&mut self, i: usize, answer: Answer) {
    let number = self.receive(|world| &mut world.named_marks, i, answer);
    self.named()[number].run();
    self.system.rest();
    let heard = mem::take(&mut self.notes.lock().unwrap().named);
    assert!(heard.iter().all(|heard| *heard == number), "the timer sends the message it was started with");
  }

  fn receive_state(&mut self, i: usize, answer: Answer) {
    let number = self.receive(|world| &mut world.state_marks, i, answer);
    self.state_timeouts()[number].run();
    self.system.rest();
  }

  fn restart(&mut self) {
    self.before = (self.starts.len(), self.state_timeouts().len());
    self.machine.tell(Kill, self.system.dead_letters());
    self.system.rest();
  }

  fn see(&self, unhandled: bool) -> Seen {
    let notes = self.notes.lock().unwrap();
    let names = || NAMES.into_iter().filter(|name| self.handle.is_timer_active(name)).collect();
    let (named, state_timeouts) = (self.named(), self.state_timeouts());
    let last = state_timeouts.len().checked_sub(1).filter(|last| *last >= self.before.1);
    Seen {
      machine: self.is_alive().then(|| (self.handle.state_name().expect("a running machine has a state"), names())),
      state_timer_active: self.handle.is_state_timer_active(),
      named: (self.before.0..named.len()).filter(|number| named[*number].stands()).collect(),
      state_timeout: last.filter(|last| state_timeouts[*last].waits()),
      dispatch: notes.dispatch.clone(),
      timed_out: notes.timed_out,
      replies: notes.replies.clone(),
      unhandled: if unhandled { notes.unhandled.join(" and ") } else { String::from("none") },
    }
  }
}

/// Plays the steps of a trace, and notes what it has played over all traces.
#[derive(Default)]
struct Replay {
  threads: Option<Arc<Threads>>,
  world: Option<World>,
  dispatches_unhandled: bool,
  played: Rc<RefCell<BTreeSet<String>>>,
}

/// The name of an action. A command of `fsm_timing_replay` starts with a
/// capital.
fn action_of(step: &dyn StepView) -> String {
  let (first, rest) = step.action_taken().split_at(1);
  first.to_lowercase() + rest
}

impl Replay {
  /// The system of the trace before ends first.
  fn start(&mut self, initial: i64) {
    self.world = None;
    self.world = Some(World::new(initial, self.threads.as_ref()));
  }

  fn play(&mut self, step: &dyn StepView) -> Result {
    let action = action_of(step);
    self.dispatches_unhandled = action == "receiveUnhandled";
    match action.as_str() {
      | "init" => self.start(0),
      | "initWithState" => self.start(pick(step, "initialState")?),
      | _ => {
        let world = self.world.as_mut().ok_or_else(|| io::Error::other("a trace starts with its init"))?;
        *world.notes.lock().unwrap() = Notes::default();
        let booked = world.state_timeouts().len();
        let answer = act(world, &action, step)?;
        let notes = world.notes.lock().unwrap();
        let selected = answer.map_or(DEFAULT, Answer::delay);
        for reservation in world.state_timeouts().iter().skip(booked) {
          assert_eq!(reservation.delay, selected, "{action} books the timeout that its answer selects");
        }
        let heard = notes.timed_out || !notes.dispatch.is_empty();
        let marks = action.ends_with("Mark");
        if let Some(Answer { kind, .. }) = answer.filter(|_| heard || !marks) {
          let left: &[&str] = if kind == Kind::Unhandled { &["default"] } else { &[] };
          assert_eq!(notes.unhandled, left, "the default takes what the state function leaves in {action}");
        }
        let suffix = if marks && !heard { " drops" } else { "" };
        self.played.borrow_mut().insert(action + suffix);
      },
    }
    Ok(())
  }
}

/// Takes one step after the first, and returns the answer of the state function
/// that the step has picked.
fn act(world: &mut World, action: &str, step: &dyn StepView) -> Result<Option<Answer>> {
  let answer = || Answer::picked(step);
  let name = || pick::<String>(step, "name");
  match action {
    | "receiveOrdinary" | "receiveOrdinaryReplying" => {
      let answer = answer()?;
      world.tell(Event::Move { answer, replies: action == "receiveOrdinaryReplying" });
      return Ok(Some(answer));
    },
    | "receiveNamedMark" => {
      let answer = answer()?;
      world.receive_named(pick(step, "i")?, answer);
      return Ok(Some(answer));
    },
    | "receiveStateMark" => {
      let answer = answer()?;
      world.receive_state(pick(step, "i")?, answer);
      return Ok(Some(answer));
    },
    | "receiveStop" => world.tell(Event::Stop { replies: false }),
    | "receiveStopReplying" => world.tell(Event::Stop { replies: true }),
    | "replaceWhenUnhandled" => world.tell(Event::Replace(pick(step, "handler")?)),
    | "receiveUnhandled" => world.tell(Event::Unhandled(pick(step, "unhandledEv")?)),
    | "startNamedTimer" => world.start(&name()?, pick(step, "repeat")?),
    | "cancelNamedTimer" => world.control(FsmControl::CancelTimer { sequence: 0, name: name()? }),
    | "namedTimerDue" => world.named_due(&name()?),
    | "stateTimerDue" => world.state_due(),
    | "stopActor" => {
      world.system.stop(&world.machine);
      world.system.rest();
    },
    | "restartActor" => world.restart(),
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(None)
}

impl ReplayDriver for Replay {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.play(step)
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
    let world = replay.world.as_ref().ok_or_else(|| io::Error::other("a trace starts with its init"))?;
    Ok(world.see(replay.dispatches_unhandled))
  }
}

/// Plays a run of `fsm_timing_replay`, whose steps are in `command`.
#[derive(Default)]
struct NamedRun(Replay);

impl ReplayDriver for NamedRun {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &[], nondet: &["command"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.play(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for NamedRun {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<NamedRun> for Seen {
  fn from_driver(run: &NamedRun) -> Result<Self> {
    Self::from_driver(&run.0)
  }
}

fn play_runs(runs: &[&str]) {
  for run in runs {
    if let Err(error) = replay_mbt(SPEC, None, Traces::Run { main: RUNS, run }, NamedRun::default()) {
      panic!("{run}: {error:#}");
    }
  }
}

/// The steps of a walk. A mark that the machine drops counts apart from one that
/// it takes.
const PLAYED: [&str; 14] = [
  "cancelNamedTimer",
  "namedTimerDue",
  "receiveNamedMark",
  "receiveNamedMark drops",
  "receiveOrdinary",
  "receiveOrdinaryReplying",
  "receiveStateMark",
  "receiveStateMark drops",
  "receiveUnhandled",
  "replaceWhenUnhandled",
  "restartActor",
  "startNamedTimer",
  "stateTimerDue",
  "stopActor",
];

#[test]
fn dispatcher_shutdown_does_not_add_an_fsm_timer() {
  let mut world = World::new(0, None);
  world.start("a", false);
  assert_eq!(world.see(false).named, BTreeSet::from([0]));

  world.tell(Event::Stop { replies: false });
  assert!(!world.is_alive());
  assert_eq!(world.see(false).named, BTreeSet::new());
  assert!(world.state_timeouts().is_empty());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_random_walks() {
  play_walks(Replay::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_random_walks_on_threads() {
  play_walks(Replay { threads: Some(Threads::new()), ..Replay::default() });
}

fn play_walks(replay: Replay) {
  let played = Rc::clone(&replay.played);
  if let Err(error) = replay_mbt(SPEC, None, WALKS, replay) {
    panic!("{error:#}");
  }
  assert_eq!(*played.borrow(), PLAYED.map(String::from).into(), "the walks take every step of the spec");
}

/// The steps with an answer of the state function, which may override the
/// timeout of the state.
const ANSWERED: [&str; 4] = ["receiveOrdinary", "receiveOrdinaryReplying", "receiveNamedMark", "receiveStateMark"];
/// The steps in which the machine takes an event, and with it enters a state,
/// which may have a default timeout.
const ENTERED: [&str; 6] = [
  "receiveOrdinary",
  "receiveOrdinaryReplying",
  "receiveNamedMark",
  "receiveStateMark",
  "receiveUnhandled",
  "replaceWhenUnhandled",
];

/// Whether two states differ in nothing but the state timer.
fn same_but_the_state_timer(model: &Seen, real: &Seen) -> bool {
  let rest = |seen: &Seen| (seen.machine.clone(), seen.named.clone(), seen.replies.clone(), seen.timed_out);
  rest(model) == rest(real)
}

/// The broken version books no state timeout where the machine books one.
fn arms_nothing(model: &Seen, real: &Seen) -> bool {
  model.state_timeout.is_none() && real.state_timeout.is_some() && same_but_the_state_timer(model, real)
}

/// The broken version books a state timeout where the machine books none.
fn arms_an_infinite_one(model: &Seen, real: &Seen) -> bool {
  model.state_timeout.is_some() && real.state_timeout.is_none() && same_but_the_state_timer(model, real)
}

/// The broken version still has a named timer that the machine has dropped.
fn keeps_a_timer(model: &Seen, real: &Seen) -> bool {
  let table = |seen: &Seen| seen.machine.clone().map(|(_, table)| table).unwrap_or_default();
  model.state_timer_active == real.state_timer_active && table(model).is_superset(&table(real)) && model != real
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_rejects_each_mutant() {
  type Differs = fn(&Seen, &Seen) -> bool;
  let mutants: [(&str, [&str; 2], &[&str], Differs); 6] = [
    (
      "M01-default-never-arms",
      ["| NoOverride => defaultHasTimeout(targetState)", "| NoOverride => false"],
      &ENTERED,
      arms_nothing,
    ),
    (
      "M02-infinite-arms",
      ["| OverrideInfinite => false", "| OverrideInfinite => true"],
      &ANSWERED,
      arms_an_infinite_one,
    ),
    ("M03-after-does-not-arm", ["| OverrideAfter => true", "| OverrideAfter => false"], &ANSWERED, arms_nothing),
    ("M09-cancel-keeps-the-timer", ["if (matches) false else on", "on"], &["cancelNamedTimer"], keeps_a_timer),
    (
      "M14-accepted-single-stays",
      ["val dropThis = single", "val dropThis = false"],
      &["receiveNamedMark"],
      keeps_a_timer,
    ),
    (
      "M22-restart-keeps-the-timers",
      ["restartClearsTimers: bool = true", "restartClearsTimers: bool = false"],
      &["restartActor"],
      keeps_a_timer,
    ),
  ];
  for (name, [from, to], at, differs) in mutants {
    assert_rejected_at(name, Replay::default(), at, differs, |driver| {
      replay_mbt(SPEC, Some((name, &[(from, to)])), WALKS, driver)
    });
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_stop_reasons() {
  play_runs(&["recordedReasonKeepsTimerUntilItFires", "fsmStateStopRecordsNormal"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_rejects_stop_reason_mutants() {
  let mutants = [
    RunMutant {
      name: "M33-terminate-runs-again",
      from: "val canTerminate = stopReason == NoStopReason",
      to: "val canTerminate = true",
      run: "recordedReasonKeepsTimer",
      at: "ReceiveOrdinary",
      differs: |model: &Seen, real: &Seen| {
        model.machine == Some((0, BTreeSet::new())) && real.machine == Some((0, BTreeSet::from(["a"])))
      },
    },
    RunMutant {
      name: "M34-stop-loses-its-reason",
      from: "receiveStopWith(Normal)",
      to: "receiveStopWith(NoStopReason)",
      run: "fsmStateStopRecordsNormal",
      at: "ReceiveStop",
      differs: |model: &Seen, real: &Seen| model.machine == Some((1, BTreeSet::from(["a"]))) && real.machine.is_none(),
    },
  ];
  assert_rejects_run_mutants(SPEC, RUNS, &mutants, NamedRun::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_the_runs_of_the_fixes() {
  play_runs(&["restartAcceptsPriorStateMarkInUnarmedState", "stopKeepsStateTimerSlot", "namedPayloadOnlyAtMachine"]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_rejects_the_shapes_before_the_fixes() {
  let drops = |model: &Seen, real: &Seen| {
    (model.timed_out, real.timed_out) == (false, true)
      && model.machine == Some((0, BTreeSet::new()))
      && real.machine == Some((2, BTreeSet::new()))
  };
  let mutants = [
    // #356: the guard on the slot drops the prior instance's mark.
    RunMutant {
      name: "G1-guard-on-the-slot",
      from: "if (m.gen == stateGen)",
      to: "if (stActive and m.gen == stateGen)",
      run: "restartAcceptsPriorStateMarkInUnarmedState",
      at: "ReceiveStateMark",
      differs: drops,
    },
    // #424: the instance check drops it.
    RunMutant {
      name: "M06-check-of-the-instance",
      from: "if (m.gen == stateGen)",
      to: "if (m.inst == curInst and m.gen == stateGen)",
      run: "restartAcceptsPriorStateMarkInUnarmedState",
      at: "ReceiveStateMark",
      differs: drops,
    },
    // #361: the stop clears the slot.
    RunMutant {
      name: "M13-stop-clears-the-slot",
      from: "stActive' = if (fromOrdinary) false else stActive,",
      to: "stActive' = false,",
      run: "stopKeepsStateTimerSlot",
      at: "StopActor",
      differs: |model: &Seen, real: &Seen| (model.state_timer_active, real.state_timer_active) == (false, true),
    },
    // #369: the machine reads the starter as the sender.
    RunMutant {
      name: "M31-starter-is-the-sender",
      from: "sender: DeadLetters,",
      to: "sender: Starter,",
      run: "namedPayloadOnlyAtMachine",
      at: "ReceiveNamedMark",
      differs: |model: &Seen, real: &Seen| {
        model.dispatch == [(Endpoint::Machine, Endpoint::Starter)]
          && real.dispatch == [(Endpoint::Machine, Endpoint::DeadLetters)]
      },
    },
    // #369: the message also goes on to the starter.
    RunMutant {
      name: "M32-starter-gets-it-too",
      from: "[(Machine, m.sender)]",
      to: "[(Machine, m.sender), (Starter, Machine)]",
      run: "namedPayloadOnlyAtMachine",
      at: "ReceiveNamedMark",
      differs: |model: &Seen, real: &Seen| model.dispatch.len() == 2 && real.dispatch.len() == 1,
    },
  ];
  assert_rejects_run_mutants(SPEC, RUNS, &mutants, NamedRun::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_replays_initialize_replying_and_when_unhandled() {
  play_runs(&[
    "initializeArmsDefaultTimeout",
    "initializeOnMissingStateArmsNothing",
    "replyingOnStopDeliversBeforeTerminate",
    "replyingOnMissingStateDeliversNothing",
    "whenUnhandledReplacementOverwritesPrevious",
  ]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_timing_rejects_initialize_replying_and_when_unhandled_mutants() {
  const TAKES_A: &str = "ev == UnhandledEventA and handler == CustomUnhandledA";
  let mutants = [
    RunMutant {
      name: "initialize-arms-nothing",
      from: "selectionShouldArm(initialState, ov))",
      to: "false)",
      run: "initializeArms",
      at: "InitWithState",
      differs: arms_nothing,
    },
    RunMutant {
      name: "stop-drops-the-replies",
      from: "receiveStopReplyingWith(reason, replies, replies)",
      to: "receiveStopReplyingWith(reason, replies, [])",
      run: "replyingOnStopDeliversBeforeTerminate",
      at: "ReceiveStopReplying",
      differs: |model, real| model.replies.is_empty() && real.replies == [1, 2],
    },
    RunMutant {
      name: "missing-state-sends-the-replies",
      from: "if (isValidState(effTarget)) reqReplies else []",
      to: "reqReplies",
      run: "replyingOnMissingStateDeliversNothing",
      at: "ReceiveOrdinaryReplying",
      differs: |model, real| model.replies == [1, 2] && real.replies.is_empty(),
    },
    RunMutant {
      name: "old-handler-stands-behind-the-new",
      from: TAKES_A,
      to: "ev == UnhandledEventA and handler != DefaultUnhandled",
      run: "whenUnhandledReplacementOverwritesPrevious",
      at: "ReceiveUnhandled",
      differs: |model, real| (model.unhandled.as_str(), real.unhandled.as_str()) == ("customA", "default"),
    },
    RunMutant {
      name: "new-handler-is-ignored",
      from: TAKES_A,
      to: "false",
      run: "whenUnhandledReplacementOverwritesPrevious",
      at: "ReceiveUnhandled",
      differs: |model, real| (model.unhandled.as_str(), real.unhandled.as_str()) == ("default", "customA"),
    },
  ];
  assert_rejects_run_mutants(SPEC, RUNS, &mutants, NamedRun::default);
}
