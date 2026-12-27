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

//! Model-based tests that replay `specs/fsm_transition.qnt` traces against
//! the transition listeners of a real [`Fsm`] actor via `quint-connect`.
//!
//! The machine is the one of `tests/fsm_transition_property_test.rs`: two
//! states 0 and 1, `"tick"` goes to the other state, `"stay"` stays. It also
//! answers `"probe"` with a `stay` that replies the state and the listener
//! count from its [`FsmView`], and records every reported transition through
//! `on_transition`.
//!
//! How the actions of the model run on the real system:
//!
//! - `subscribe(l)`, `unsubscribe(l)`, `tick`, `stay`: the message is handed to
//!   the machine's `receive` with `receive_directly`, so it does not queue
//!   behind a listener's death-watch notice.
//! - `stopListener(l)`: `ActorSystem::stop` of listener `l`, a function
//!   reference, which closes at once. The machine's notice of the stop waits in
//!   its mailbox.
//! - `processNotice`: `run_until_idle`, which hands the machine every notice
//!   that waits.
//! - `init`: a new system, machine, and pair of listeners.
//! - `stashWork`: `Work` numbered `n` handed to the machine, which stashes it in state 0
//!   and stays; `n` counts the stash as the model does.
//! - `unstashAndGoto`: `"go"` handed to the machine, which calls `unstash_all`
//!   and goes to state 1, so the stashed messages wait at the head of its
//!   mailbox.
//! - `deliverUnstashed`: `run_one`, which hands the machine the oldest of them.
//!   The model keeps a listener's stop notice and an unstashed message from
//!   waiting together (#1546), so `run_one` delivers that message alone.
//!
//! What the compared state is made of. Observed on the real system:
//! `state` and the size of `listeners` (the probe's reply), `lastFrom` and
//! `lastTo` (the last `on_transition` call), the stopped listeners
//! (`pending` and `gone` together, from `is_actor_terminated`), `liveNotified`
//! (listeners whose function received a `Transition`), `sentToStopped`
//! (listeners a `Transition` was dead-lettered to), and `currentSent`
//! (listeners whose function has received a `CurrentState`). Bookkeeping that
//! follows the model: `liveNotified` and `sentToStopped` are refreshed only by
//! `tick` and `stay`, as in the model; any other action that delivers or
//! dead-letters a `Transition` fails the step. `tickLast`, `stayLast`, and the
//! split of the stopped listeners into `pending` and `gone` are not compared.
//!
//! The machine's data is an `Arc<i32>` that a transition replaces with the
//! other number (#1546). Also observed: the `(previous, next)` data of the
//! last `on_transition_with_data` call (`transitionPrevData`,
//! `transitionNextData`), whether the next data outlives its transition
//! (`nextStateData` is not `NoData`: the next data has a second strong
//! reference besides the machine's current data), the stashed messages the
//! machine handled in state 1 (`deliveredWork`), and whether it ever handled
//! one in state 0 (`deliveredInOldState`).

use alloc::{collections::BTreeSet, format, vec::Vec};

use spin::Mutex;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::fsm::CurrentState;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::SubscribeTransitionCallBack;
use crate::kernel::actor::fsm::Transition;
use crate::kernel::actor::fsm::UnsubscribeTransitionCallBack;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, TraceMutant};

/// The listener ids of the model.
use alloc::string::String;
use core::any::Any;
use std::io;
const LISTENERS: [i64; 2] = [1, 2];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Notice {
  Current(i32),
  Transition(i32, i32),
}

/// What the system reported, in arrival order.
#[derive(Default)]
struct Log {
  /// Notices each listener's function received, indexed by `l - 1`.
  inbox: [Vec<Notice>; 2],
  /// `Transition`s dead-lettered to each listener, indexed by `l - 1`.
  dead: [Vec<Notice>; 2],
  /// `(from, to)` of each `on_transition` call.
  reported: Vec<(i32, i32)>,
  /// The last `(state, listener count)` the probe answered.
  probe: Option<(i32, usize)>,
  /// `(previous, next)` data of each `on_transition_with_data` call.
  data: Vec<(i32, i32)>,
  /// The next data of the last transition, to see whether it outlives it.
  next: Option<Weak<i32>>,
  /// `(n, state)` of each stashed `Work` the machine handled again after
  /// `unstash_all`: in state 1 as the model wants, or in state 0, the state
  /// it was stashed in.
  work: Vec<(i64, i32)>,
  /// The sends of the `Work` messages the machine has stashed.
  stashed: BTreeSet<u64>,
}

/// A message the machine stashes in state 0 and handles in state 1: the
/// model's number `n`, and `send`, which tells this send apart from every
/// other (`n` starts again after each unstash).
#[derive(Clone, Copy)]
struct Work {
  n: i64,
  send: u64,
}

fn notice_of(message: &Message) -> Option<Notice> {
  if let Some(current) = message.downcast_ref::<CurrentState<i32>>() {
    return Some(Notice::Current(current.state));
  }
  message.downcast_ref::<Transition<i32>>().map(|transition| Notice::Transition(transition.from, transition.to))
}

/// Held by each closure the fixture hands to the system. Its `drop` records
/// its name and sends a message into the system, so a closure the system
/// drops while it holds its own state re-enters it from `Drop`.
struct DropProbe {
  name: &'static str,
  reentry: ActorRef,
  released: Arc<Mutex<Vec<&'static str>>>,
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    self.reentry.tell(self.name, self.reentry.clone());
    self.released.lock().push(self.name);
  }
}

fn machine(context: &mut ActorContext<'_>, log: Arc<Mutex<Log>>, probe: Arc<DropProbe>) -> Fsm<i32, Arc<i32>> {
  let mut fsm = Fsm::new(context);
  let reported = log.clone();
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &i32, to: &i32| {
    let _held = &probe;
    reported.lock().reported.push((*from, *to));
  });
  let data = log.clone();
  fsm.on_transition_with_data(
    move |_context: &mut ActorContext<'_>, _from: &i32, _to: &i32, previous: &Arc<i32>, next: &Arc<i32>| {
      let mut log = data.lock();
      log.data.push((**previous, **next));
      log.next = Some(Arc::downgrade(next));
    },
  );
  fsm.start_with(0, Arc::new(0));
  for state in [0, 1] {
    let log = log.clone();
    fsm.when(state, move |context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, data: &Arc<i32>| {
      if let Some(Work { n, send }) = event.downcast_ref::<Work>().copied() {
        let mut log = log.lock();
        if state == 1 {
          log.work.push((n, state));
        } else {
          // A send stashed before is back from `unstash_all` in the old state.
          if !log.stashed.insert(send) {
            log.work.push((n, state));
          }
          context.stash().expect("the stash takes the event being handled");
        }
        return Ok(Some(FsmState::stay()));
      }
      let Some(&received) = event.downcast_ref::<&'static str>() else {
        return Ok(None);
      };
      match received {
        | "tick" => Ok(Some(FsmState::goto(1 - state).using(Arc::new(1 - **data)))),
        | "same" => Ok(Some(FsmState::goto(state).using(Arc::new(1 - **data)))),
        | "go" if state == 0 => {
          context.unstash_all();
          Ok(Some(FsmState::goto(1).using(Arc::new(1 - **data))))
        },
        | "stay" => Ok(Some(FsmState::stay())),
        | "probe" => Ok(Some(FsmState::stay().replying((*view.state_name(), view.listener_count())))),
        | _ => Ok(None),
      }
    });
  }
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// One system with the machine, its two listeners, and the probe's reply
/// address.
struct World {
  system: ActorSystem,
  fsm: ActorRef,
  listeners: [ActorRef; 2],
  prober: ActorRef,
  log: Arc<Mutex<Log>>,
  /// The probe each registration holds, to check that tearing the system
  /// down releases it.
  probes: Vec<Weak<DropProbe>>,
  released: Arc<Mutex<Vec<&'static str>>>,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("FsmTransitionMbt", Arc::new(ChannelBoundary::new()));
    let log = Arc::new(Mutex::new(Log::default()));
    let released = Arc::new(Mutex::new(Vec::new()));
    let reentry = system.dead_letters();
    let mut probes = Vec::new();
    let mut probe = |name: &'static str| {
      let probe = Arc::new(DropProbe { name, reentry: reentry.clone(), released: released.clone() });
      probes.push(Arc::downgrade(&probe));
      probe
    };
    let listeners = [(0, "listener-1"), (1, "listener-2")].map(|(index, name)| {
      let inbox = log.clone();
      let held = probe(name);
      system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
        let _held = &held;
        if let Some(notice) = notice_of(&message) {
          inbox.lock().inbox[index].push(notice);
        }
      })
    });
    let watched = listeners.clone();
    let dead = log.clone();
    let held = probe("dead-letters");
    let dead_letters = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
      let _held = &held;
      let Some(letter) = message.downcast_ref::<DeadLetter>() else {
        return;
      };
      let Some(notice @ Notice::Transition(..)) = notice_of(letter.message()) else {
        return;
      };
      if let Some(index) = watched.iter().position(|listener| listener == letter.recipient()) {
        dead.lock().dead[index].push(notice);
      }
    });
    assert!(system.event_stream().subscribe(Some(dead_letters), EventClass::of::<DeadLetter>()));
    let answers = log.clone();
    let held = probe("prober");
    let prober = system.function_ref("prober", move |_: Option<&ActorRef>, message: Message| {
      let _held = &held;
      if let Some(answer) = message.downcast_ref::<(i32, usize)>() {
        answers.lock().probe = Some(*answer);
      }
    });
    let machine_log = log.clone();
    let held = probe("fsm");
    let fsm = system.actor_of(Props::with_context(move |context| machine(context, machine_log.clone(), held.clone())));
    system.run_until_idle();
    Self { system, fsm, listeners, prober, log, probes, released }
  }

  fn listener(&self, l: i64) -> Result<&ActorRef> {
    match l {
      | 1 | 2 => Ok(&self.listeners[(l - 1) as usize]),
      | _ => Err(io::Error::other(format!("unexpected listener `{l}`")).into()),
    }
  }

  fn direct<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.system.downgrade().receive_directly(&self.fsm, Message::new(message), sender);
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
  Subscribe(i64),
  Unsubscribe(i64),
  StopListener(i64),
  ProcessNotice,
  Tick,
  GotoSameState,
  Stay,
  StashWork,
  UnstashAndGoto,
  DeliverUnstashed,
}

impl Action {
  fn of(step: &dyn StepView) -> Result<Self> {
    Ok(match step.action_taken() {
      | "init" => Self::Init,
      | "subscribe" => Self::Subscribe(pick_i64(step, "l")?),
      | "unsubscribe" => Self::Unsubscribe(pick_i64(step, "l")?),
      | "stopListener" => Self::StopListener(pick_i64(step, "l")?),
      | "processNotice" => Self::ProcessNotice,
      | "tick" => Self::Tick,
      | "gotoSameState" => Self::GotoSameState,
      | "stay" => Self::Stay,
      | "stashWork" => Self::StashWork,
      | "unstashAndGoto" => Self::UnstashAndGoto,
      | "deliverUnstashed" => Self::DeliverUnstashed,
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    })
  }
}

/// The compared state. The model's `listeners` is compared by its size, and
/// its `pending` and `gone` by their union, the listeners that have stopped.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct FsmTransitionState {
  state: i64,
  last_from: i64,
  last_to: i64,
  listener_count: usize,
  stopped: BTreeSet<i64>,
  live_notified: BTreeSet<i64>,
  sent_to_stopped: BTreeSet<i64>,
  current_sent: BTreeSet<i64>,
  transition_prev_data: i64,
  transition_next_data: i64,
  next_state_data_kept: bool,
  delivered_work: Vec<i64>,
  delivered_in_old_state: bool,
}

/// A variant of the model, read by its tag only.
#[derive(Deserialize)]
struct Tagged {
  tag: String,
}

#[derive(Deserialize)]
struct SpecState {
  state: i64,
  listeners: BTreeSet<i64>,
  pending: BTreeSet<i64>,
  gone: BTreeSet<i64>,
  #[serde(rename = "lastFrom")]
  last_from: i64,
  #[serde(rename = "lastTo")]
  last_to: i64,
  #[serde(rename = "liveNotified")]
  live_notified: BTreeSet<i64>,
  #[serde(rename = "sentToStopped")]
  sent_to_stopped: BTreeSet<i64>,
  #[serde(rename = "currentSent")]
  current_sent: BTreeSet<i64>,
  #[serde(rename = "transitionPrevData")]
  transition_prev_data: i64,
  #[serde(rename = "transitionNextData")]
  transition_next_data: i64,
  #[serde(rename = "nextStateData")]
  next_state_data: Tagged,
  #[serde(rename = "deliveredWork")]
  delivered_work: Vec<i64>,
  #[serde(rename = "deliveredInOldState")]
  delivered_in_old_state: bool,
}

impl From<SpecState> for FsmTransitionState {
  fn from(spec: SpecState) -> Self {
    Self {
      state: spec.state,
      last_from: spec.last_from,
      last_to: spec.last_to,
      listener_count: spec.listeners.len(),
      stopped: spec.pending.union(&spec.gone).copied().collect(),
      live_notified: spec.live_notified,
      sent_to_stopped: spec.sent_to_stopped,
      current_sent: spec.current_sent,
      transition_prev_data: spec.transition_prev_data,
      transition_next_data: spec.transition_next_data,
      next_state_data_kept: spec.next_state_data.tag != "NoData",
      delivered_work: spec.delivered_work,
      delivered_in_old_state: spec.delivered_in_old_state,
    }
  }
}

struct FsmTransitionDriver {
  world: World,
  /// How many notices of each listener's inbox and dead letters were read.
  read: [(usize, usize); 2],
  /// How many `on_transition` calls were read.
  reported_read: usize,
  /// How many messages the machine has stashed, which numbers the next one.
  stashed: i64,
  /// How many `Work` messages the replay has sent.
  sends: u64,
  observed: FsmTransitionState,
}

impl Default for FsmTransitionDriver {
  fn default() -> Self {
    let mut driver = Self {
      world: World::new(),
      read: [(0, 0); 2],
      reported_read: 0,
      stashed: 0,
      sends: 0,
      observed: empty_observation(),
    };
    driver.observe(Action::Init).expect("a new system observes cleanly");
    driver
  }
}

fn empty_observation() -> FsmTransitionState {
  FsmTransitionState {
    state: 0,
    last_from: 0,
    last_to: 0,
    listener_count: 0,
    stopped: BTreeSet::new(),
    live_notified: BTreeSet::new(),
    sent_to_stopped: BTreeSet::new(),
    current_sent: BTreeSet::new(),
    transition_prev_data: 0,
    transition_next_data: 0,
    next_state_data_kept: false,
    delivered_work: Vec::new(),
    delivered_in_old_state: false,
  }
}

impl FsmTransitionDriver {
  fn apply(&mut self, action: Action) -> Result {
    let sender = self.world.system.dead_letters();
    match action {
      | Action::Init => {
        self.world = World::new();
        self.read = [(0, 0); 2];
        self.reported_read = 0;
        self.stashed = 0;
        self.observed = empty_observation();
      },
      | Action::Subscribe(l) => self.world.direct(SubscribeTransitionCallBack(self.world.listener(l)?.clone()), sender),
      | Action::Unsubscribe(l) => {
        self.world.direct(UnsubscribeTransitionCallBack(self.world.listener(l)?.clone()), sender);
        self.observed.current_sent.remove(&l);
      },
      | Action::StopListener(l) => {
        let listener = self.world.listener(l)?.clone();
        self.world.system.stop(&listener);
      },
      | Action::ProcessNotice => self.world.system.run_until_idle(),
      | Action::Tick => self.world.direct("tick", sender),
      | Action::GotoSameState => self.world.direct("same", sender),
      | Action::Stay => self.world.direct("stay", sender),
      | Action::StashWork => {
        self.stashed += 1;
        self.sends += 1;
        self.world.direct(Work { n: self.stashed, send: self.sends }, sender);
      },
      | Action::UnstashAndGoto => {
        self.stashed = 0;
        self.world.direct("go", sender);
      },
      | Action::DeliverUnstashed => {
        self.world.system.run_one();
      },
    }
    self.observe(action)
  }

  /// Reads what `action` caused, then asks the machine for its state and
  /// listener count. The probe's own `stay` is read past, not counted.
  fn observe(&mut self, action: Action) -> Result {
    let mut live = BTreeSet::new();
    let mut dead = BTreeSet::new();
    {
      let log = self.world.log.lock();
      for (index, l) in LISTENERS.iter().enumerate() {
        let (inbox_read, dead_read) = self.read[index];
        for notice in &log.inbox[index][inbox_read..] {
          match notice {
            | Notice::Current(_) => {
              self.observed.current_sent.insert(*l);
            },
            | Notice::Transition(..) => {
              live.insert(*l);
            },
          }
        }
        if log.dead[index].len() > dead_read {
          dead.insert(*l);
        }
      }
      if let Some((from, to)) = log.reported[self.reported_read..].last() {
        self.observed.last_from = i64::from(*from);
        self.observed.last_to = i64::from(*to);
      }
    }
    {
      let log = self.world.log.lock();
      if let Some((previous, next)) = log.data.last() {
        self.observed.transition_prev_data = i64::from(*previous);
        self.observed.transition_next_data = i64::from(*next);
      }
      self.observed.next_state_data_kept = log.next.as_ref().is_some_and(|next| next.strong_count() > 1);
      self.observed.delivered_work = log.work.iter().filter(|(_, state)| *state == 1).map(|(n, _)| *n).collect();
      self.observed.delivered_in_old_state = log.work.iter().any(|(_, state)| *state == 0);
    }
    match action {
      | Action::Tick | Action::GotoSameState | Action::Stay | Action::StashWork | Action::UnstashAndGoto => {
        self.observed.live_notified = live;
        self.observed.sent_to_stopped = dead;
      },
      | Action::Init
      | Action::Subscribe(_)
      | Action::Unsubscribe(_)
      | Action::StopListener(_)
      | Action::ProcessNotice
      | Action::DeliverUnstashed => {
        if !live.is_empty() || !dead.is_empty() {
          return Err(
            io::Error::other(format!("{action:?} sent a Transition: live to {live:?}, dead to {dead:?}")).into(),
          );
        }
      },
    }

    let prober = self.world.prober.clone();
    self.world.direct("probe", prober);
    let mut log = self.world.log.lock();
    let (state, count) =
      log.probe.take().ok_or_else(|| io::Error::other(format!("no probe answer after {action:?}")))?;
    self.observed.state = i64::from(state);
    self.observed.listener_count = count;
    for (index, read) in self.read.iter_mut().enumerate() {
      *read = (log.inbox[index].len(), log.dead[index].len());
    }
    self.reported_read = log.reported.len();
    drop(log);
    self.observed.stopped = LISTENERS
      .iter()
      .zip(&self.world.listeners)
      .filter(|(_, listener)| self.world.system.is_actor_terminated(listener))
      .map(|(l, _)| *l)
      .collect();
    if action == Action::ProcessNotice {
      for l in &self.observed.stopped {
        self.observed.current_sent.remove(l);
      }
    }
    Ok(())
  }
}

impl State<FsmTransitionDriver> for FsmTransitionState {
  fn from_driver(driver: &FsmTransitionDriver) -> Result<Self> {
    let observed = &driver.observed;
    Ok(Self {
      state: observed.state,
      last_from: observed.last_from,
      last_to: observed.last_to,
      listener_count: observed.listener_count,
      stopped: observed.stopped.clone(),
      live_notified: observed.live_notified.clone(),
      sent_to_stopped: observed.sent_to_stopped.clone(),
      current_sent: observed.current_sent.clone(),
      transition_prev_data: observed.transition_prev_data,
      transition_next_data: observed.transition_next_data,
      next_state_data_kept: observed.next_state_data_kept,
      delivered_work: observed.delivered_work.clone(),
      delivered_in_old_state: observed.delivered_in_old_state,
    })
  }
}

impl ReplayDriver for FsmTransitionDriver {
  type State = FsmTransitionState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.apply(Action::of(step)?)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FsmTransitionDriver {
  type State = FsmTransitionState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transition_matches_quint_spec() {
  run_mbt(
    "fsm_transition_matches_quint_spec",
    "../../crates/actor/kernel/specs/interface/fsm_transition_contract.qnt",
    None,
    "0x194",
    // 50 traces of 20 steps never resubscribe a listener whose notice was
    // processed; 200 of 30 do so 17 times with this seed.
    200,
    30,
    FsmTransitionDriver::default(),
  );
}

/// Runs `actions` from a fresh system and returns what the driver observed.
fn observe_after(actions: &[Action]) -> FsmTransitionState {
  let mut driver = FsmTransitionDriver::default();
  for action in actions {
    driver.apply(*action).unwrap_or_else(|err| panic!("{action:?}: {err}"));
  }
  FsmTransitionState::from_driver(&driver).unwrap()
}

fn set(listeners: &[i64]) -> BTreeSet<i64> {
  listeners.iter().copied().collect()
}

// Every closure the fixture hands to the system (the listeners' and the
// dead-letter subscriber's functions, the probe's reply address, and the
// machine's factory and `on_transition`) is released when the system is torn
// down, and each one's `Drop` can send into the system without re-entering
// a held lock.
#[test]
fn tearing_the_system_down_releases_every_registered_closure() {
  use Action::*;
  let mut driver = FsmTransitionDriver::default();
  for action in [Subscribe(1), Subscribe(2), Tick, StopListener(1), Tick, ProcessNotice, Stay, Unsubscribe(2)] {
    driver.apply(action).unwrap_or_else(|err| panic!("{action:?}: {err}"));
  }
  let log = Arc::downgrade(&driver.world.log);
  let probes = driver.world.probes.clone();
  let released = driver.world.released.clone();
  assert!(probes.iter().all(|probe| probe.upgrade().is_some()), "the probes are held while the system runs");

  drop(driver);

  assert!(log.upgrade().is_none(), "a registered closure still holds the log");
  for probe in &probes {
    assert!(probe.upgrade().is_none(), "a registered closure was not released");
  }
  let mut released = released.lock().clone();
  released.sort_unstable();
  assert_eq!(released, ["dead-letters", "fsm", "listener-1", "listener-2", "prober"]);
}

// The input of the model's `stopThenTickThenProcessTest`.
#[test]
fn a_tick_between_a_stop_and_its_notice_is_dead_lettered() {
  use Action::*;
  let after_tick = observe_after(&[Init, Subscribe(1), StopListener(1), Tick]);
  assert_eq!(after_tick.live_notified, set(&[]));
  assert_eq!(after_tick.sent_to_stopped, set(&[1]));
  assert_eq!(after_tick.listener_count, 1, "the notice has not been processed yet");

  let after_notice = observe_after(&[Init, Subscribe(1), StopListener(1), Tick, ProcessNotice]);
  assert_eq!(after_notice.listener_count, 0);
  assert_eq!(after_notice.stopped, set(&[1]));
}

// The input of the model's `stayDoesNotNotifyTest` and of its negative
// control `bugStayNotifiesTest` (`stayBugNotifies` in place of `stay`).
#[test]
fn a_stay_notifies_no_listener() {
  use Action::*;
  let observed = observe_after(&[Init, Subscribe(1), Stay]);
  assert_eq!(observed.live_notified, set(&[]), "a stay notified a listener: {observed:?}");
  assert_eq!(observed.sent_to_stopped, set(&[]));
  assert_eq!((observed.last_from, observed.last_to), (0, 0));
}

// The input of the model's negative control `bugKeepsStoppedListenerTest`
// (`processNoticeBugKeeps` in place of `processNotice`).
#[test]
fn a_processed_notice_removes_the_stopped_listener() {
  use Action::*;
  let observed = observe_after(&[Init, Subscribe(1), StopListener(1), ProcessNotice]);
  assert_eq!(observed.listener_count, 0, "the stopped listener is still in the set: {observed:?}");
  assert_eq!(observed.stopped, set(&[1]));
}

// The input of the model's `subscribeStoppedListenerTest`: a stopped
// listener subscribed again stays in the set until its new notice is
// processed, and a tick meanwhile is only dead-lettered to it.
#[test]
fn a_resubscribed_stopped_listener_leaves_when_its_notice_is_processed() {
  use Action::*;
  let resubscribed = [Init, Subscribe(1), StopListener(1), ProcessNotice, Subscribe(1)];
  let observed = observe_after(&resubscribed);
  assert_eq!(
    observed.current_sent,
    set(&[]),
    "a stopped listener receives no CurrentState on resubscribe: {observed:?}"
  );
  assert_eq!(observed.stopped, set(&[1]));
  assert_eq!(observed.listener_count, 1, "{observed:?}");

  let after_tick = observe_after(&[&resubscribed[..], &[Tick]].concat());
  assert_eq!(after_tick.live_notified, set(&[]));
  assert_eq!(after_tick.sent_to_stopped, set(&[1]));

  let after_notice = observe_after(&[&resubscribed[..], &[Tick, ProcessNotice]].concat());
  assert_eq!(after_notice.listener_count, 0, "{after_notice:?}");
}

type Mutant = TraceMutant<'static, FsmTransitionState>;

// Negative controls (#739): each mutant puts one of the defects the spec
// names in place of the action it breaks, and the real FSM rejects its traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_transition_rejects_each_mutant() {
  assert_rejects_mutants(
    "fsm_transition_matches_quint_spec",
    "../../crates/actor/kernel/specs/interface/fsm_transition_contract.qnt",
    None,
    ("0x194", 200, 30),
    &[
      // A stay notifies the listeners as a transition does.
      Mutant {
        name: "stay-notifies",
        from: "action stay = all {",
        to: "action stay = stayBugNotifies\n  action stayFixed = all {",
        // A stay that notifies records a transition and sends its notices.
        differs: |model, rust| {
          (model.last_from, model.last_to, &model.live_notified, &model.sent_to_stopped)
            != (rust.last_from, rust.last_to, &rust.live_notified, &rust.sent_to_stopped)
        },
      },
      // The notice of a stopped listener leaves it subscribed.
      Mutant {
        name: "notice-keeps-the-listener",
        from: "action processNotice = all {",
        to: "action processNotice = processNoticeBugKeeps\n  action processNoticeFixed = all {",
        differs: |model, rust| model.listener_count != rust.listener_count,
      },
      // A transition keeps the next data after it ends (#1546).
      Mutant {
        name: "next-state-data-leaks",
        from: "action tick = all {",
        to: "action tick = tickBugLeaksNextData\n  action tickFixed = all {",
        differs: |model, rust| model.next_state_data_kept != rust.next_state_data_kept,
      },
      // The unstashed messages are handled in the old state (#1546).
      Mutant {
        name: "unstash-in-old-state",
        from: "action unstashAndGoto = all {",
        to: "action unstashAndGoto = unstashBugOldState\n  action unstashAndGotoFixed = all {",
        differs: |model, rust| model.delivered_in_old_state != rust.delivered_in_old_state,
      },
      // Re-subscribing after unsubscribe omits CurrentState (#1857).
      Mutant {
        name: "resubscribe-omits-current-state",
        from: "action subscribe(l: int): bool = all {",
        to: "action subscribe(l: int): bool = subscribeBugNoCurrent(l)\n  action subscribeFixed(l: int): bool = all {",
        differs: |model, rust| model.current_sent != rust.current_sent,
      },
      // goto(currentState) skips notifying listeners (#1856).
      Mutant {
        name: "goto-same-state-omits-notice",
        from: "action gotoSameState = all {",
        to: "action gotoSameState = gotoSameStateBugOmitsNotice\n  action gotoSameStateFixed = all {",
        differs: |model, rust| {
          (&model.live_notified, &model.sent_to_stopped) != (&rust.live_notified, &rust.sent_to_stopped)
        },
      },
    ],
    FsmTransitionDriver::default,
  );
}
