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

//! Replays `crates/actor/bundle/specs/detached_future.qnt` on a real
//! [`DetachedFuture`] and a registered dispatcher of a real system, via
//! `quint-connect` (#2587, stage 1b).
//!
//! The executor of the dispatcher keeps the polls until the walk lets a thread run
//! one, and the work stays in its poll until the walk says how the poll ends. So a
//! wake of the walk really comes while another thread polls, and no state depends on
//! how fast a thread is.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::sync::{Arc, Weak};
use core::future::Future;
use core::pin::Pin;
use core::result;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::io;
use std::sync::{mpsc, Mutex};
use std::thread::{self, JoinHandle};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::DetachedFuture;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use crate::kernel::message::Message;
use crate::kernel::sync::{into_waker, ArcWake};
use crate::kernel::tests::{
  assert_rejects_mutants, assert_rejects_mutants_at, dilated, run_mbt, ChannelBoundary, CondvarSignal, TraceMutant,
};

const SPEC: &str = "../../crates/actor/bundle/specs/detached_future.qnt";
const SEED: &str = "0x2587";
const SAMPLES: usize = 200;
const STEPS: usize = 16;
const DISPATCHER: &str = "plugin-dispatcher";
/// How long a thread gets to begin a poll. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// The polls that wait at the dispatcher, and whether it refuses further ones.
#[derive(Default)]
struct Dispatched {
  waiting: Mutex<VecDeque<Runnable>>,
  refuses: AtomicBool,
}

type Turns = Arc<Dispatched>;

/// Keeps the tasks of the dispatcher for the walk, whichever executor took them.
struct KeepingExecutor(Turns);

impl DispatcherExecutor for KeepingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    if self.0.refuses.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task));
    }
    self.0.waiting.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

struct KeepingFactory(Turns);

impl DispatcherExecutorFactory for KeepingFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(KeepingExecutor(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// How the walk ends a poll.
enum End {
  Pends,
  Returns,
  Panics,
}

#[derive(Default)]
struct Seen {
  polling: usize,
  polls: usize,
  released: bool,
  waker: Option<Waker>,
}

/// The work, which stays in each poll until the walk ends it.
struct Work {
  seen: Arc<Mutex<Seen>>,
  begun: mpsc::Sender<()>,
  ends: mpsc::Receiver<End>,
  result: Weak<()>,
}

impl Future for Work {
  /// Counted by the walk, which has the only other one.
  type Output = Option<Arc<()>>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = {
      let mut seen = self.seen.lock().unwrap();
      seen.polling += 1;
      seen.polls += 1;
      seen.waker.replace(context.waker().clone())
    };
    drop(previous);
    self.begun.send(()).ok();
    // A walk that is over ends the work, too.
    let end = self.ends.recv().unwrap_or(End::Returns);
    self.seen.lock().unwrap().polling -= 1;
    match end {
      | End::Pends => Poll::Pending,
      | End::Returns => Poll::Ready(self.result.upgrade()),
      | End::Panics => panic!("the walk ends the work with a panic"),
    }
  }
}

impl Drop for Work {
  fn drop(&mut self) {
    self.seen.lock().unwrap().released = true;
  }
}

/// Hands the dispatcher it runs on to the walk.
struct Plugin(mpsc::Sender<Arc<dyn TaskExecutor>>);

impl Actor for Plugin {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.0.send(context.dispatcher()).ok();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

fn next_turn(turns: &Turns) -> Option<Runnable> {
  turns.waiting.lock().unwrap().pop_front()
}

fn run_system(system: &mut ActorSystem, turns: &Turns) {
  system.run_until_idle();
  while let Some(turn) = next_turn(turns) {
    turn.run();
    system.run_until_idle();
  }
}

/// Takes the dispatcher from an actor that runs on it, as a plugin does. The actor has
/// stopped when the walk begins, so the dispatcher only gets the polls.
fn dispatcher_of_an_actor(system: &mut ActorSystem, turns: &Turns) -> Result<Arc<dyn TaskExecutor>> {
  let (send, received) = mpsc::channel();
  let plugin = system.actor_of(Props::new(move || Plugin(send.clone())).with_dispatcher(DISPATCHER));
  run_system(system, turns);
  let dispatcher = received.try_recv()?;
  system.stop(&plugin);
  run_system(system, turns);
  Ok(dispatcher)
}

/// Counts how often the one that waits is woken. A waker that is kept holds it.
#[derive(Default)]
struct Waiter {
  wakes: AtomicUsize,
}

impl ArcWake for Waiter {
  fn wake_by_ref(&self) {
    self.wakes.fetch_add(1, Ordering::AcqRel);
  }
}

type Detached = DetachedFuture<Option<Arc<()>>>;

/// One walk: the system, the work, and the one that waits for it.
struct Walk {
  system: Option<ActorSystem>,
  turns: Turns,
  seen: Arc<Mutex<Seen>>,
  begun: mpsc::Receiver<()>,
  ends: mpsc::Sender<End>,
  /// The thread of the poll that runs. The first one returns the future.
  polling: Option<JoinHandle<Option<Detached>>>,
  waiting: Option<Detached>,
  waiter: Arc<Waiter>,
  answered: bool,
  result: Arc<()>,
}

impl Walk {
  fn start() -> Result<Self> {
    let turns = Turns::default();
    let factory = Arc::new(KeepingFactory(Arc::clone(&turns)));
    let dispatchers = Dispatchers::with_defaults().with_executor(DISPATCHER, factory, Throughput::new(5));
    let setup =
      ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(Signals))).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("DetachedFutureReplay", Arc::new(ChannelBoundary::new()), setup);
    let context = dispatcher_of_an_actor(&mut system, &turns)?;
    let seen = Arc::<Mutex<Seen>>::default();
    let ((begin, begun), (end, ends)) = (mpsc::channel(), mpsc::channel());
    let result = Arc::new(());
    let work = Work { seen: Arc::clone(&seen), begun: begin, ends, result: Arc::downgrade(&result) };
    let polling = Some(thread::spawn(move || Some(DetachedFuture::start(work, context))));
    let walk = Self {
      system: Some(system),
      turns,
      seen,
      begun,
      ends: end,
      polling,
      waiting: None,
      waiter: Arc::default(),
      answered: false,
      result,
    };
    walk.begun.recv_timeout(dilated(HUNG))?;
    Ok(walk)
  }

  fn turn(&self) -> Result<Runnable> {
    next_turn(&self.turns).ok_or_else(|| io::Error::other("no poll waits at the dispatcher").into())
  }

  fn begin(&mut self) -> Result {
    let turn = self.turn()?;
    self.polling = Some(thread::spawn(move || {
      turn.run();
      None
    }));
    Ok(self.begun.recv_timeout(dilated(HUNG))?)
  }

  /// Ends the poll and waits until its thread has handed over what follows.
  fn end(&mut self, end: End) -> Result {
    let polling = self.polling.take().ok_or_else(|| io::Error::other("no poll runs"))?;
    self.ends.send(end)?;
    let future = polling.join().map_err(|_| io::Error::other("the poll unwound into its thread"))?;
    if future.is_some() {
      self.waiting = future;
    }
    Ok(())
  }

  fn wake(&self) -> Result {
    let waker = self.seen.lock().unwrap().waker.clone();
    waker.ok_or_else(|| io::Error::other("the store has no waker"))?.wake();
    Ok(())
  }

  /// Lets the dispatcher refuse the poll that `act` asks for.
  fn refused(&mut self, act: impl FnOnce(&mut Self) -> Result) -> Result {
    self.turns.refuses.store(true, Ordering::Release);
    let acted = act(self);
    self.turns.refuses.store(false, Ordering::Release);
    acted
  }

  fn system_goes(&mut self) -> Result {
    let mut system = self.system.take().ok_or_else(|| io::Error::other("the system is gone"))?;
    let end = system.terminate();
    system.run_until_idle();
    drop(system);
    if end.is_completed() {
      Ok(())
    } else {
      Err(io::Error::other("the system has not ended").into())
    }
  }

  fn act(&mut self, action: &str) -> Result {
    match action {
      | "wake" => self.wake()?,
      | "pollBegins" => self.begin()?,
      | "pollPends" => self.end(End::Pends)?,
      | "pollReturns" => self.end(End::Returns)?,
      | "pollPanics" => self.end(End::Panics)?,
      | "wakeRefused" => self.refused(|walk| walk.wake())?,
      | "pollPendsRefused" => self.refused(|walk| walk.end(End::Pends))?,
      | "turnLost" => drop(self.turn()?),
      | "waiterGoes" => drop(self.waiting.take()),
      | "systemGoes" => self.system_goes()?,
      | "storeForgets" => {
        let waker = self.seen.lock().unwrap().waker.take();
        drop(waker);
      },
      | "rests" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    if let Some(waiting) = self.waiting.as_mut().filter(|_| !self.answered) {
      let waker = into_waker(Arc::clone(&self.waiter));
      self.answered = Pin::new(waiting).poll(&mut Context::from_waker(&waker)).is_ready();
    }
    Ok(())
  }
}

/// What the model and the real future are compared by.
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  polling: usize,
  queued: usize,
  polls: usize,
  released: bool,
  answered: bool,
  waiter_held: bool,
  waiter_wakes: usize,
  result_kept: bool,
}

#[derive(Default)]
struct DetachedDriver(Option<Walk>);

impl State<DetachedDriver> for Observed {
  fn from_driver(driver: &DetachedDriver) -> Result<Self> {
    let walk = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk begins with its start"))?;
    let seen = walk.seen.lock().unwrap();
    Ok(Self {
      polling: seen.polling,
      queued: walk.turns.waiting.lock().unwrap().len(),
      polls: seen.polls,
      released: seen.released,
      answered: walk.answered,
      waiter_held: Arc::strong_count(&walk.waiter) > 1,
      waiter_wakes: walk.waiter.wakes.load(Ordering::Acquire),
      result_kept: Arc::strong_count(&walk.result) > 1,
    })
  }
}

impl Driver for DetachedDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    match (step.action_taken.as_str(), self.0.as_mut()) {
      | ("init", _) => {
        self.0 = Some(Walk::start()?);
        Ok(())
      },
      | (action, Some(walk)) => walk.act(action),
      | (action, None) => Err(io::Error::other(format!("{action} before the start of a walk")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_detached_future_follows_the_model() {
  run_mbt("detached_future", SPEC, None, SEED, SAMPLES, STEPS, DetachedDriver::default());
}

const INIT: &str = "action init = initWith(\"correct\")";

const fn mutant(
  name: &'static str,
  to: &'static str,
  differs: fn(&Observed, &Observed) -> bool,
) -> TraceMutant<'static, Observed> {
  TraceMutant { name, from: INIT, to, differs }
}

/// Each broken mode of the model leaves the real future at the step that breaks its
/// rule, and there in the way the rule says.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_detached_future_leaves_each_broken_model_where_it_differs() {
  let mutants = [
    (
      mutant("losesWakeDuringPoll", "action init = initWith(\"losesWakeDuringPoll\")", |model, real| {
        (model.queued, real.queued) == (0, 1)
      }),
      "pollPends",
    ),
    (
      mutant("pollsTwice", "action init = initWith(\"pollsTwice\")", |model, real| {
        (model.polling, model.queued, real.queued) == (1, 1, 0)
      }),
      "wake",
    ),
    (
      mutant("endsWithWaiter", "action init = initWith(\"endsWithWaiter\")", |model, real| {
        model.released && !real.released
      }),
      "waiterGoes",
    ),
    (
      mutant("keepsResult", "action init = initWith(\"keepsResult\")", |model, real| {
        model.result_kept && !real.result_kept
      }),
      "pollReturns",
    ),
  ];
  assert_rejects_mutants_at("detached_future", SPEC, None, (SEED, SAMPLES, STEPS), &mutants, DetachedDriver::default);

  // The poll that the dispatcher of the model refuses follows a wake, or a poll that
  // a wake came during.
  // The work goes with the last waker of the store, or with a poll that was the last
  // to hold it.
  let any_step = [
    mutant("endsWithSystem", "action init = initWith(\"endsWithSystem\")", |model, real| {
      (model.queued, real.queued) == (0, 1)
    }),
    mutant("keepsWaiter", "action init = initWith(\"keepsWaiter\")", |model, real| {
      model.waiter_held && real.released && !real.waiter_held
    }),
    mutant("forgetsRefusal", "action init = initWith(\"forgetsRefusal\")", |model, real| {
      !model.released && real.released && (model.queued, real.queued) == (0, 0)
    }),
  ];
  assert_rejects_mutants("detached_future", SPEC, None, (SEED, SAMPLES, STEPS), &any_step, DetachedDriver::default);
}
