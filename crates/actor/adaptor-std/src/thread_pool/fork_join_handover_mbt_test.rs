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

//! Replays `specs/impl/std_fork_join_handover_impl.qnt` on the threads of a [`ForkJoinExecutor`].
//!
//! Every callback waits for the replay to tell it what to do. To bring a task between two steps of another
//! thread, the replay holds the pool's lock or the lock of the outside queue. The thread then stops there, as it
//! would behind any other thread that has the lock. A step ends when all threads rest, which the replay reads from
//! the state of the pool and does not guess from the time that has passed.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  num::NonZeroUsize,
  panic::resume_unwind,
  path::Path,
  rc::Rc,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_port::{executor::TaskPeekingMode, DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{ForkJoinConfig, ForkJoinExecutor, WAIT};
use crate::{
  tests::dilated,
  thread_pool::{blocking, fork_join_decision::PoolView},
};

const SPEC: &str = "specs/impl/std_fork_join_handover_impl.qnt";
const SEED: &str = "0x101";

/// A callback that runs, with the tasks in the lane of its worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Callback {
  blocked: bool,
  lane: usize,
}

/// What the gate shows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Gate {
  asleep: usize,
  signalled: usize,
  starting: usize,
  unspawned: usize,
  looking: bool,
  closed: bool,
  surplus: bool,
  full: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  /// The callbacks by the number of their task.
  callbacks: BTreeMap<i64, Callback>,
  outside: usize,
  /// The tasks in the lanes of workers without a callback.
  left_behind: usize,
  gate: Gate,
  refused: usize,
  /// Where the state of the real pool notes how it first differs from the model.
  first: Option<Rc<RefCell<Watch>>>,
}

#[derive(Deserialize)]
struct Model {
  workers: BTreeMap<i64, ModelWorker>,
  tickets: Vec<Ticket>,
  gate: Gate,
  refused: usize,
}

#[derive(Deserialize)]
struct ModelWorker {
  phase: Phase,
  task: i64,
}

/// A task that waits in the lane of a worker, or in the outside queue, which has the number 0.
#[derive(Deserialize)]
struct Ticket {
  lane: i64,
}

#[derive(PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Gone,
  Starting,
  Searched,
  Panicked,
  Entering,
  Looking,
  Running,
  Blocked,
  Asleep,
}

impl From<Model> for Observed {
  fn from(model: Model) -> Self {
    let waiting = |lane: i64| model.tickets.iter().filter(|ticket| ticket.lane == lane).count();
    let (busy, idle): (Vec<_>, Vec<_>) =
      model.workers.iter().partition(|(_, worker)| matches!(worker.phase, Phase::Running | Phase::Blocked));
    let callback = |lane: i64, phase: &Phase| Callback { blocked: *phase == Phase::Blocked, lane: waiting(lane) };
    Self {
      callbacks: busy.into_iter().map(|(lane, worker)| (worker.task, callback(*lane, &worker.phase))).collect(),
      outside: waiting(0),
      left_behind: idle.into_iter().map(|(lane, _)| waiting(*lane)).sum(),
      gate: model.gate,
      refused: model.refused,
      first: None,
    }
  }
}

/// The action of the replay, and the first state of the model that the pool does not have.
#[derive(Debug, Default)]
struct Watch {
  action: String,
  difference: Option<Difference>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  real: Observed,
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.first.is_none() { (self, other) } else { (other, self) };
    let same = model.callbacks == real.callbacks
      && (model.outside, model.left_behind, model.gate, model.refused)
        == (real.outside, real.left_behind, real.gate, real.refused);
    if let Some(watch) = real.first.as_ref().filter(|_| !same) {
      let mut watch = watch.borrow_mut();
      let action = watch.action.clone();
      let real = Self { first: None, ..real.clone() };
      watch.difference.get_or_insert(Difference { action, model: model.clone(), real });
    }
    same
  }
}

enum Command {
  Submit(i64),
  Block,
  /// Ends the blocking section, or the callback outside one.
  End,
  Panic,
}

enum Event {
  Started { task: i64, slot: usize, commands: Sender<Command> },
  Submitted { taken: bool },
  Moved { task: i64, blocked: bool },
}

/// The callback of one task. It holds its worker until the replay ends it, or is over.
struct Actor {
  pool: Arc<ForkJoinExecutor>,
  task: i64,
  reports: Sender<Event>,
}

impl Actor {
  fn run(&self) {
    let slot = self.pool.shared.current_slot().expect("a worker of the pool runs the callback");
    let (commands, received) = channel();
    self.report(Event::Started { task: self.task, slot, commands });
    self.obey(&received);
  }

  fn obey(&self, commands: &Receiver<Command>) {
    while let Ok(command) = commands.recv() {
      match command {
        | Command::Submit(task) => submit(&self.pool, task, &self.reports),
        | Command::Block => {
          blocking(|| {
            self.report(Event::Moved { task: self.task, blocked: true });
            self.obey(commands);
          });
          self.report(Event::Moved { task: self.task, blocked: false });
        },
        | Command::End => return,
        // Unwinds like a panic without the hook's message.
        | Command::Panic => resume_unwind(Box::new("the callback panics")),
      }
    }
  }

  /// The replay may be over.
  fn report(&self, event: Event) {
    self.reports.send(event).unwrap_or(());
  }
}

fn submit(pool: &Arc<ForkJoinExecutor>, task: i64, reports: &Sender<Event>) {
  let actor = Actor { pool: Arc::clone(pool), task, reports: reports.clone() };
  let taken = pool.execute(Runnable::new(move || actor.run())).is_ok();
  reports.send(Event::Submitted { taken }).unwrap_or(());
}

struct Held {
  slot: usize,
  blocked: bool,
  commands: Sender<Command>,
}

struct Scene {
  pool: Arc<ForkJoinExecutor>,
  /// The most workers the pool may have: its parallelism, and one more while a callback blocks.
  places: NonZeroUsize,
  /// Whether an idle worker ends at once.
  expires: bool,
  callbacks: BTreeMap<i64, Held>,
  /// The submissions and the blocking sections whose end has not been reported.
  awaited: usize,
  next: i64,
  refused: usize,
  events: Receiver<Event>,
  reports: Sender<Event>,
  watch: Rc<RefCell<Watch>>,
}

impl Scene {
  fn new(parallelism: NonZeroUsize, lifo: bool, expires: bool, watch: Rc<RefCell<Watch>>) -> Self {
    let places = parallelism.saturating_add(1);
    let config = ForkJoinConfig::new(parallelism)
      .with_max_pool_size(places)
      .with_minimum_runnable(parallelism.get())
      .with_task_peeking_mode(if lifo { TaskPeekingMode::Lifo } else { TaskPeekingMode::Fifo })
      .with_keep_alive_time(if expires { Duration::from_millis(1) } else { Duration::from_secs(3600) });
    let (reports, events) = channel();
    Self {
      pool: Arc::new(ForkJoinExecutor::with_config("handover", config)),
      places,
      expires,
      callbacks: BTreeMap::new(),
      awaited: 0,
      next: 1,
      refused: 0,
      events,
      reports,
      watch,
    }
  }

  /// The number of the next task. A refused one leaves its number to the next.
  fn next_task(&mut self) -> i64 {
    let task = self.next;
    if !self.pool.shared.gate.view().closed {
      self.next += 1;
    }
    self.awaited += 1;
    task
  }

  fn submit_from_outside(&mut self) {
    let task = self.next_task();
    submit(&self.pool, task, &self.reports);
  }

  /// Submits on a thread of its own, which may wait for the pool's lock, until the task is in the queue.
  fn submit_behind_the_lock(&mut self) {
    let task = self.next_task();
    let before = self.waiting(None);
    let (pool, reports) = (Arc::clone(&self.pool), self.reports.clone());
    thread::spawn(move || submit(&pool, task, &reports));
    self.wait_until(|scene| scene.waiting(None) > before || scene.callbacks.contains_key(&task));
  }

  /// Lets the callback of `task` submit, and returns the number of the new task.
  fn fork(&mut self, task: i64) -> i64 {
    let child = self.next_task();
    self.command(task, Command::Submit(child));
    child
  }

  /// Lets the callback of `task` submit until the new task is in its lane.
  fn fork_behind_the_lock(&mut self, task: i64) {
    let slot = self.callbacks[&task].slot;
    let before = self.waiting(Some(slot));
    let child = self.fork(task);
    self.wait_until(|scene| scene.waiting(Some(slot)) > before || scene.callbacks.contains_key(&child));
  }

  fn command(&self, task: i64, command: Command) {
    self.callbacks[&task].commands.send(command).expect("the callback takes commands");
  }

  fn command_and_await(&mut self, task: i64, command: Command) {
    self.awaited += 1;
    self.command(task, command);
  }

  /// Ends the callback of `task`. Its worker is on its way from here on.
  fn end(&mut self, task: i64, command: Command) {
    self.command(task, command);
    self.callbacks.remove(&task);
  }

  /// What the gate shows. This takes no lock, so the replay may ask while it holds one.
  fn shown(&self) -> Gate {
    let PoolView { asleep, signalled, starting, unspawned, looking, closed, surplus, .. } =
      self.pool.shared.gate.view();
    let full = self.pool.is_at_full_throttle();
    Gate { asleep, signalled, starting, unspawned, looking, closed, surplus, full }
  }

  fn waiting(&self, origin: Option<usize>) -> usize {
    self.pool.shared.queues.queue(origin).lock().len()
  }

  fn take(&mut self, event: Event) {
    match event {
      | Event::Started { task, slot, commands } => {
        self.callbacks.insert(task, Held { slot, blocked: false, commands });
      },
      | Event::Submitted { taken } => {
        self.awaited -= 1;
        self.refused += usize::from(!taken);
      },
      | Event::Moved { task, blocked } => {
        self.awaited -= 1;
        self.callbacks.get_mut(&task).expect("the callback runs").blocked = blocked;
      },
    }
  }

  fn wait_until(&mut self, reached: impl Fn(&Self) -> bool) {
    let deadline = Instant::now() + dilated(WAIT);
    while !reached(self) {
      let in_time = Instant::now() < deadline;
      assert!(in_time, "{}: the threads do not get there: {:?}", self.watch.borrow().action, self.shown());
      if let Ok(event) = self.events.recv_timeout(dilated(Duration::from_micros(100))) {
        self.take(event);
      }
    }
  }

  /// Whether every worker runs a callback that has reported, sleeps for good, or has no thread.
  fn rests(&self) -> bool {
    let state = self.pool.shared.lock();
    let PoolView { asleep, signalled, starting, unspawned, .. } = state.view();
    let spawned = if state.is_surplus() { self.places.get() } else { state.effective_limit() - unspawned };
    self.awaited == 0
      && (signalled, starting) == (0, 0)
      && spawned == asleep + self.callbacks.len()
      && (asleep == 0 || (state.keeps_sleeping() && !self.expires))
  }

  /// A task arrives while the worker of `task` is between its callback and its look.
  fn submit_behind(&mut self, task: i64, command: Command) {
    let pool = Arc::clone(&self.pool);
    let busy = pool.shared.lock();
    self.end(task, command);
    give_way();
    self.submit_behind_the_lock();
    drop(busy);
  }

  /// The callback of `peer` submits after the look of the worker of `task` has passed its lane.
  fn fork_behind_look(&mut self, task: i64, peer: i64) {
    let pool = Arc::clone(&self.pool);
    let busy = pool.shared.queues.queue(None).lock();
    self.end(task, Command::End);
    self.wait_until(|scene| scene.pool.shared.gate.view().looking);
    give_way();
    self.fork_behind_the_lock(peer);
    drop(busy);
  }

  /// The callbacks of `peer` and `task` submit a task each, the second one after the look for the first one has
  /// passed all lanes.
  fn fork_behind_count(&mut self, task: i64, peer: i64) {
    let pool = Arc::clone(&self.pool);
    let busy = pool.shared.queues.queue(None).lock();
    self.fork(peer);
    self.wait_until(|scene| scene.pool.shared.gate.view().looking);
    give_way();
    self.fork_behind_the_lock(task);
    drop(busy);
  }

  /// The outside queue and the lane of the worker of `task` get a task each before the first summon.
  fn submit_twice(&mut self, task: i64) {
    let pool = Arc::clone(&self.pool);
    let busy = pool.shared.lock();
    self.submit_behind_the_lock();
    self.fork_behind_the_lock(task);
    drop(busy);
  }

  /// The pool closes while a submission waits for its lock.
  fn close_behind_submit(&mut self) {
    let pool = Arc::clone(&self.pool);
    let busy = pool.shared.lock();
    self.submit_behind_the_lock();
    let closing = Arc::clone(&self.pool);
    let closer = thread::spawn(move || closing.shutdown());
    drop(busy);
    closer.join().expect("the pool closes");
  }

  fn play(&mut self, action: &str, task: i64, peer: i64) {
    match action {
      | "submitAtRest" | "submitToFree" => self.submit_from_outside(),
      | "forkAtRest" | "forkInTurn" => {
        self.fork(task);
      },
      | "finish" | "finishInTurn" | "mutantServeSameAgain" => self.end(task, Command::End),
      | "panicAtRest" => self.end(task, Command::Panic),
      | "blockAtRest" | "blockFirst" => self.command_and_await(task, Command::Block),
      | "unblockAtRest" => self.command_and_await(task, Command::End),
      | "closeAtRest" => self.pool.shutdown(),
      | "submitBehindSearch" | "mutantSleepWithoutLook" => self.submit_behind(task, Command::End),
      | "submitBehindPanic" => self.submit_behind(task, Command::Panic),
      | "forkBehindLook" | "mutantReadGateBeforePush" => self.fork_behind_look(task, peer),
      | "forkBehindCount" | "mutantCountOwnQueue" => self.fork_behind_count(task, peer),
      | "submitTwice" | "mutantDropHandOn" => self.submit_twice(task),
      | "closeBehindSubmit" => self.close_behind_submit(),
      | other => panic!("unexpected action {other}"),
    }
  }
}

/// Gives a thread the time to get from its callback to the lock that the replay holds. One that comes later
/// finds the task on its way, and the step ends in the same state.
fn give_way() {
  thread::sleep(dilated(Duration::from_millis(1)));
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<Option<T>> {
  Ok(step.nondet_pick(name).map(|picked| T::deserialize(picked.clone())).transpose()?)
}

impl Drop for Scene {
  fn drop(&mut self) {
    // Every callback ends once nobody can command it, and so does each one that starts later.
    self.callbacks.clear();
    self.pool.shutdown();
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    action.clone_into(&mut self.watch.borrow_mut().action);
    if action == "start" {
      let parallelism = pick(step, "parallelism")?.expect("the size of the pool");
      let lifo = pick(step, "lifo")?.expect("the order of a lane");
      let expires = pick(step, "expires")?.expect("the time of an idle worker");
      *self = Self::new(parallelism, lifo, expires, Rc::clone(&self.watch));
      return Ok(());
    }
    let task = pick(step, "task")?.unwrap_or_default();
    let peer = pick(step, "peer")?.unwrap_or_default();
    self.play(action, task, peer);
    self.wait_until(Self::rests);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Scene {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Scene> for Observed {
  fn from_driver(scene: &Scene) -> QuintResult<Self> {
    let callback = |held: &Held| Callback { blocked: held.blocked, lane: scene.waiting(Some(held.slot)) };
    let is_idle = |slot: &usize| scene.callbacks.values().all(|held| held.slot != *slot);
    Ok(Self {
      callbacks: scene.callbacks.iter().map(|(task, held)| (*task, callback(held))).collect(),
      outside: scene.waiting(None),
      left_behind: (0..scene.places.get()).filter(is_idle).map(|slot| scene.waiting(Some(slot))).sum(),
      gate: scene.shown(),
      refused: scene.refused,
      first: Some(Rc::clone(&scene.watch)),
    })
  }
}

/// Replays walks of the model that take `step`, and returns its first difference from the pool.
fn replay(step: &str, samples: usize, steps: usize) -> Result<(), Box<Difference>> {
  let watch = Rc::new(RefCell::new(Watch::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.to_owned(),
    },
  };
  let scene = Scene::new(NonZeroUsize::MIN, false, false, Rc::clone(&watch));
  let verdict = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, scene),
    | ReplayMode::Live => run_test(scene, config),
  };
  let difference = watch.borrow_mut().difference.take();
  match (verdict, difference) {
    | (Ok(()), None) => Ok(()),
    | (Err(_), Some(difference)) => Err(Box::new(difference)),
    | (verdict, _) => panic!("{step}: the replay stopped without a difference: {verdict:?}"),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fork_join_handover_matches_quint_spec() {
  for (step, samples, steps) in [("replayStep", 40, 20), ("replayRaceStep", 40, 9), ("replayTurnStep", 30, 14)] {
    if let Err(difference) = replay(step, samples, steps) {
      panic!("the pool leaves its model: {difference:?}");
    }
  }
}

/// Where tasks wait, and how many workers are free: outside, in the lanes, free.
fn waiting_beside(seen: &Observed) -> (usize, usize, usize) {
  let lanes = seen.callbacks.values().map(|callback| callback.lane).sum();
  (seen.outside, lanes, seen.gate.asleep + seen.gate.unspawned)
}

/// The tasks whose callbacks run in `one` and not in `other`.
fn only_in(one: &Observed, other: &Observed) -> usize {
  one.callbacks.keys().filter(|task| !other.callbacks.contains_key(task)).count()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fork_join_handover_rejects_broken_steps() {
  // In the model each of these leaves one task beside one free worker, and the real pool runs it: a worker that
  // sleeps without a look, a callback that has read the gate before the look, a worker that answers one signal for
  // two queues and hands nothing on, and a submission behind a look that counts its own queue only.
  for (step, samples, steps, broken, left) in [
    ("mutantSleepStep", 15, 10, "mutantSleepWithoutLook", (1, 0, 1)),
    ("mutantGateStep", 15, 10, "mutantReadGateBeforePush", (0, 1, 1)),
    ("mutantHandOnStep", 25, 10, "mutantDropHandOn", (0, 1, 1)),
    ("mutantCountStep", 20, 10, "mutantCountOwnQueue", (0, 1, 1)),
  ] {
    let Difference { action, model, real } = *replay(step, samples, steps).expect_err(broken);
    assert_eq!(action, broken);
    assert_eq!((waiting_beside(&model), waiting_beside(&real)), (left, (0, 0, 0)), "{broken}");
    assert_eq!((only_in(&model, &real), only_in(&real, &model)), (0, 1), "{broken}: the real pool runs the task");
  }

  // The model takes the next task from the lane that the worker has served last. The real worker goes on to the
  // other lane, so it runs another task, and nothing else differs.
  let Difference { action, model, real } = *replay("mutantTurnStep", 15, 12).expect_err("mutantServeSameAgain");
  assert_eq!(action, "mutantServeSameAgain");
  assert_eq!((only_in(&model, &real), only_in(&real, &model)), (1, 1), "each runs another task");
  assert_eq!((model.gate, waiting_beside(&model)), (real.gate, waiting_beside(&real)));
}
