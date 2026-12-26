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

//! 1:1 `quint-connect` model-based tests that replay
//! `specs/impl/std_fork_join_executor_impl.qnt` against two workers of a real
//! `ForkJoinExecutor`, with negative controls that name the first divergence
//! of every walk of each broken model (#118). `quint-connect` 0.1.2 reads the
//! walks in the order of the file system, so the walk that comes first differs
//! between machines.
//!
//! Every callback the pool runs is held until the replay tells it to submit a
//! task, return, or panic. After each input the replay waits until no task
//! waits or both workers are held, which is where the model's `settle` stops.
//!
//! A callback reports its return before its worker looks for the next task, and
//! a task submitted in between rightly starts another thread. The replay
//! therefore waits until such a worker sleeps. No public answer of a two-thread
//! pool tells that while the other worker has no thread, so the pool has one
//! more thread of parallelism and two threads of a [`Gauge`], which leave
//! exactly two workers for the walks.
//!
//! - Observed after every step: the task each worker runs, whether its thread
//!   replaced a panicked one, the tasks that wait, the refused submissions,
//!   that every thread that ran a task has ended after the shutdown, and
//!   whether the pool says that it is at full throttle until it is dropped.
//! - Observed together at the end of a step: `signal`, `wake`, and `claim`. A
//!   lost signal or a claim out of order shows in the tasks that run.
//! - Not observable: a signal for a task that has one already
//!   (`DuplicateWake`). It wakes a worker for nothing and changes no result, so
//!   `quint test`, Apalache, and the Lean proof of `wakesPeer` cover it.
//! - Not observable: that a signalled worker counts as active before it takes
//!   its task, because each step ends once the signals are answered. The unit
//!   test `a_pool_is_full_only_while_no_worker_is_free` covers it.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  num::NonZeroUsize,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_adaptor_std::thread_pool::{blocking, ForkJoinConfig, ForkJoinExecutor};
use fraktor_actor_port::{executor::TaskPeekingMode, DispatcherExecutor, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/impl/std_fork_join_executor_impl.qnt";
const MAIN: &str = "std_fork_join_executor_replay";
const SEED: &str = "0x118";
const SAMPLES: usize = 200;
const STEPS: usize = 14;
const WORKERS: usize = 2;
/// The first threads of the pool, which belong to the [`Gauge`].
const GAUGE_THREADS: usize = 2;
/// How long the real pool gets to reach the state the model settles in.
const SETTLE_LIMIT: Duration = Duration::from_secs(5);
/// Keep-alive time for expiring replay walks.
const SHORT: Duration = Duration::from_millis(2);
/// Keep-alive time for non-expiring replay walks.
const LONG: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
  /// The task each worker runs.
  running: BTreeMap<i64, i64>,
  /// The workers whose running thread replaced a panicked one.
  renewed: BTreeSet<i64>,
  /// Live threads that have run at least one task and have not ended.
  live: usize,
  /// Highest thread number (`<n>` in `<name>-<n>`) that has run a task so far.
  max_thread: usize,
  waiting: i64,
  rejected: i64,
  ended: bool,
  /// The answer of `is_at_full_throttle`, or `None` once the pool is dropped.
  full: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelWorker {
  task: i64,
  local: Vec<i64>,
  renewed: bool,
  has_run: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  workers: BTreeMap<i64, ModelWorker>,
  outside: Vec<i64>,
  rejected: i64,
  max_ran_thread: usize,
  closed: bool,
  dropped: bool,
  full: bool,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let busy = || model.workers.iter().filter(|(_, worker)| worker.task != 0);
    let waiting = model.outside.len() + model.workers.values().map(|worker| worker.local.len()).sum::<usize>();
    let live = model.workers.values().filter(|worker| worker.has_run).count();
    Self {
      running: busy().map(|(id, worker)| (*id, worker.task)).collect(),
      renewed: busy().filter(|(_, worker)| worker.renewed).map(|(id, _)| *id).collect(),
      live,
      max_thread: model.max_ran_thread,
      waiting: i64::try_from(waiting).expect("the tasks that wait fit i64"),
      rejected: model.rejected,
      ended: model.closed && busy().next().is_none(),
      full: (!model.dropped).then_some(model.full),
    }
  }
}

enum Command {
  Submit(Arc<dyn DispatcherExecutor>, i64),
  Return,
  Panic,
}

enum Event {
  Started { task: i64, thread: String, commands: Sender<Command> },
  Submitted(bool),
  Returned,
  Ended,
}

struct EndNotice(Sender<Event>);

impl Drop for EndNotice {
  fn drop(&mut self) {
    self.0.send(Event::Ended).unwrap_or(());
  }
}

thread_local! {
  static END_NOTICE: RefCell<Option<EndNotice>> = const { RefCell::new(None) };
}

/// Hands `pool` a callback that waits for commands. Returns whether the pool
/// took it.
fn submit(pool: &dyn DispatcherExecutor, task: i64, events: Sender<Event>) -> bool {
  pool.execute(Runnable::new(move || hold(task, &events))).is_ok()
}

fn hold(task: i64, events: &Sender<Event>) {
  END_NOTICE.with(|notice| {
    notice.borrow_mut().get_or_insert_with(|| EndNotice(events.clone()));
  });
  let (commands, received) = channel();
  let thread = thread::current().name().unwrap_or_default().to_owned();
  events.send(Event::Started { task, thread, commands }).unwrap_or(());
  while let Ok(command) = received.recv() {
    match command {
      | Command::Submit(pool, child) => {
        let taken = submit(&*pool, child, events.clone());
        // The replay drops the last handle, not this thread.
        drop(pool);
        events.send(Event::Submitted(taken)).unwrap_or(());
      },
      | Command::Return => {
        events.send(Event::Returned).unwrap_or(());
        return;
      },
      // Unwinds like a panic without the hook's message.
      | Command::Panic => resume_unwind(Box::new("replayed panic")),
    }
  }
}

struct HeldTask {
  task: i64,
  thread: String,
  commands: Sender<Command>,
}

fn thread_number(thread: &str) -> Option<usize> {
  thread.rsplit('-').next().and_then(|digits| digits.parse::<usize>().ok())
}

fn pick_opt<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Option<T> {
  step.nondet_pick(name).and_then(|picked| T::deserialize(picked.clone()).ok())
}

/// Two threads of the pool that run no task of the model.
///
/// The parallelism is `WORKERS + 1`. One thread always runs, and the other
/// stays in a [`blocking`] section, for which the pool allows one more thread.
/// So `WORKERS` threads are left for the walks, and the pool is full exactly
/// while all of those are active.
///
/// Out of its section, the second thread takes the place of the worker that has
/// no thread: the pool is then full exactly while the other worker is active.
struct Gauge {
  /// Each request carries the end of the time out of the blocking section.
  requests: Sender<Receiver<()>>,
  /// Notes that the second thread has left or entered its section.
  moved: Receiver<()>,
  /// Its drop ends the thread that always runs.
  _running: Sender<()>,
}

impl Gauge {
  fn start(pool: &dyn DispatcherExecutor) -> Self {
    let (requests, received) = channel::<Receiver<()>>();
    let (moves, moved) = channel();
    let enter = moves.clone();
    let blocked = Runnable::new(move || {
      let next_request = || {
        blocking(|| {
          enter.send(()).unwrap_or(());
          received.recv()
        })
      };
      while let Ok(end) = next_request() {
        moves.send(()).unwrap_or(());
        end.recv().unwrap_or(());
      }
    });
    assert!(pool.execute(blocked).is_ok(), "the pool takes the blocked task of the gauge");
    moved.recv_timeout(dilated(SETTLE_LIMIT)).expect("the gauge enters its blocking section");

    let (running, end) = channel::<()>();
    let (starts, started) = channel();
    let runs = Runnable::new(move || {
      starts.send(()).unwrap_or(());
      end.recv().unwrap_or(());
    });
    assert!(pool.execute(runs).is_ok(), "the pool takes the running task of the gauge");
    started.recv_timeout(dilated(SETTLE_LIMIT)).expect("the running task of the gauge starts");
    Self { requests, moved, _running: running }
  }

  /// Runs `check` while the second thread is out of its blocking section.
  fn unblocked(&self, check: impl FnOnce()) {
    let (end, ended) = channel();
    self.requests.send(ended).expect("the gauge takes requests");
    self.moved.recv_timeout(dilated(SETTLE_LIMIT)).expect("the gauge leaves its blocking section");
    check();
    drop(end);
    self.moved.recv_timeout(dilated(SETTLE_LIMIT)).expect("the gauge enters its blocking section again");
  }
}

struct Replay {
  default_lifo: bool,
  expires: bool,
  pool: Option<Arc<dyn DispatcherExecutor>>,
  gauge: Gauge,
  /// Whether both workers have run at once, so that each has a thread.
  both_started: bool,
  events: Receiver<Event>,
  sender: Sender<Event>,
  held: BTreeMap<i64, HeldTask>,
  /// Each thread that has run a task, with its number in the model. The number
  /// stays as it was at the first task, though `thread_number_offset` may grow.
  threads: BTreeMap<String, Option<usize>>,
  next_thread_number: usize,
  max_ran_thread: usize,
  renewed_threads: BTreeSet<usize>,
  ended_threads: usize,
  panics: usize,
  returns: usize,
  returned: usize,
  wait_replacement_expire: Option<usize>,
  thread_number_offset: usize,
  next: i64,
  started: i64,
  rejected: i64,
  closed: bool,
}

impl Replay {
  fn new() -> Self {
    Self::with_options(false, false)
  }

  fn with_options(lifo: bool, expires: bool) -> Self {
    let (sender, events) = channel();
    let mode = if lifo { TaskPeekingMode::Lifo } else { TaskPeekingMode::Fifo };
    let keep_alive = if expires { SHORT } else { LONG };
    let parallelism = WORKERS + 1;
    let config = ForkJoinConfig::new(NonZeroUsize::new(parallelism).expect("three threads"))
      .with_max_pool_size(NonZeroUsize::new(WORKERS + GAUGE_THREADS).expect("four threads"))
      .with_minimum_runnable(parallelism)
      .with_task_peeking_mode(mode)
      .with_keep_alive_time(keep_alive);
    let pool = ForkJoinExecutor::with_config("mbt-fork-join", config);
    let gauge = Gauge::start(&pool);
    Self {
      default_lifo: lifo,
      expires,
      pool: Some(Arc::new(pool)),
      gauge,
      both_started: false,
      events,
      sender,
      held: BTreeMap::new(),
      threads: BTreeMap::new(),
      next_thread_number: 1,
      max_ran_thread: 0,
      renewed_threads: BTreeSet::new(),
      ended_threads: 0,
      panics: 0,
      returns: 0,
      returned: 0,
      wait_replacement_expire: None,
      thread_number_offset: GAUGE_THREADS,
      next: 1,
      started: 0,
      rejected: 0,
      closed: false,
    }
  }

  fn waiting(&self) -> i64 {
    self.next - 1 - self.started
  }

  fn pool(&self) -> Result<Arc<dyn DispatcherExecutor>> {
    Ok(Arc::clone(self.pool.as_ref().ok_or_else(|| io::Error::other("the replay dropped the pool"))?))
  }

  fn count(&mut self, taken: bool) {
    if taken {
      self.next += 1;
    } else {
      self.rejected += 1;
    }
  }

  fn submit_outside(&mut self) -> Result {
    let taken = submit(&*self.pool()?, self.next, self.sender.clone());
    self.count(taken);
    Ok(())
  }

  fn command(&self, worker: i64, command: Command) -> Result {
    let held = self.held.get(&worker).ok_or_else(|| io::Error::other(format!("worker {worker} runs no task")))?;
    held.commands.send(command)?;
    Ok(())
  }

  fn submit_inside(&mut self, worker: i64) -> Result {
    self.command(worker, Command::Submit(self.pool()?, self.next))?;
    let mut started: Vec<HeldTask> = Vec::new();
    loop {
      match self.events.recv_timeout(dilated(SETTLE_LIMIT))? {
        | Event::Submitted(taken) => {
          self.count(taken);
          self.bind(started);
          return Ok(());
        },
        // A sleeping worker may start the child before its parent reports.
        | Event::Started { task, thread, commands } => started.push(HeldTask { task, thread, commands }),
        | Event::Returned => self.returned += 1,
        | Event::Ended => self.ended_threads += 1,
      }
    }
  }

  fn release(&mut self, worker: i64, command: Command) -> Result {
    let is_panic = matches!(command, Command::Panic);
    self.command(worker, command)?;
    self.held.remove(&worker);
    if is_panic {
      self.panics += 1;
      if !self.closed || self.waiting() > 0 {
        let replacement = self.next_thread_number;
        self.next_thread_number += 1;
        self.renewed_threads.insert(replacement);
        if self.expires && !self.closed && self.waiting() == 0 {
          self.wait_replacement_expire = Some(replacement);
        }
      }
    } else {
      self.returns += 1;
    }
    Ok(())
  }

  /// Gives each started task to the first worker that runs none, the oldest
  /// task first, as the model signals its workers.
  fn bind(&mut self, mut tasks: Vec<HeldTask>) {
    tasks.sort_by_key(|held| held.task);
    for held in tasks {
      self.started += 1;
      let offset = self.thread_number_offset;
      let first_seen = || thread_number(&held.thread).map(|number| number.saturating_sub(offset));
      if let Some(number) = *self.threads.entry(held.thread.clone()).or_insert_with(first_seen) {
        self.next_thread_number = self.next_thread_number.max(number + 1);
        self.max_ran_thread = self.max_ran_thread.max(number);
      }
      let free = (1..).find(|worker| !self.held.contains_key(worker)).expect("a free worker number");
      self.held.insert(free, held);
    }
    self.both_started |= self.held.len() == WORKERS;
  }

  /// Waits until the pool is as busy as its tasks allow, until idle threads
  /// expire when keep-alive expiry is enabled, and until all threads have ended
  /// once it is closed and has nothing left to run.
  fn settle(&mut self) {
    let mut started: Vec<HeldTask> = Vec::new();
    let mut saw_return = false;
    let mut saw_ended = false;
    loop {
      let running = self.held.len() + started.len();
      let waiting = usize::try_from(self.waiting()).unwrap_or(0).saturating_sub(started.len());
      let new_threads = started.iter().filter(|held| !self.threads.contains_key(&held.thread)).count();
      let live_ran = (self.threads.len() + new_threads).saturating_sub(self.ended_threads);
      // Threads that expired count as ended too, so `panics` alone does not tell
      // that a panicked thread of an expiring pool has ended.
      let ending = self.ended_threads < self.panics || ((self.closed || self.expires) && live_ran > running);
      let returning = self.returned < self.returns;
      if !ending && !returning && (waiting == 0 || running >= WORKERS) {
        break;
      }
      match self.events.recv_timeout(dilated(SETTLE_LIMIT)) {
        | Ok(Event::Started { task, thread, commands }) => started.push(HeldTask { task, thread, commands }),
        | Ok(Event::Returned) => {
          self.returned += 1;
          saw_return = true;
        },
        | Ok(Event::Ended) => {
          self.ended_threads += 1;
          saw_ended = true;
        },
        | Ok(Event::Submitted(_)) => {},
        // The state that differs from the model is reported by the caller.
        | Err(_) => break,
      }
    }
    self.bind(started);
    if (saw_return || saw_ended) && !self.closed && !self.expires && self.waiting() == 0 && self.held.len() < WORKERS {
      self.wait_until_asleep();
    }
    if let Some(expected_replacement) = self.wait_replacement_expire.take() {
      self.observe_replacement_expiry(expected_replacement);
    }
  }

  /// Waits until the worker whose task has returned sleeps, so that the next
  /// task wakes it instead of starting another thread. A worker that replaces a
  /// panicked one needs no wait: it takes its place and claims or sleeps in one
  /// step, and until then the pool counts it as starting.
  fn wait_until_asleep(&self) {
    if self.both_started {
      self.wait_until_not_full();
    } else {
      self.gauge.unblocked(|| self.wait_until_not_full());
    }
  }

  /// Waits until `is_at_full_throttle` reflects a free worker entering
  /// `fall_asleep`, bounded by `dilated(SETTLE_LIMIT)`.
  fn wait_until_not_full(&self) {
    let Some(pool) = self.pool.as_ref() else { return };
    let deadline = Instant::now() + dilated(SETTLE_LIMIT);
    while self.held.len() < WORKERS && pool.is_at_full_throttle() && Instant::now() < deadline {
      thread::yield_now();
    }
  }

  /// Observes an idle replacement worker's expiry explicitly by running a
  /// lightweight probe task that installs `EndNotice` on the replacement
  /// thread and waiting on its exit signal rather than sleeping.
  fn observe_replacement_expiry(&mut self, expected_replacement: usize) {
    if self.held.len() + 1 == WORKERS {
      self.wait_until_not_full();
    }
    let Some(pool) = self.pool.as_ref() else { return };
    let (ran_tx, ran_rx) = channel();
    let (ended_tx, ended_rx) = channel();
    let submitted = pool.execute(Runnable::new(move || {
      let name = thread::current().name().unwrap_or_default().to_owned();
      END_NOTICE.with(|notice| {
        notice.borrow_mut().get_or_insert_with(|| EndNotice(ended_tx));
      });
      ran_tx.send(name).unwrap_or(());
    }));
    if submitted.is_ok() {
      if let Ok(name) = ran_rx.recv_timeout(dilated(SETTLE_LIMIT)) {
        if let Some(number) = thread_number(&name) {
          let adjusted = number.saturating_sub(self.thread_number_offset);
          if adjusted > expected_replacement {
            self.thread_number_offset += adjusted - expected_replacement;
          }
        }
        // Wait for the probed thread's `EndNotice` drop to confirm idle exit.
        if ended_rx.recv_timeout(dilated(SETTLE_LIMIT)).is_err() {
          return;
        }
      }
    }
    while let Ok(Event::Ended) = self.events.try_recv() {
      self.ended_threads += 1;
    }
  }

  /// Asks the pool whether it is full. A worker whose task has ended counts as
  /// active until it sleeps, so the pool gets the time to settle.
  fn is_full(&self) -> Option<bool> {
    self.wait_until_not_full();
    Some(self.pool.as_ref()?.is_at_full_throttle())
  }

  fn close(&mut self) -> Result {
    self.pool()?.shutdown();
    self.closed = true;
    Ok(())
  }

  fn start(&mut self, held: usize, lifo: bool) -> Result {
    let (default_lifo, expires) = (self.default_lifo, self.expires);
    *self = Self::with_options(lifo, expires);
    self.default_lifo = default_lifo;
    for _ in 0..held {
      self.submit_outside()?;
      self.settle();
    }
    Ok(())
  }

  fn apply(&mut self, step: &dyn StepView) -> Result {
    let lifo = pick_opt::<bool>(step, "lifo").unwrap_or(self.default_lifo);
    match step.action_taken() {
      | "hold0" => self.start(0, lifo)?,
      | "hold1" => self.start(1, lifo)?,
      | "hold2" => self.start(2, lifo)?,
      | "replaySubmit" => self.submit_outside()?,
      | "replayBurst" => {
        self.submit_outside()?;
        self.submit_outside()?;
      },
      | "fork1" => self.submit_inside(1)?,
      | "fork2" => self.submit_inside(2)?,
      | "repeat1" => self.repeat(1)?,
      | "repeat2" => self.repeat(2)?,
      | "finish1" => self.release(1, Command::Return)?,
      | "finish2" => self.release(2, Command::Return)?,
      | "panic1" => self.release(1, Command::Panic)?,
      | "panic2" => self.release(2, Command::Panic)?,
      | "replayClose" => self.close()?,
      | "replayDrop" => {
        self.pool = None;
        self.closed = true;
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.settle();
    Ok(())
  }

  fn repeat(&mut self, worker: i64) -> Result {
    self.submit_inside(worker)?;
    self.release(worker, Command::Return)
  }

  fn observe(&self) -> Observed {
    Observed {
      running: self.held.iter().map(|(worker, held)| (*worker, held.task)).collect(),
      renewed: (self.held.iter())
        .filter(|(_, held)| {
          let number = self.threads.get(&held.thread).copied().flatten();
          number.is_some_and(|number| self.renewed_threads.contains(&number))
        })
        .map(|(worker, _)| *worker)
        .collect(),
      live: self.threads.len().saturating_sub(self.ended_threads),
      max_thread: self.max_ran_thread,
      waiting: self.waiting(),
      rejected: self.rejected,
      ended: self.closed && self.held.is_empty() && self.ended_threads == self.threads.len(),
      full: self.is_full(),
    }
  }
}

/// The first state in which the model and the pool differ.
#[derive(Clone, Debug)]
struct Divergence {
  step: usize,
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Debug, Default)]
struct Watch {
  step: usize,
  action: String,
  /// Whether the current walk has diverged, so that the rest of it says nothing
  /// more.
  diverged: bool,
  /// The first divergence of each walk that has one.
  found: Vec<Divergence>,
}

impl Watch {
  /// Notes the step that comes next. Returns whether to replay it.
  fn enter(&mut self, action: &str) -> bool {
    if action.starts_with("hold") {
      (self.step, self.diverged) = (0, false);
    } else {
      self.step += 1;
    }
    action.clone_into(&mut self.action);
    !self.diverged
  }

  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged || model == real {
      return;
    }
    self.diverged = true;
    let (step, action) = (self.step, self.action.clone());
    self.found.push(Divergence { step, action, model: model.clone(), real: real.clone() });
  }
}

#[derive(Debug)]
struct Watched {
  state: Observed,
  watch: Option<Rc<RefCell<Watch>>>,
}

impl<'de> Deserialize<'de> for Watched {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: ModelState::deserialize(deserializer)?.into(), watch: None })
  }
}

impl PartialEq for Watched {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.watch.is_none() { (self, other) } else { (other, self) };
    let Some(watch) = &real.watch else { return model.state == real.state };
    watch.borrow_mut().compare(&model.state, &real.state);
    true
  }
}

struct ForkJoinDriver {
  replay: Replay,
  watch: Rc<RefCell<Watch>>,
}

impl State<ForkJoinDriver> for Watched {
  fn from_driver(driver: &ForkJoinDriver) -> Result<Self> {
    Ok(Self { state: driver.replay.observe(), watch: Some(Rc::clone(&driver.watch)) })
  }
}

impl ReplayDriver for ForkJoinDriver {
  type State = Watched;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if self.watch.borrow_mut().enter(step.action_taken()) {
      self.replay.apply(step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ForkJoinDriver {
  type State = Watched;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays every walk of the model from `init` with `step`. Returns the first
/// divergence of each walk that has one.
fn replay(name: &str, init: &str, step: &str, lifo: bool, expires: bool) -> Vec<Divergence> {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let watch = Rc::new(RefCell::new(Watch::default()));
  let driver = ForkJoinDriver { replay: Replay::with_options(lifo, expires), watch: Rc::clone(&watch) };
  let config = Config {
    test_name: name.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{name} stopped the replay: {error:#}"));
  watch.take().found
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_executor_matches_quint_spec() {
  let runs = [
    ("fifo-step", "start", "replayStep", false, false),
    ("fifo-busy", "start", "replayBusyStep", false, false),
    ("fifo-panic", "start", "replayPanicStep", false, false),
    ("lifo-step", "startLifoPool", "replayStep", true, false),
    ("lifo-busy", "startLifoPool", "replayBusyStep", true, false),
    ("expiring-step", "startExpiringPool", "replayStep", false, true),
  ];
  for (name, init, step, lifo, expires) in runs {
    let found = replay(name, init, step, lifo, expires);
    assert!(found.is_empty(), "the executor left the model of {name} ({init}/{step}): {found:#?}");
  }
}

/// The one worker whose task differs runs a younger task in the model.
fn runs_a_younger_task(model: &Observed, real: &Observed) -> bool {
  model.running.keys().eq(real.running.keys())
    && model.running.iter().zip(&real.running).any(|((_, model), (_, real))| model > real)
}

/// The one worker whose task differs runs an older task in the model (FIFO when LIFO was requested).
fn runs_an_older_task(model: &Observed, real: &Observed) -> bool {
  model.running.keys().eq(real.running.keys())
    && model.running.iter().zip(&real.running).any(|((_, model), (_, real))| model < real)
}

/// An idle worker stayed alive in the model after the real thread expired.
fn idle_worker_did_not_expire(model: &Observed, real: &Observed) -> bool {
  model.live > real.live && model.running == real.running
}

/// The model reused a worker thread that already expired and restarted in the real pool.
fn reused_expired_thread(model: &Observed, real: &Observed) -> bool {
  model.max_thread < real.max_thread && model.running == real.running
}

/// Eager startup consumed an extra thread number before a second worker was needed.
fn consumed_extra_thread_number(model: &Observed, real: &Observed) -> bool {
  model.max_thread > real.max_thread && model.running == real.running
}

/// The model abandoned a panicked worker instead of replacing it, so the next task
/// runs on a non-renewed worker while the real pool runs it on the replacement.
fn not_renewed_after_panic(model: &Observed, real: &Observed) -> bool {
  model.running == real.running && model.renewed.is_empty() && !real.renewed.is_empty()
}

/// The model leaves one more task waiting, and one worker fewer runs.
fn strands_a_task(model: &Observed, real: &Observed) -> bool {
  model.waiting == real.waiting + 1 && model.running.len() + 1 == real.running.len()
}

/// The same tasks run and wait, but the replay gives one of them the number 1,
/// which no worker has any more in the model.
fn differs_in_the_worker_number(model: &Observed, real: &Observed) -> bool {
  model.waiting == real.waiting
    && model.running.values().eq(real.running.values())
    && !model.running.contains_key(&1)
    && real.running.contains_key(&1)
}

fn loses_waiting_tasks(model: &Observed, real: &Observed) -> bool {
  model.waiting < real.waiting && model.running == real.running
}

fn takes_a_late_task(model: &Observed, real: &Observed) -> bool {
  model.rejected < real.rejected
}

/// The model says that the pool is full, and a worker of the pool is free.
fn is_full_beside_a_free_worker(model: &Observed, real: &Observed) -> bool {
  model.full == Some(true) && real.full == Some(false) && model.running == real.running
}

/// A way in which a walk of a broken model may first leave the executor.
struct Way {
  actions: &'static [&'static str],
  differs: fn(&Observed, &Observed) -> bool,
  /// Why the broken model leaves the executor in this way.
  why: &'static str,
}

impl Way {
  fn shows(&self, divergence: &Divergence) -> bool {
    self.actions.contains(&divergence.action.as_str()) && (self.differs)(&divergence.model, &divergence.real)
  }
}

struct Mutant {
  init: &'static str,
  step: &'static str,
  lifo: bool,
  expires: bool,
  ways: &'static [Way],
}

impl Mutant {
  /// Checks that some walk diverges, and that each one does so in a listed way.
  fn judge(&self, found: &[Divergence]) -> result::Result<(), String> {
    let init = self.init;
    if found.is_empty() {
      return Err(format!("the executor matched every walk of {init}"));
    }
    let Some(divergence) = found.iter().find(|divergence| !self.ways.iter().any(|way| way.shows(divergence))) else {
      return Ok(());
    };
    let whys: Vec<_> = self.ways.iter().map(|way| way.why).collect();
    Err(format!("{init} left the executor in a way that is not listed: {divergence:#?}\nListed: {whys:#?}"))
  }
}

const CLAIMS: &[&str] = &["repeat1", "repeat2", "finish1", "finish2", "panic1", "panic2"];
const SUBMISSIONS: &[&str] = &["replaySubmit", "replayBurst", "fork1", "fork2", "repeat1", "repeat2"];

const MUTANTS: &[Mutant] = &[
  Mutant {
    init: "startLifo",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: CLAIMS,
      differs: runs_a_younger_task,
      why: "The worker claims the newest task of its own queue when FIFO was requested.",
    }],
  },
  Mutant {
    init: "startFifoWhenLifo",
    step: "replayBusyStep",
    lifo: true,
    expires: false,
    ways: &[Way {
      actions: &["repeat1", "finish1"],
      differs: runs_an_older_task,
      why: "The worker claims the oldest task of its own queue when LIFO was requested.",
    }],
  },
  Mutant {
    init: "startEagerStart",
    step: "replayPanicStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["panic1", "replaySubmit"],
      differs: consumed_extra_thread_number,
      why: "Eager startup consumed thread numbers before a second worker was needed.",
    }],
  },
  Mutant {
    init: "startNoIdleExpiry",
    step: "replayStep",
    lifo: false,
    expires: true,
    ways: &[
      Way {
        actions: &["finish1", "finish2"],
        differs: idle_worker_did_not_expire,
        why: "An idle worker stays alive in the model after the real thread expired.",
      },
      Way {
        actions: SUBMISSIONS,
        differs: reused_expired_thread,
        why: "The model reused a worker thread that already expired and restarted in the real pool.",
      },
    ],
  },
  Mutant {
    init: "startMissLocalWake",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["fork1", "fork2"],
      differs: strands_a_task,
      why: "The other worker sleeps on beside the task a callback submitted.",
    }],
  },
  Mutant {
    init: "startOneSignal",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["replayBurst"],
      differs: strands_a_task,
      why: "The second task of a burst wakes nobody.",
    }],
  },
  Mutant {
    init: "startIgnoreCap",
    step: "replayBusyStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["repeat1"],
      differs: runs_a_younger_task,
      why: "The worker claims its own new task a fourth time while older foreign work waits.",
    }],
  },
  Mutant {
    init: "startIgnorePeers",
    step: "replayBusyStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["repeat1", "finish1"],
      differs: runs_a_younger_task,
      why: "The worker passes over an older task behind its busy peer.",
    }],
  },
  Mutant {
    init: "startDiscard",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["replayClose", "replayDrop"],
      differs: loses_waiting_tasks,
      why: "The tasks that waited outside are gone.",
    }],
  },
  Mutant {
    init: "startAcceptLate",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: SUBMISSIONS,
      differs: takes_a_late_task,
      why: "The closed model takes what the pool refuses.",
    }],
  },
  Mutant {
    init: "startLeaveEarly",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: CLAIMS,
      differs: strands_a_task,
      why: "The worker ends while a task waits, which the pool still runs.",
    }],
  },
  Mutant {
    init: "startAbandon",
    step: "replayPanicStep",
    lifo: false,
    expires: false,
    ways: &[
      Way {
        actions: &["panic1", "replaySubmit"],
        differs: strands_a_task,
        why: "A task waits for the panicked worker that nobody replaced.",
      },
      Way {
        actions: &["replaySubmit"],
        differs: differs_in_the_worker_number,
        why: "Only the number differs: worker 1 is gone in the model, and the replay gives the task the lowest free number, \
              whichever thread runs it.",
      },
      Way {
        actions: &["replaySubmit"],
        differs: not_renewed_after_panic,
        why: "The panicked worker was abandoned instead of replaced, so the next task runs without a renewed thread.",
      },
    ],
  },
  Mutant {
    init: "startCountEnded",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["hold0", "hold1", "replayClose", "repeat1", "repeat2", "finish1", "finish2", "panic1", "panic2"],
      differs: is_full_beside_a_free_worker,
      why: "A worker that is unstarted or ended counts as active.",
    }],
  },
  Mutant {
    init: "startOneBusyIsFull",
    step: "replayStep",
    lifo: false,
    expires: false,
    ways: &[Way {
      actions: &["hold1", "replaySubmit", "repeat1", "repeat2", "finish1", "finish2", "panic1", "panic2"],
      differs: is_full_beside_a_free_worker,
      why: "One busy worker makes the pool full.",
    }],
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_fork_join_executor_rejects_each_mutant() {
  for mutant in MUTANTS {
    let found = replay(mutant.init, mutant.init, mutant.step, mutant.lifo, mutant.expires);
    assert_eq!(mutant.judge(&found), Ok(()));
  }
}

fn observed(running: &[(i64, i64)], waiting: i64) -> Observed {
  Observed { running: running.iter().copied().collect(), waiting, ..Observed::default() }
}

/// The divergences of a watched replay in which the model and the pool are in
/// the given states after each action.
fn watched(steps: &[(&str, Observed, Observed)]) -> Vec<Divergence> {
  let mut watch = Watch::default();
  for (action, model, real) in steps {
    watch.enter(action);
    watch.compare(model, real);
  }
  watch.found
}

/// The control of a model in which a burst signals one worker.
fn one_signal() -> &'static Mutant {
  MUTANTS.iter().find(|mutant| mutant.init == "startOneSignal").expect("the control is registered")
}

fn stranding_walk() -> [(&'static str, Observed, Observed); 2] {
  let idle = || observed(&[], 0);
  [("hold0", idle(), idle()), ("replayBurst", observed(&[(1, 1)], 1), observed(&[(1, 1), (2, 2)], 0))]
}

#[test]
fn a_walk_counts_only_its_first_divergence_and_the_next_walk_counts_again() {
  let [start, burst] = stranding_walk();
  let later = ("finish1", observed(&[], 5), observed(&[], 0));

  let found = watched(&[start.clone(), burst.clone(), later, start, burst]);

  let places: Vec<_> = found.iter().map(|divergence| (divergence.step, divergence.action.as_str())).collect();
  assert_eq!(places, [(1, "replayBurst"), (1, "replayBurst")]);
  assert_eq!(one_signal().judge(&found), Ok(()));
}

#[test]
fn an_unlisted_divergence_after_a_listed_one_is_reported() {
  let [start, burst] = stranding_walk();
  let lost = ("replayClose", observed(&[(1, 1)], 0), observed(&[(1, 1)], 1));

  let report = one_signal().judge(&watched(&[start.clone(), burst, start, lost])).unwrap_err();

  assert!(report.starts_with("startOneSignal left the executor in a way that is not listed"), "{report}");
  assert!(report.contains("action: \"replayClose\""), "{report}");
}

#[test]
fn a_listed_action_with_another_difference_is_reported() {
  let [start, _] = stranding_walk();
  let younger = ("replayBurst", observed(&[(1, 2)], 1), observed(&[(1, 1)], 1));

  let report = one_signal().judge(&watched(&[start, younger])).unwrap_err();

  assert!(report.contains("action: \"replayBurst\""), "{report}");
}

#[test]
fn a_listed_difference_after_another_action_is_reported() {
  let [start, (_, model, real)] = stranding_walk();

  let report = one_signal().judge(&watched(&[start, ("replaySubmit", model, real)])).unwrap_err();

  assert!(report.starts_with("startOneSignal left the executor in a way that is not listed"), "{report}");
  assert!(report.contains("action: \"replaySubmit\""), "{report}");
}

#[test]
fn a_broken_model_that_never_diverges_is_reported() {
  let [start, _] = stranding_walk();

  assert_eq!(
    one_signal().judge(&watched(&[start])),
    Err("the executor matched every walk of startOneSignal".to_owned())
  );
}

#[test]
fn lazy_spawn_after_early_panic_tracks_renewed_slot_accurately() {
  let mut replay = Replay::new();
  replay.start(1, false).unwrap();
  assert!(replay.observe().renewed.is_empty());

  // Slot 0 panics before slot 1 has ever spawned: replacement gets thread 2.
  replay.release(1, Command::Panic).unwrap();
  replay.settle();

  // Next task wakes the replaced slot 0 thread (thread 2) -> renewed = {1}.
  replay.submit_outside().unwrap();
  replay.settle();
  assert_eq!(replay.observe().renewed, BTreeSet::from([1]));

  // Next task lazily spawns slot 1 for the first time (thread 3) -> renewed stays {1}.
  replay.submit_outside().unwrap();
  replay.settle();
  assert_eq!(replay.observe().renewed, BTreeSet::from([1]));

  replay.release(1, Command::Return).unwrap();
  replay.release(2, Command::Return).unwrap();
  replay.close().unwrap();
  replay.settle();
}

/// Without the wait for the returned worker to sleep, some of these tasks start
/// a second thread (#3028).
#[test]
fn a_task_after_a_return_wakes_the_only_thread() {
  let mut replay = Replay::new();
  for _ in 0..500 {
    replay.submit_outside().unwrap();
    replay.settle();
    replay.release(1, Command::Return).unwrap();
    replay.settle();
  }
  let observed = replay.observe();
  assert_eq!((observed.live, observed.max_thread), (1, 1));
}

#[test]
fn a_thread_keeps_its_number_when_a_later_probe_moves_the_offset() {
  let mut replay = Replay::new();
  replay.start(1, false).unwrap();
  replay.release(1, Command::Panic).unwrap();
  replay.settle();
  replay.submit_outside().unwrap();
  replay.settle();
  let renewed = BTreeSet::from([1]);
  assert_eq!(replay.observe().renewed, renewed);

  replay.thread_number_offset += 1;
  assert_eq!(replay.observe().renewed, renewed, "while its task runs");

  replay.release(1, Command::Return).unwrap();
  replay.settle();
  replay.submit_outside().unwrap();
  replay.settle();
  assert_eq!(replay.observe().renewed, renewed, "after it has claimed another task");
}

/// An expired thread must not stand for the panicked one, whose end may come
/// after the start of its replacement while another task still waits.
#[test]
fn a_panicked_thread_is_awaited_though_another_expired_before() {
  let mut replay = Replay::with_options(false, true);
  let task = |task, thread: &str| HeldTask { task, thread: thread.to_owned(), commands: channel().0 };
  replay.bind(vec![task(1, "expired-3")]);
  replay.held.clear();
  replay.ended_threads = 1;
  replay.bind(vec![task(2, "panicked-4"), task(3, "running-5")]);
  replay.held.remove(&1);
  replay.panics = 1;
  replay.next = 6;

  let HeldTask { task, thread, commands } = task(4, "replacement-6");
  replay.sender.send(Event::Started { task, thread, commands }).unwrap();
  replay.sender.send(Event::Ended).unwrap();
  replay.settle();

  let observed = replay.observe();
  assert_eq!(observed.running, BTreeMap::from([(1, 4), (2, 3)]));
  assert_eq!((observed.waiting, observed.live), (1, 2));
}
