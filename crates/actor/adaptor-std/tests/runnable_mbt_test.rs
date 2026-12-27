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

//! Replays `specs/interface/runnable_contract.qnt` on the two pools of this crate, with negative
//! controls that name the action and the field in which each broken model
//! differs (#2480).
//!
//! The pools have one thread, so that they run their tasks in the order of the
//! model. Task 1 is made with `Runnable::new`, task 2 with
//! `Runnable::from_boxed`, and task 3 with `Runnable::from_raw` of a value that
//! is no box. A task counts its runs and its releases outside itself.
//!
//! The thread of a pool enters the oldest task at once and waits inside it. The
//! run counts when the replay reaches it, so until then the task still waits, as
//! in the model.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  io, mem,
  num::NonZeroUsize,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  ptr,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicI64, Ordering},
    mpsc::{channel, Receiver, Sender},
    Mutex,
  },
  time::Duration,
};

use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolConfig, ThreadPoolExecutor};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, RunnableVTable,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

mod test_support;
use test_support::dilated;

const SPEC: &str = "specs/interface/runnable_contract.qnt";
/// How long the thread of a pool gets to finish a task.
const LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Place {
  Unmade,
  Held,
  Queued,
  Refused,
  Apart,
  Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct SeenTask {
  place: Place,
  runs: i64,
  releases: i64,
}

/// How a task goes on once the replay has reached its run.
enum Order {
  Return,
  Panic,
}

#[derive(PartialEq, Eq)]
enum Event {
  Entered(i64),
  Released(i64),
  /// The thread of the pool has come to a task of the replay's own.
  Rests,
}

/// What a task does. The replay never frees one, so that a pool that runs or
/// drops a task twice still finds it, and the counts tell.
struct Body {
  task: i64,
  runs: AtomicI64,
  releases: AtomicI64,
  orders: Mutex<Receiver<Order>>,
  events: Sender<Event>,
}

impl Body {
  fn run(&self) {
    // Nobody listens or gives orders any more once the walk is over.
    self.events.send(Event::Entered(self.task)).unwrap_or(());
    let order = self.orders.lock().expect("no run panics with the lock").recv();
    self.runs.fetch_add(1, Ordering::SeqCst);
    if matches!(order, Ok(Order::Panic)) {
      // Unwinds like a panic without the message of the hook.
      resume_unwind(Box::new("replayed panic"));
    }
  }
}

/// What a task holds. Its drop is the release of the task.
struct Hold(&'static Body);

impl Hold {
  fn run(self) {
    self.0.run();
  }
}

impl Drop for Hold {
  fn drop(&mut self) {
    self.0.releases.fetch_add(1, Ordering::SeqCst);
    self.0.events.send(Event::Released(self.0.task)).unwrap_or(());
  }
}

/// The functions of a task that is the address of a [`Body`] itself.
static BODY: RunnableVTable = RunnableVTable { run: run_body, drop: drop_body };

/// # Safety
///
/// `data` is the address of a [`Body`].
unsafe fn run_body(data: *const ()) {
  // SAFETY: as above, and a body is never freed.
  Hold(unsafe { &*data.cast::<Body>() }).run();
}

/// # Safety
///
/// As for [`run_body`].
unsafe fn drop_body(data: *const ()) {
  // SAFETY: as above, and a body is never freed.
  drop(Hold(unsafe { &*data.cast::<Body>() }));
}

type Parts = (*const (), &'static RunnableVTable);

/// What the replay has of a task that was made.
enum Kept {
  Task(Runnable),
  Refusal(RejectedExecution),
  Apart(Parts),
  /// The pool has the task, or the task is gone.
  Nothing,
}

struct Made {
  body: &'static Body,
  orders: Option<Sender<Order>>,
  kept: Kept,
  /// What the task was made of when it was handed over.
  handed: Option<Parts>,
}

struct Replay {
  pool: Box<dyn DispatcherExecutor>,
  events: Sender<Event>,
  seen: Receiver<Event>,
  made: BTreeMap<i64, Made>,
  /// The tasks the pool took whose run the replay has not reached, the oldest
  /// first.
  waiting: VecDeque<i64>,
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("the replay has no {what}"))
}

impl Replay {
  fn new(pool: Box<dyn DispatcherExecutor>) -> Self {
    let (events, seen) = channel();
    Self { pool, events, seen, made: BTreeMap::new(), waiting: VecDeque::new() }
  }

  fn made(&mut self, task: i64) -> Result<&mut Made> {
    Ok(self.made.get_mut(&task).ok_or_else(|| missing("such task"))?)
  }

  /// Gives out what the replay has of `task`.
  fn take(&mut self, task: i64) -> Result<Kept> {
    Ok(mem::replace(&mut self.made(task)?.kept, Kept::Nothing))
  }

  fn take_task(&mut self, task: i64) -> Result<Runnable> {
    match self.take(task)? {
      | Kept::Task(runnable) => Ok(runnable),
      | _ => Err(missing("task in its hands").into()),
    }
  }

  fn make(&mut self, task: i64) {
    let (orders, received) = channel();
    let body: &'static Body = Box::leak(Box::new(Body {
      task,
      runs: AtomicI64::new(0),
      releases: AtomicI64::new(0),
      orders: Mutex::new(received),
      events: self.events.clone(),
    }));
    let runnable = match task {
      | 1 => {
        let hold = Hold(body);
        Runnable::new(move || hold.run())
      },
      | 2 => {
        let hold = Hold(body);
        Runnable::from_boxed(Box::new(move || hold.run()))
      },
      // SAFETY: the functions of `BODY` take the address of a body, any number
      // of times and on any thread.
      | _ => unsafe { Runnable::from_raw(ptr::from_ref(body).cast(), &BODY) },
    };
    self.made.insert(task, Made { body, orders: Some(orders), kept: Kept::Task(runnable), handed: None });
  }

  fn hand_over(
    &mut self,
    task: i64,
    how: fn(&dyn DispatcherExecutor, Runnable) -> result::Result<(), ExecutionFailure>,
  ) -> Result {
    let runnable = self.take_task(task)?;
    let parts = (runnable.data(), runnable.vtable());
    let answer = how(&*self.pool, runnable);
    if answer.is_ok() {
      self.waiting.push_back(task);
    }
    let made = self.made(task)?;
    made.handed = Some(parts);
    made.kept = match answer {
      | Ok(()) => Kept::Nothing,
      | Err(ExecutionFailure::Rejected(refusal)) => Kept::Refusal(refusal),
      | Err(ExecutionFailure::NoThread(kept)) => return Err(kept.into()),
    };
    Ok(())
  }

  fn take_back(&mut self, task: i64) -> Result {
    let Kept::Refusal(refusal) = self.take(task)? else { return Err(missing("refusal").into()) };
    let runnable = refusal.into_task();
    let made = self.made(task)?;
    let (data, vtable) = made.handed.ok_or_else(|| missing("such hand-over"))?;
    if runnable.data() != data || !ptr::eq(runnable.vtable(), vtable) {
      return Err(io::Error::other(format!("the refusal of task {task} carries another task")).into());
    }
    made.kept = Kept::Task(runnable);
    Ok(())
  }

  /// Lets the run of `task` go on, now or as soon as it begins.
  fn order(&mut self, task: i64, panics: bool) -> Result {
    let orders = self.made(task)?.orders.take().ok_or_else(|| missing("run of this task ahead"))?;
    Ok(orders.send(if panics { Order::Panic } else { Order::Return }).map_err(|_| missing("task to run"))?)
  }

  /// Waits for `event`. One that does not come shows as a difference between the
  /// model and the pool.
  fn wait_for(&self, event: &Event) {
    while let Ok(seen) = self.seen.recv_timeout(dilated(LIMIT)) {
      if seen == *event {
        return;
      }
    }
  }

  /// The pool runs its oldest task. The step ends when the thread has left the
  /// task behind: it has come to the next one, or to one of the replay's own. A
  /// closed pool refuses that, and its thread ends.
  fn work(&mut self, panics: bool) -> Result {
    let task = self.waiting.pop_front().ok_or_else(|| missing("task in the pool"))?;
    self.order(task, panics)?;
    self.wait_for(&Event::Released(task));
    if let Some(next) = self.waiting.front() {
      self.wait_for(&Event::Entered(*next));
    } else {
      let events = self.events.clone();
      if self.pool.execute(Runnable::new(move || events.send(Event::Rests).unwrap_or(()))).is_ok() {
        self.wait_for(&Event::Rests);
      }
    }
    Ok(())
  }

  fn run_here(&mut self, task: i64, panics: bool) -> Result {
    let runnable = self.take_task(task)?;
    self.order(task, panics)?;
    let outcome = catch_unwind(AssertUnwindSafe(|| runnable.run()));
    if outcome.is_err() == panics {
      Ok(())
    } else {
      Err(io::Error::other(format!("the run of task {task} hides how it ended")).into())
    }
  }

  /// Drops what the replay has of `task`. A drop that runs the task finds no
  /// order to wait for, so that the run shows in the counts.
  fn leave(&mut self, task: i64) -> Result {
    let kept = self.take(task)?;
    self.made(task)?.orders = None;
    match kept {
      | Kept::Task(runnable) => drop(runnable),
      | Kept::Refusal(refusal) => drop(refusal),
      | _ => return Err(missing("task to drop").into()),
    }
    Ok(())
  }

  fn take_apart(&mut self, task: i64) -> Result {
    let parts = self.take_task(task)?.into_raw();
    self.made(task)?.kept = Kept::Apart(parts);
    Ok(())
  }

  fn put_together(&mut self, task: i64) -> Result {
    let Kept::Apart((data, vtable)) = self.take(task)? else { return Err(missing("task taken apart").into()) };
    // SAFETY: the two come from `into_raw`, and go into one task.
    self.made(task)?.kept = Kept::Task(unsafe { Runnable::from_raw(data, vtable) });
    Ok(())
  }

  fn see(&self, task: i64) -> SeenTask {
    let Some(made) = self.made.get(&task) else { return SeenTask { place: Place::Unmade, runs: 0, releases: 0 } };
    let place = match made.kept {
      | Kept::Task(_) => Place::Held,
      | Kept::Refusal(_) => Place::Refused,
      | Kept::Apart(_) => Place::Apart,
      | Kept::Nothing if self.waiting.contains(&task) => Place::Queued,
      | Kept::Nothing => Place::Gone,
    };
    SeenTask { place, runs: made.body.runs.load(Ordering::SeqCst), releases: made.body.releases.load(Ordering::SeqCst) }
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  /// The last action, and the fields in which the model and the replay differ
  /// after it.
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<&'static str>>>,
}

#[derive(Debug, Deserialize)]
struct Seen {
  tasks: BTreeMap<i64, SeenTask>,
  #[serde(skip)]
  log: Option<Log>,
}

impl PartialEq for Seen {
  fn eq(&self, other: &Self) -> bool {
    let mut differing = BTreeSet::new();
    let mut note = |field, same: bool| {
      if !same {
        differing.insert(field);
      }
    };
    note("tasks", self.tasks.keys().eq(other.tasks.keys()));
    for (one, two) in self.tasks.values().zip(other.tasks.values()) {
      note("place", one.place == two.place);
      note("runs", one.runs == two.runs);
      note("releases", one.releases == two.releases);
    }
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

type MakePool = fn() -> Box<dyn DispatcherExecutor>;

struct PoolDriver {
  make_pool: MakePool,
  replay: Replay,
  log: Log,
}

impl State<PoolDriver> for Seen {
  fn from_driver(driver: &PoolDriver) -> Result<Self> {
    Ok(Self { tasks: (1..=3).map(|task| (task, driver.replay.see(task))).collect(), log: Some(driver.log.clone()) })
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| missing(&format!("pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for PoolDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    let task = || pick::<i64>(step, "t");
    match action {
      | "init" => self.replay = Replay::new((self.make_pool)()),
      | "make" => self.replay.make(task()?),
      | "execute" | "bugRefusesWithoutTask" => self.replay.hand_over(task()?, |pool, task| pool.execute(task))?,
      | "offer" => self.replay.hand_over(task()?, |pool, task| {
        pool.offer(task).map(|left| assert!(left.is_none(), "the queue of these pools is never full"))
      })?,
      | "takeBack" => self.replay.take_back(task()?)?,
      | "work" | "bugRunsTwice" | "bugReleasesAgain" => self.replay.work(pick(step, "panics")?)?,
      | "runHere" => self.replay.run_here(task()?, pick(step, "panics")?)?,
      | "leave" | "bugLeaveRuns" => self.replay.leave(task()?)?,
      | "takeApart" => self.replay.take_apart(task()?)?,
      | "putTogether" => self.replay.put_together(task()?)?,
      | "close" => self.replay.pool.shutdown(),
      | other => return Err(io::Error::other(format!("the replay does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn thread_pool() -> Box<dyn DispatcherExecutor> {
  Box::new(ThreadPoolExecutor::new("runnable-mbt", ThreadPoolConfig::new(1)))
}

fn fork_join_pool() -> Box<dyn DispatcherExecutor> {
  ForkJoinExecutorFactory::new(NonZeroUsize::MIN).create("runnable-mbt")
}

/// Replays the walks that `step` of the model takes on the pool that `make_pool`
/// makes.
fn replay(step: &str, make_pool: MakePool) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = PoolDriver { make_pool, replay: Replay::new(make_pool()), log: log.clone() };
  let config = Config {
    test_name: format!("runnable {step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(200),
      max_steps: Some(20),
      seed: "0x2480".to_owned(),
    },
  };
  (
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
      } else {
        run_test(driver, config)
      }
    },
    log,
  )
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn runnable_matches_quint_spec() {
  let actions =
    ["close", "execute", "init", "leave", "make", "offer", "putTogether", "runHere", "takeApart", "takeBack", "work"];
  for (pool, make_pool) in [("thread pool", thread_pool as MakePool), ("fork-join pool", fork_join_pool)] {
    let (outcome, log) = replay("step", make_pool);
    if let Err(error) = outcome {
      panic!("the {pool} leaves the model at `{}` in {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
    }
    assert_eq!(*log.actions.borrow(), actions.map(str::to_owned).into(), "the walks on the {pool}");
  }
}

/// Each walk below breaks one rule of the model. The replay must stop at the
/// broken action, and in the one field the rule is about.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn runnable_rejects_each_mutant() {
  for (mutant, action, field) in [
    ("stepBugRunsTwice", "bugRunsTwice", "runs"),
    ("stepBugReleasesAgain", "bugReleasesAgain", "releases"),
    ("stepBugRefusesWithoutTask", "bugRefusesWithoutTask", "releases"),
    ("stepBugLeaveRuns", "bugLeaveRuns", "runs"),
  ] {
    let (outcome, log) = replay(mutant, thread_pool);
    let stop = (log.action.take(), log.differing.take());
    assert_eq!(stop, (action.to_owned(), [field].into()), "the replay of `{mutant}` ends with {outcome:?}");
  }
}
