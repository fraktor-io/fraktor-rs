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

//! Replays the `keptStep` walks of `specs/dispatcher_lifecycle.qnt` on a real
//! system with a registered dispatcher (#2699). The walk keeps the dispatcher
//! through its execution context, hands it tasks, and terminates and drops the
//! system around them. The kernel's replay (`lazy_dispatcher_executor_mbt_test.rs`)
//! goes through the shutdown schedule on the dispatcher alone instead.
//!
//! Each task stays on its thread until the walk lets it end, and every step
//! waits until its task has begun or ended, so no state depends on how fast a
//! thread is.

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  env, io,
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Condvar, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ForkJoinExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, scheduler::TaskExecutor, setup::ActorSystemSetup},
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/impl/dispatcher_lifecycle_impl.qnt";
const SEED: &str = "0x2699";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
const KEPT: &str = "kept-dispatcher";
/// More threads than the model has inhabitants, so that every task begins.
const THREADS: usize = 4;
/// No walk lasts this long, so that the shutdown action runs only when the
/// scheduler closes, as in the model's walks.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);
/// How long a thread gets to begin or end a task. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Work {
  /// The tasks that an executor has taken and that have not ended.
  tasks: usize,
  made: usize,
  shutdowns: usize,
}

#[derive(Default)]
struct Shared {
  work: Mutex<Work>,
  changed: Condvar,
}

impl Shared {
  fn change(&self, change: impl FnOnce(&mut Work)) {
    change(&mut self.work.lock().unwrap());
    self.changed.notify_all();
  }

  /// Waits until `tasks` tasks have not ended.
  fn comes_down_to(&self, tasks: usize) -> Result {
    let limit = TestTimeFactor::from_env().dilated(HUNG);
    let work = self.work.lock().unwrap();
    if self.changed.wait_timeout_while(work, limit, |work| work.tasks != tasks).unwrap().1.timed_out() {
      return Err(io::Error::other("a task did not end").into());
    }
    Ok(())
  }
}

/// Counts a task until it has ended, with what its dispatcher does then.
struct TaskCount(Arc<Shared>);

impl Drop for TaskCount {
  fn drop(&mut self) {
    self.0.change(|work| work.tasks -= 1);
  }
}

/// A fork-join pool that notes its tasks and its shutdown.
struct NotedExecutor {
  pool: Box<dyn DispatcherExecutor>,
  shut: AtomicBool,
  shared: Arc<Shared>,
}

impl DispatcherExecutor for NotedExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    self.shared.change(|work| work.tasks += 1);
    let count = TaskCount(Arc::clone(&self.shared));
    self.pool.execute(Runnable::new(move || {
      task.run();
      drop(count);
    }))
  }

  fn shutdown(&self) {
    if !self.shut.swap(true, Ordering::AcqRel) {
      self.shared.change(|work| work.shutdowns += 1);
    }
    self.pool.shutdown();
  }
}

struct NotedFactory {
  pools: ForkJoinExecutorFactory,
  shared: Arc<Shared>,
}

impl NotedFactory {
  fn noted(&self, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    self.shared.change(|work| work.made += 1);
    Box::new(NotedExecutor { pool, shut: AtomicBool::new(false), shared: Arc::clone(&self.shared) })
  }
}

impl DispatcherExecutorFactory for NotedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.noted(self.pools.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.noted(self.pools.create_pinned(name))
  }
}

/// One walk: a system, and an execution context of its dispatcher.
struct Kept {
  system: Option<ActorSystem>,
  context: Option<Arc<dyn TaskExecutor>>,
  shared: Arc<Shared>,
  /// Lets each task that runs end, the oldest first.
  running: VecDeque<mpsc::Sender<()>>,
  stranded: bool,
}

impl Kept {
  fn start() -> Result<Self> {
    let shared = Arc::new(Shared::default());
    let factory = NotedFactory {
      pools: ForkJoinExecutorFactory::new(NonZeroUsize::new(THREADS).expect("a pool has threads")),
      shared: Arc::clone(&shared),
    };
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(KEPT, Arc::new(factory), Throughput::new(5))
      .with_shutdown_timeout(KEPT, SHUTDOWN_TIMEOUT);
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let system = ActorSystem::with_setup("DispatcherAfterDrop", Arc::new(ChannelBoundary::new()), setup);
    let context = system.dispatcher_execution_context(KEPT).map_err(|error| io::Error::other(error.to_string()))?;
    Ok(Self { system: Some(system), context: Some(context), shared, running: VecDeque::new(), stranded: false })
  }

  /// Hands a task over and waits until it runs. A refusal comes back to the caller.
  fn submit(&mut self) -> Result {
    let context = self.context.as_ref().ok_or_else(|| io::Error::other("nobody holds the dispatcher"))?;
    let (begin, begun) = mpsc::channel();
    let (end, ended) = mpsc::channel::<()>();
    let task = Box::new(move || {
      begin.send(()).expect("the walk waits for the task to begin");
      // An error says that the walk is over, which lets the task end, too.
      match ended.recv() {
        | Ok(()) | Err(_) => {},
      }
    });
    if context.execute(task).is_err() {
      self.stranded = true;
      return Ok(());
    }
    begun.recv_timeout(TestTimeFactor::from_env().dilated(HUNG))?;
    self.running.push_back(end);
    Ok(())
  }

  fn leave(&mut self) -> Result {
    let end = self.running.pop_front().ok_or_else(|| io::Error::other("no task runs"))?;
    end.send(())?;
    self.shared.comes_down_to(self.running.len())
  }

  fn terminate(&mut self) -> Result {
    let system = self.system.as_mut().ok_or_else(|| io::Error::other("the system is gone"))?;
    system.close().map_err(|error| io::Error::other(format!("{error:?}")).into())
  }

  /// The model closes the scheduler in the same step that drops the system.
  fn drop_system(&mut self) -> Result {
    let system = self.system.take().ok_or_else(|| io::Error::other("the system is gone"))?;
    let ended = system.when_terminated();
    drop(system);
    ended.try_await_result(TestTimeFactor::from_env().dilated(HUNG))?;
    Ok(())
  }

  fn observe(&self) -> Observed {
    let work = self.shared.work.lock().unwrap();
    Observed {
      inhabitants: work.tasks,
      live: work.made > work.shutdowns,
      shutdowns: work.shutdowns,
      stranded: self.stranded,
    }
  }
}

/// What the model and the system are compared by.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
struct Observed {
  inhabitants: usize,
  live: bool,
  shutdowns: usize,
  stranded: bool,
}

/// The first state of a walk in which the model and the system differ.
#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

impl Divergence {
  /// Names the difference, so that a control can tell the one it expects.
  fn difference(&self) -> &'static str {
    let Self { model, real, .. } = self;
    if model.stranded && !real.stranded {
      "the model refuses a task that the dispatcher runs"
    } else if model.inhabitants > 0 && model.shutdowns > real.shutdowns {
      "the model shuts the executor down under a task"
    } else {
      "not listed"
    }
  }
}

/// What the walks of one replay have shown so far.
#[derive(Debug, Default)]
struct Walks {
  action: String,
  /// Whether the current walk has diverged, so that the rest of it says nothing.
  diverged: bool,
  system_dropped: bool,
  /// The compared actions, each with whether the system was gone before it.
  compared: BTreeSet<(String, bool)>,
  /// The first divergence of each walk that has one.
  found: Vec<Divergence>,
}

impl Walks {
  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged {
      return;
    }
    self.compared.insert((self.action.clone(), self.system_dropped));
    if model != real {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), model: model.clone(), real: real.clone() });
    }
  }
}

/// The state of the model, or that of the system with the walks that note how
/// the two compare.
#[derive(Debug)]
enum Side {
  Model(Observed),
  Real(Observed, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Observed::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Side {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

#[derive(Default)]
struct KeptDriver {
  kept: Option<Kept>,
  walks: Rc<RefCell<Walks>>,
}

impl State<KeptDriver> for Side {
  fn from_driver(driver: &KeptDriver) -> Result<Self> {
    let real = driver.kept.as_ref().map(Kept::observe).unwrap_or_default();
    Ok(Self::Real(real, Rc::clone(&driver.walks)))
  }
}

impl ReplayDriver for KeptDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let starts = action.starts_with("init");
    {
      let mut walks = self.walks.borrow_mut();
      walks.diverged &= !starts;
      walks.system_dropped = !starts && self.kept.as_ref().is_some_and(|kept| kept.system.is_none());
      action.clone_into(&mut walks.action);
      if walks.diverged {
        return Ok(());
      }
    }
    if starts {
      self.kept = Some(Kept::start()?);
      return Ok(());
    }
    let kept = self.kept.as_mut().ok_or_else(|| io::Error::other("a walk begins with its start"))?;
    match action {
      | "submit" => kept.submit()?,
      | "leave" => kept.leave()?,
      | "terminateSystem" => kept.terminate()?,
      | "dropSystem" => kept.drop_system()?,
      | "dropContext" => drop(kept.context.take()),
      | "rests" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for KeptDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that `init` starts.
fn replay(init: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = KeptDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("keptStep".to_owned()),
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
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_kept_dispatcher_outlives_its_system_as_in_the_model() {
  let walks = replay("init");
  assert!(walks.found.is_empty(), "the system left the model: {:#?}", walks.found.first());
  for (action, system_dropped) in [
    ("submit", false),
    ("leave", false),
    ("terminateSystem", false),
    ("dropSystem", false),
    ("submit", true),
    ("leave", true),
    ("dropContext", true),
  ] {
    let reached = walks.compared.contains(&(action.to_owned(), system_dropped));
    assert!(reached, "no walk reached {action} (system dropped: {system_dropped}): {:?}", walks.compared);
  }
}

/// Each broken model, with the action at which its walks first leave the system
/// and how they differ there.
const MUTANTS: [(&str, (&str, &str)); 2] = [
  ("initGoneWithSystem", ("submit", "the model refuses a task that the dispatcher runs")),
  ("initTaskHoldsNothing", ("dropContext", "the model shuts the executor down under a task")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_kept_dispatcher_leaves_each_broken_model_where_it_differs() {
  for (init, expected) in MUTANTS {
    let found = replay(init).found;
    let shown: BTreeSet<_> = found.iter().map(|found| (found.action.as_str(), found.difference())).collect();
    assert_eq!(shown, BTreeSet::from([expected]), "{init}: {found:#?}");
  }
}
