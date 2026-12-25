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

//! Replays `specs/balancing_team.qnt` on a balancing dispatcher whose actors run
//! on the threads of a real fork-join pool. The threads take the runs by
//! themselves, and nothing here drives the system by hand (#70). The replay of
//! the kernel (`balancing_team_mbt_test.rs`) goes through every step of a run
//! instead, on one thread.
//!
//! Each actor keeps its message until the replay lets it finish. After each
//! input the replay waits until every task of the pool that has not ended is
//! kept by such an actor. Nobody is on the way then, so which actor holds which
//! message no longer depends on how fast a thread is.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env, io,
  num::NonZeroUsize,
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ForkJoinExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
    INTERNAL_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/impl/balancing_team_impl.qnt";
const SEED: &str = "0x70";
const SAMPLES: usize = 100;
const STEPS: usize = 16;
const TEAM: &str = "team-dispatcher";
const MEMBERS: [i64; 3] = [1, 2, 3];
/// The model's `THROUGHPUT`.
const THROUGHPUT: u32 = 2;
/// More threads than members, so that the pool is never full, as the model has it.
const THREADS: usize = 8;
/// How long the threads get to come to rest. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Work {
  /// The tasks of the pool that have not ended.
  tasks: usize,
  /// The message that each busy member keeps.
  holds: BTreeMap<i64, i64>,
  /// Whether the walk is over, so that no member keeps a message.
  over: bool,
}

#[derive(Default)]
struct Shared {
  work: Mutex<Work>,
  changed: Condvar,
}

impl Shared {
  fn change<R>(&self, change: impl FnOnce(&mut Work) -> R) -> R {
    let changed = change(&mut self.work.lock().unwrap());
    self.changed.notify_all();
    changed
  }

  /// Waits until every task that has not ended belongs to a member that keeps
  /// a message. Returns whether that came within the limit.
  fn comes_to_rest(&self) -> bool {
    let limit = TestTimeFactor::from_env().dilated(HUNG);
    let work = self.work.lock().unwrap();
    !self.changed.wait_timeout_while(work, limit, |work| work.tasks != work.holds.len()).unwrap().1.timed_out()
  }
}

/// Counts a task from its submission until it has ended or is dropped.
struct TaskCount(Arc<Shared>);

impl TaskCount {
  fn new(shared: &Arc<Shared>) -> Self {
    shared.change(|work| work.tasks += 1);
    Self(Arc::clone(shared))
  }
}

impl Drop for TaskCount {
  fn drop(&mut self) {
    self.0.change(|work| work.tasks -= 1);
  }
}

/// A fork-join pool whose tasks are counted.
struct CountedExecutor {
  pool: Box<dyn DispatcherExecutor>,
  shared: Arc<Shared>,
}

impl DispatcherExecutor for CountedExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    let count = TaskCount::new(&self.shared);
    self.pool.execute(Runnable::new(move || {
      task.run();
      drop(count);
    }))
  }

  fn is_at_full_throttle(&self) -> bool {
    self.pool.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct CountedFactory {
  pools: ForkJoinExecutorFactory,
  shared: Arc<Shared>,
}

impl CountedFactory {
  fn counted(&self, pool: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(CountedExecutor { pool, shared: Arc::clone(&self.shared) })
  }
}

impl DispatcherExecutorFactory for CountedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.pools.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.counted(self.pools.create_pinned(name))
  }
}

/// Keeps each message until the replay lets it finish.
struct Worker {
  member: i64,
  shared: Arc<Shared>,
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(&number) = message.downcast_ref::<i64>() {
      self.shared.change(|work| work.holds.insert(self.member, number));
      let work = self.shared.work.lock().unwrap();
      let finished = |work: &mut Work| !work.over && work.holds.get(&self.member) == Some(&number);
      drop(self.shared.changed.wait_while(work, finished).unwrap());
    }
    Ok(())
  }
}

/// One walk: the members of a team on their own actor system.
struct Team {
  system: ActorSystem,
  shared: Arc<Shared>,
  members: BTreeMap<i64, ActorRef>,
  sent: i64,
  done: BTreeSet<i64>,
}

impl Team {
  /// Starts the members one after another, because a walk through the team
  /// follows the order in which they joined.
  fn start(teamwork: bool) -> Result<Self> {
    let shared = Arc::new(Shared::default());
    let executor = Arc::new(CountedFactory {
      pools: ForkJoinExecutorFactory::new(NonZeroUsize::new(THREADS).expect("a pool has threads")),
      shared: Arc::clone(&shared),
    });
    let config = DispatcherConfig { id: TEAM.to_owned(), kind: DispatcherKind::Balancing };
    let dispatchers = Dispatchers::new(vec![config])
      .with_executor(DEFAULT_DISPATCHER_ID, executor.clone(), Throughput::new(5))
      // The guardian that starts and stops the members runs here.
      .with_executor(INTERNAL_DISPATCHER_ID, executor.clone(), Throughput::new(5))
      .with_executor(TEAM, executor, Throughput::new(THROUGHPUT))
      .with_executor_settings(TEAM, ExecutorSettings::empty().with_attempt_teamwork(teamwork));
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let system = ActorSystem::with_setup("BalancingTeamPool", Arc::new(ChannelBoundary::new()), setup);
    let mut team = Self { system, shared, members: BTreeMap::new(), sent: 0, done: BTreeSet::new() };
    for member in MEMBERS {
      let shared = Arc::clone(&team.shared);
      let props = Props::new(move || Worker { member, shared: Arc::clone(&shared) }).with_dispatcher(TEAM);
      team.members.insert(member, team.system.actor_of(props));
      team.settle()?;
    }
    Ok(team)
  }

  fn settle(&self) -> Result {
    if self.shared.comes_to_rest() {
      return Ok(());
    }
    Err(io::Error::other("the threads of the pool did not come to rest").into())
  }

  fn send(&mut self, member: i64) {
    self.sent += 1;
    let actor = &self.members[&member];
    actor.tell(self.sent, actor.no_sender());
  }

  fn finish(&mut self, member: i64) -> Result {
    let finished = self.shared.change(|work| work.holds.remove(&member));
    self.done.insert(finished.ok_or_else(|| io::Error::other(format!("member {member} keeps no message")))?);
    Ok(())
  }

  fn observe(&self) -> Observed {
    let holds = self.shared.work.lock().unwrap().holds.clone();
    let taken: BTreeSet<_> = holds.values().chain(&self.done).copied().collect();
    Observed { queue: (1..=self.sent).filter(|n| !taken.contains(n)).collect(), holds, done: self.done.clone() }
  }
}

impl Drop for Team {
  /// Lets every member go, so that the system can end its threads.
  fn drop(&mut self) {
    self.shared.change(|work| work.over = true);
  }
}

/// What the model and the threads are compared by.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Observed {
  /// The messages that nobody has taken, in the order they were sent.
  queue: Vec<i64>,
  /// The message that each busy member keeps.
  holds: BTreeMap<i64, i64>,
  done: BTreeSet<i64>,
}

impl Observed {
  fn messages(&self) -> usize {
    self.queue.len() + self.holds.len() + self.done.len()
  }
}

#[derive(Deserialize)]
struct ModelState {
  queue: Vec<i64>,
  holds: BTreeMap<i64, i64>,
  done: BTreeSet<i64>,
}

impl From<ModelState> for Observed {
  fn from(model: ModelState) -> Self {
    let holds = model.holds.into_iter().filter(|&(_, number)| number != 0).collect();
    Self { queue: model.queue, holds, done: model.done }
  }
}

/// The first state of a walk in which the model and the threads differ.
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
    if model.messages() < real.messages() {
      "the model loses the messages that wait"
    } else if model.queue.len() > real.queue.len() && model.holds.len() < real.holds.len() {
      "the model leaves a message beside an idle member"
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
  compared: BTreeSet<String>,
  /// The first divergence of each walk that has one.
  found: Vec<Divergence>,
}

impl Walks {
  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    if model != real {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), model: model.clone(), real: real.clone() });
    }
  }
}

/// The state of the model, or that of the threads with the walks that note how
/// the two compare.
#[derive(Debug)]
enum Side {
  Model(Observed),
  Real(Observed, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|model| Self::Model(model.into()))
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
struct PoolDriver {
  team: Option<Team>,
  walks: Rc<RefCell<Walks>>,
}

impl State<PoolDriver> for Side {
  fn from_driver(driver: &PoolDriver) -> Result<Self> {
    let real = driver.team.as_ref().map(Team::observe).unwrap_or_default();
    Ok(Self::Real(real, Rc::clone(&driver.walks)))
  }
}

fn pick<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step has no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for PoolDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let starts = action.ends_with("Init") || MUTANTS.iter().any(|&(init, _)| init == action);
    {
      let mut walks = self.walks.borrow_mut();
      walks.diverged &= !starts;
      action.clone_into(&mut walks.action);
      if walks.diverged {
        return Ok(());
      }
    }
    if starts {
      self.team = Some(Team::start(pick(step, "teamwork")?)?);
      return Ok(());
    }
    let team = self.team.as_mut().ok_or_else(|| io::Error::other("a walk begins with its start"))?;
    match action {
      | "poolSend" => team.send(pick(step, "m")?),
      | "poolFinish" => team.finish(pick(step, "m")?)?,
      | "poolStop" => team.system.stop(&team.members[&pick(step, "m")?]),
      | "rests" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    team.settle()
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolDriver {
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
  let driver = PoolDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("poolStep".to_owned()),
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
fn the_pool_shares_the_messages_as_the_model_does() {
  let walks = replay("poolInit");
  assert!(walks.found.is_empty(), "the threads left the model: {:#?}", walks.found.first());
  for action in ["poolSend", "poolFinish", "poolStop"] {
    assert!(walks.compared.contains(action), "no walk reached {action}: {:?}", walks.compared);
  }
}

/// Each broken model, with the action at which its walks first leave the threads
/// and how they differ there.
const MUTANTS: [(&str, (&str, &str)); 3] = [
  ("poolNoWalk", ("poolSend", "the model leaves a message beside an idle member")),
  ("poolSkipsClosed", ("poolSend", "the model leaves a message beside an idle member")),
  ("poolCloseDrains", ("poolFinish", "the model loses the messages that wait")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_pool_leaves_each_broken_model_where_it_differs() {
  for (init, expected) in MUTANTS {
    let found = replay(init).found;
    let shown: BTreeSet<_> = found.iter().map(|found| (found.action.as_str(), found.difference())).collect();
    assert_eq!(shown, BTreeSet::from([expected]), "{init}: {found:#?}");
  }
}
