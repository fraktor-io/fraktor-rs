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

//! Real systems that end as the walks of `system_drop_boundary.qnt` say, each dropped
//! where the walk places its owner.

use std::any::Any;
use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_adaptor_tokio::dispatcher::TokioDispatcherExecutorFactory;
use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionPreparation};
use fraktor_actor_kernel::kernel::actor::logging::{InitializeLogger, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::ProviderSelection;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{DispatcherExecutorFactory, TaskSpawner};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;
use tokio::runtime::{Builder, Runtime};

use super::SpawnerBoundary;

const NAME: &str = "SystemDrop";

/// What a wait is for that must not end: far less than the 60 seconds that `close` waits.
const SOON: Duration = Duration::from_secs(20);

thread_local! {
  /// Whether this thread is inside the drop of the system.
  static IN_DROP: Cell<bool> = const { Cell::new(false) };
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// Whether a wait has ended without what it was for.
static MISSED: AtomicBool = AtomicBool::new(false);

/// Waits until `holds`, and returns whether it did within `limit`. A system that follows
/// the model misses no wait, so the first miss is a finding, and the walks after it are
/// not worth another full wait each.
fn comes_true(limit: Duration, holds: impl Fn() -> bool) -> bool {
  let limit = if MISSED.load(Ordering::SeqCst) { limit / 100 } else { limit };
  let deadline = Instant::now() + dilated(limit);
  while !holds() {
    if Instant::now() >= deadline {
      MISSED.store(true, Ordering::SeqCst);
      return false;
    }
    thread::sleep(dilated(Duration::from_micros(200)));
  }
  true
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Runner {
  Pool,
  Caller,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Threads {
  Starting,
  Refusing,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Home {
  PlainThread,
  Unwinding,
  InBlockOn,
  InTask,
  UnwindingTask,
  InReceive,
  OwnThread,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Workers {
  OneWorker,
  TwoWorkers,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub enum Limit {
  NeverPasses,
  PassesFirst,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "the spec names them so")]
pub enum Stage {
  ProviderStage,
  LoggerStage,
  ExtensionStage,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub enum Stopped {
  AtWork,
  BeforeDrop,
  InsideDrop,
  AfterDrop,
}

#[derive(Clone, Copy, Debug)]
pub struct Scene {
  pub runner: Runner,
  pub threads: Threads,
  pub home: Home,
  pub workers: Workers,
  pub limit: Limit,
}

/// What an owner does with its system.
type Work = Box<dyn FnOnce() + Send>;

/// Does its work when it is dropped.
struct OnDrop(Option<Work>);

impl Drop for OnDrop {
  fn drop(&mut self) {
    if let Some(work) = self.0.take() {
      work();
    }
  }
}

/// Starts every thread but the one that would end a system.
struct RefusesTheEnd(Arc<dyn ThreadSpawner>);

impl ThreadSpawner for RefusesTheEnd {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    if name == format!("{NAME}-shutdown") {
      return Err(NoThread::new("no thread is left".into()));
    }
    self.0.spawn(name, task)
  }
}

/// What the actor and the owner have done so far.
struct Seen {
  owner_gone: AtomicBool,
  returned: AtomicBool,
  stopped: Mutex<Stopped>,
  /// Where an actor that is held waits.
  gate: Mutex<Option<mpsc::Receiver<()>>>,
}

/// Its `post_stop` may wait for a task of the runtime.
struct Worker(Arc<Seen>);

impl Actor for Worker {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let gate = self.0.gate.lock().unwrap().take();
    if let Some(gate) = gate {
      gate.recv().unwrap_or_default();
    }
    *self.0.stopped.lock().unwrap() = if IN_DROP.get() {
      Stopped::InsideDrop
    } else if self.0.owner_gone.load(Ordering::SeqCst) {
      Stopped::AfterDrop
    } else {
      Stopped::BeforeDrop
    };
    Ok(())
  }
}

/// Drops its own system while it handles a message, and stops as [`Worker`] does.
struct Owner {
  worker: Worker,
  work: Arc<Mutex<Option<Work>>>,
}

impl Actor for Owner {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let work = self.work.lock().unwrap().take();
    work.expect("the owner drops its system once")();
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.worker.post_stop()
  }
}

/// Answers the system as no logger does.
struct WrongLogger;

impl Actor for WrongLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.sender().tell("not-initialized", context.self_ref());
    }
    Ok(())
  }
}

struct Prepared;

impl Extension for Prepared {}

struct PreparedId;

impl ExtensionId for PreparedId {
  type Ext = Prepared;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Prepared, ExtensionError> {
    Ok(Prepared)
  }
}

/// One system with its owner.
pub struct DroppedSystem {
  runtime: Arc<Runtime>,
  scene: Scene,
  system: Option<ActorSystem>,
  boundary: Weak<SpawnerBoundary>,
  end: Option<TerminationFuture>,
  seen: Arc<Seen>,
  work: Arc<Mutex<Option<Work>>>,
  let_go: Option<mpsc::Sender<()>>,
}

impl DroppedSystem {
  fn new(scene: Scene) -> Self {
    let runtime = match scene.workers {
      | Workers::OneWorker => Builder::new_current_thread().build(),
      | Workers::TwoWorkers => Builder::new_multi_thread().worker_threads(2).build(),
    };
    let seen = Seen {
      owner_gone: AtomicBool::new(false),
      returned: AtomicBool::new(false),
      stopped: Mutex::new(Stopped::AtWork),
      gate: Mutex::new(None),
    };
    Self {
      runtime: Arc::new(runtime.expect("a runtime starts")),
      scene,
      system: None,
      boundary: Weak::new(),
      end: None,
      seen: Arc::new(seen),
      work: Arc::default(),
      let_go: None,
    }
  }

  /// Creates a system with an actor on its default dispatcher.
  pub fn start(scene: Scene) -> Self {
    let mut this = Self::new(scene);
    let boundary = this.new_boundary();
    let mut system = ActorSystem::with_setup(NAME, boundary, this.setup());
    let (seen, work) = (Arc::clone(&this.seen), Arc::clone(&this.work));
    let actor = system.actor_of(match scene.home {
      | Home::InReceive => Props::new(move || Owner { worker: Worker(Arc::clone(&seen)), work: Arc::clone(&work) }),
      | _ => Props::new(move || Worker(Arc::clone(&seen))),
    });
    system.run_until_idle();
    drop(actor);
    this.end = Some(system.when_terminated());
    this.system = Some(system);
    this
  }

  /// Creates a system whose start fails at `stage`, in the place of its owner.
  pub fn fail_start(scene: Scene, stage: Stage) -> Self {
    let mut this = Self::new(scene);
    let boundary = this.new_boundary();
    let setup = match stage {
      | Stage::ProviderStage => {
        this.setup().with_setup(BootstrapSetup::new().with_actor_ref_provider(ProviderSelection::Remote))
      },
      | Stage::LoggerStage => {
        let logger = LoggerSpec::new("WrongLogger", Props::new(|| WrongLogger));
        this.setup().with_setup(LoggersSetup::defaults().with_loggers(vec![logger]))
      },
      | Stage::ExtensionStage => {
        let fails = |_: &ActorSystem| Err(ExtensionError::new("RuntimeException", "the start fails"));
        this.setup().with_setup(ExtensionPreparation::new::<PreparedId>(fails))
      },
    };
    this.leave(move || {
      ActorSystem::try_with_setup(NAME, boundary, setup).map(drop).expect_err("the start fails");
    });
    this
  }

  fn new_boundary(&mut self) -> Arc<SpawnerBoundary> {
    let channel = ChannelBoundary::new();
    let threads = channel.thread_spawner().expect("the standard library has threads");
    let threads = match self.scene.threads {
      | Threads::Starting => threads,
      | Threads::Refusing => Arc::new(RefusesTheEnd(threads)),
    };
    let boundary = Arc::new(SpawnerBoundary::new(channel, threads, None));
    self.boundary = Arc::downgrade(&boundary);
    boundary
  }

  fn setup(&self) -> ActorSystemSetup {
    let limit = match self.scene.limit {
      | Limit::NeverPasses => Duration::from_secs(60 * 60),
      | Limit::PassesFirst => Duration::from_millis(20),
    };
    let shutdown = CoordinatedShutdownConfig { close_actor_system_timeout: limit, ..Default::default() };
    let setup = ActorSystemSetup::empty()
      .with_setup(CoordinatedShutdownSettings::try_from(shutdown).expect("valid shutdown settings"));
    if self.scene.runner == Runner::Caller {
      return setup;
    }
    let pool: Arc<dyn DispatcherExecutorFactory> = match self.scene.workers {
      | Workers::OneWorker => Arc::new(ForkJoinExecutorFactory::new(2.try_into().expect("two threads"))),
      | Workers::TwoWorkers => Arc::new(TokioDispatcherExecutorFactory::new(self.runtime.handle())),
    };
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
    setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
  }

  /// Lets the actor wait in its `post_stop`.
  pub fn hold(&mut self) {
    let (let_go, gate) = mpsc::channel();
    *self.seen.gate.lock().unwrap() = Some(gate);
    self.let_go = Some(let_go);
  }

  /// Lets `/` fail, and waits until the actors have stopped.
  pub fn fail_root(&mut self) {
    let system = self.system.as_mut().expect("a running system");
    system.resolve_actor_ref(&system.guardian().path().parent()).tell(Kill, system.dead_letters());
    let deadline = Instant::now() + dilated(SOON);
    while *self.seen.stopped.lock().unwrap() == Stopped::AtWork {
      assert!(Instant::now() < deadline, "the actors stop after a failure of `/`");
      system.run_until_idle();
      thread::yield_now();
    }
  }

  /// Drops the system in the place of its owner.
  pub fn drop_system(&mut self) {
    let system = self.system.take().expect("a running system");
    if self.scene.home != Home::InReceive {
      self.leave(move || drop(system));
      return;
    }
    let owner = system.actor_selection_from_string("/user/*");
    let (dead_letters, weak) = (system.dead_letters(), system.downgrade());
    *self.work.lock().unwrap() = Some(self.marked(move || drop(system)));
    owner.tell("drop the system", dead_letters);
    if self.scene.runner == Runner::Caller {
      thread::spawn(move || weak.run_until_idle());
    }
    self.settle();
  }

  /// Does `work` where the owner lives, and waits for what must follow.
  fn leave(&mut self, work: impl FnOnce() + Send + 'static) {
    let work = OnDrop(Some(self.marked(work)));
    let runtime = Arc::clone(&self.runtime);
    let unwinds = move |work: OnDrop| {
      let _work = work;
      panic::resume_unwind(Box::new("the owner fails") as Box<dyn Any + Send>);
    };
    match self.scene.home {
      | Home::PlainThread => drop(thread::spawn(move || drop(work))),
      | Home::Unwinding => {
        drop(thread::spawn(move || panic::catch_unwind(AssertUnwindSafe(|| unwinds(work))).unwrap_err()));
      },
      | Home::InBlockOn => drop(thread::spawn(move || runtime.block_on(async move { drop(work) }))),
      | Home::InTask => {
        drop(thread::spawn(move || {
          let task = runtime.spawn(async move { drop(work) });
          runtime.block_on(task).expect("the task ends");
        }));
      },
      | Home::UnwindingTask => {
        drop(thread::spawn(move || {
          let task = runtime.spawn(async move { unwinds(work) });
          assert!(runtime.block_on(task).unwrap_err().is_panic(), "the task fails");
        }));
      },
      | Home::OwnThread => TokioSpawner::new(self.runtime.handle()).detached_dropper()(work),
      | Home::InReceive => panic!("an actor does the work in its `receive`"),
    }
    self.settle();
  }

  /// `work`, which leaves its marks when it begins and when it has returned.
  fn marked(&self, work: impl FnOnce() + Send + 'static) -> Work {
    let seen = Arc::clone(&self.seen);
    Box::new(move || {
      seen.owner_gone.store(true, Ordering::SeqCst);
      IN_DROP.set(true);
      work();
      IN_DROP.set(false);
      seen.returned.store(true, Ordering::SeqCst);
    })
  }

  /// Waits for the owner, unless it waits for the actor itself, and then for the end of a
  /// system that nothing holds. What does not come shows in the fields that are compared.
  fn settle(&self) {
    let is_held = self.let_go.is_some();
    let waits = is_held && self.scene.home == Home::OwnThread && self.scene.limit == Limit::NeverPasses;
    if waits {
      thread::sleep(dilated(Duration::from_millis(20)));
    } else {
      comes_true(SOON, || self.returned());
    }
    if !is_held {
      comes_true(SOON, || !self.is_kept());
    }
  }

  /// Lets the actor go on from a task of the runtime.
  pub fn let_go(&mut self) {
    let let_go = self.let_go.take().expect("an actor that is held");
    self
      .runtime
      .block_on(self.runtime.spawn(async move { let_go.send(()) }))
      .expect("the task ends")
      .expect("it waits");
    self.settle();
  }

  pub const fn scene(&self) -> Scene {
    self.scene
  }

  pub fn returned(&self) -> bool {
    self.seen.returned.load(Ordering::SeqCst)
  }

  pub fn stopped(&self) -> Stopped {
    *self.seen.stopped.lock().unwrap()
  }

  /// The end of the system, unless its start has failed.
  pub const fn end(&self) -> Option<&TerminationFuture> {
    self.end.as_ref()
  }

  /// Whether the system is still there after its owner has gone.
  pub fn is_kept(&self) -> bool {
    self.seen.owner_gone.load(Ordering::SeqCst) && self.boundary.strong_count() > 0
  }
}

impl Drop for DroppedSystem {
  /// Lets the actor go before the runtime stops, which waits for the workers it runs on.
  fn drop(&mut self) {
    if self.let_go.take().is_some() {
      self.settle();
    }
  }
}
