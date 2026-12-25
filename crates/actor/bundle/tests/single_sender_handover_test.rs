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

//! How often one sender wakes the actor it sends to (#101).
//!
//! Not a port of a Pekko case and not counted in the ledger. Run it with
//! `--nocapture` for the counts.
//!
//! The actor runs on the one thread of a real `ForkJoinExecutor`, as in the
//! scene "Single Sender" of `benchmarks/actor-compare`. How the runs fall depends
//! on the two threads, so the free scene has bounds for what must hold and prints
//! the rest. The scene with a backlog has one possible outcome.

use std::cell::Cell;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// The throughput of Pekko's default dispatcher (`reference.conf:622`).
const THROUGHPUT: usize = 5;
const MESSAGES: usize = 10_000;
const ROUNDS: usize = 5;
/// The runs that may fall into a scene and are not for its messages: `/user`, which
/// has just created the actor, runs on the same dispatcher, and a run may come
/// for a message that the run before has taken along.
const OTHER_RUNS: usize = 5;
const LIMIT: Duration = Duration::from_secs(30);

thread_local! {
  static IS_SENDER: Cell<bool> = const { Cell::new(false) };
}

/// What the executor was asked for.
#[derive(Default)]
struct Observed {
  /// Runs that a sender handed over, because the actor was idle.
  by_senders: AtomicUsize,
  /// Runs that the worker handed over, because messages were left.
  by_worker: AtomicUsize,
  /// Runs that came while the worker slept or had not started, so that the
  /// executor had to wake it. The worker may fall asleep between the look and
  /// the hand-over, so there may be a few more.
  to_sleeper: AtomicUsize,
}

impl Observed {
  fn totals(&self) -> Regime {
    let [by_senders, by_worker, to_sleeper] =
      [&self.by_senders, &self.by_worker, &self.to_sleeper].map(|count| count.load(Ordering::SeqCst));
    Regime { by_senders, by_worker, to_sleeper }
  }
}

/// How the runs for a batch of messages came about.
struct Regime {
  by_senders: usize,
  by_worker: usize,
  to_sleeper: usize,
}

impl Regime {
  const fn runs(&self) -> usize {
    self.by_senders + self.by_worker
  }
}

impl fmt::Display for Regime {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { by_senders, by_worker, to_sleeper } = self;
    let runs = self.runs();
    write!(formatter, "runs={runs} idle_handovers={by_senders} re_handovers={by_worker} wakes_of_sleeper={to_sleeper}")
  }
}

/// Counts what goes to a real executor and changes none of it.
struct ObservedExecutor {
  executor: Box<dyn DispatcherExecutor>,
  observed: Arc<Observed>,
}

impl DispatcherExecutor for ObservedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    let origin = if IS_SENDER.get() { &self.observed.by_senders } else { &self.observed.by_worker };
    origin.fetch_add(1, Ordering::SeqCst);
    if !self.executor.is_at_full_throttle() {
      self.observed.to_sleeper.fetch_add(1, Ordering::SeqCst);
    }
    self.executor.execute(task)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.executor.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

struct ObservedFactory(Arc<Observed>);

impl DispatcherExecutorFactory for ObservedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let executor = ForkJoinExecutorFactory::new(NonZeroUsize::MIN).create(name);
    Box::new(ObservedExecutor { executor, observed: Arc::clone(&self.0) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Keeps the worker in a run until the test lets go of the other end of
/// `released`, also when the test fails.
struct Hold {
  reached: mpsc::Sender<()>,
  released: Mutex<mpsc::Receiver<()>>,
}

/// Says so each time it has handled `MESSAGES` messages.
struct Counter {
  handled: usize,
  complete: mpsc::Sender<()>,
}

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(hold) = message.downcast_ref::<Hold>() {
      hold.reached.send(()).map_err(|_| ActorError::message("the test has ended"))?;
      // Nobody sends here, so this is over once the test has dropped its end.
      hold.released.lock().unwrap().recv().unwrap_or_default();
      return Ok(());
    }
    self.handled += 1;
    if self.handled.is_multiple_of(MESSAGES) {
      self.complete.send(()).map_err(|_| ActorError::message("the test has ended"))?;
    }
    Ok(())
  }
}

/// Prints one line of the table that #101 collects.
#[expect(clippy::print_stdout, reason = "#101 reads the counts of a run with --nocapture")]
fn report(name: &str, regime: &Regime) {
  println!("COUNT {name}: {MESSAGES} messages: {regime}");
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(LIMIT)
}

struct Scene {
  system: ActorSystem,
  counter: ActorRef,
  completed: mpsc::Receiver<()>,
  observed: Arc<Observed>,
}

impl Scene {
  fn new(name: &str) -> Self {
    let observed = Arc::new(Observed::default());
    let dispatchers = Dispatchers::with_defaults().with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(ObservedFactory(Arc::clone(&observed))),
      Throughput::new(THROUGHPUT.try_into().expect("a small throughput")),
    );
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let (complete, completed) = mpsc::channel();
    let counter = system.actor_of(Props::new(move || Counter { handled: 0, complete: complete.clone() }));
    let scene = Self { system, counter, completed, observed };
    // A system starts an actor on other threads. The actor has started once it
    // is held.
    drop(scene.hold());
    scene
  }

  /// Returns once the actor is in a run that lasts until the caller drops what
  /// it gets.
  fn hold(&self) -> mpsc::Sender<()> {
    let (reached, held) = mpsc::channel();
    let (release, released) = mpsc::channel();
    self.counter.tell(Hold { reached, released: Mutex::new(released) }, self.system.dead_letters());
    held.recv_timeout(limit()).expect("the actor reaches the message that holds it");
    release
  }

  /// Returns how the runs for `MESSAGES` messages from `send` came about.
  ///
  /// Every run is handed over before its last message is handled, so none is
  /// missing once the actor has handled them all. The first messages may still
  /// find the run before them, which then takes them along.
  fn observe(&self, send: impl FnOnce()) -> Regime {
    let before = self.observed.totals();
    send();
    self.completed.recv_timeout(limit()).expect("the actor handles every message");
    let after = self.observed.totals();
    Regime {
      by_senders: after.by_senders - before.by_senders,
      by_worker: after.by_worker - before.by_worker,
      to_sleeper: after.to_sleeper - before.to_sleeper,
    }
  }

  /// Returns what sends `messages` messages from the thread that calls it.
  fn sender(&self, messages: usize) -> impl FnOnce() + Send + 'static {
    let (counter, dead_letters) = (self.counter.clone(), self.system.dead_letters());
    move || {
      IS_SENDER.set(true);
      for _ in 0..messages {
        counter.tell((), dead_letters.clone());
      }
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    drop(self.system.terminate());
  }
}

fn observe_senders(name: &str, senders: usize) {
  let scene = Scene::new(name);
  for round in 1..=ROUNDS {
    let regime = scene.observe(|| {
      thread::scope(|scope| {
        (0..senders).for_each(|_| drop(scope.spawn(scene.sender(MESSAGES / senders))));
      });
    });
    report(&format!("{name}, round {round}"), &regime);
    let runs = regime.runs();
    assert!(runs + 1 >= MESSAGES / THROUGHPUT, "a run handles at most {THROUGHPUT} messages: {regime}");
    assert!(regime.by_senders <= MESSAGES, "a message hands one run over at most: {regime}");
    assert!(runs <= MESSAGES + OTHER_RUNS, "a run handles at least one message: {regime}");
    assert!(regime.to_sleeper <= runs, "a run wakes the worker once at most: {regime}");
  }
}

#[test]
fn a_run_is_handed_over_for_a_message_at_most() {
  observe_senders("one_sender", 1);
  observe_senders("four_senders", 4);
}

/// An actor with a backlog never becomes idle, so its sender wakes nobody.
#[test]
fn a_backlog_needs_one_wake_and_one_run_for_each_five_messages() {
  let scene = Scene::new("backlog");
  let regime = scene.observe(|| {
    IS_SENDER.set(true);
    let release = scene.hold();
    scene.sender(MESSAGES)();
    drop(release);
  });
  report("backlog", &regime);
  assert!(regime.by_senders <= 1, "{regime}");
  assert!(regime.to_sleeper <= OTHER_RUNS, "{regime}");
  let expected = MESSAGES / THROUGHPUT;
  assert!((expected - 1..=expected + OTHER_RUNS).contains(&regime.runs()), "{regime}");
}
