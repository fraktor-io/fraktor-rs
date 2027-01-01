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

//! Actors that fail with a value of the user, under each answer of a supervisor (#4013).

use std::any::Any;
use std::error::Error as StdError;
use std::fmt;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  Error, EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

/// Where the actor that fails lives, and what its supervisor answers.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Scene {
  /// A top-level actor, which the guardian restarts.
  TopLevel,
  /// The same, whose `post_restart` fails as well. The guardian stops it.
  RestartFails,
  /// A child that its parent resumes.
  Resumed,
  /// A child that its parent restarts.
  Restarted,
  /// A child that its parent stops.
  Stopped,
  /// A child whose parent escalates, and is restarted by the guardian.
  Escalated,
}

impl Scene {
  pub(crate) const ALL: [Self; 6] =
    [Self::TopLevel, Self::RestartFails, Self::Resumed, Self::Restarted, Self::Stopped, Self::Escalated];

  /// What the parent of the worker decides, if the worker has a parent of its own.
  const fn decision(self) -> Option<Directive> {
    match self {
      | Self::TopLevel | Self::RestartFails => None,
      | Self::Resumed => Some(Directive::Resume),
      | Self::Restarted => Some(Directive::Restart),
      | Self::Stopped => Some(Directive::Stop),
      | Self::Escalated => Some(Directive::Escalate),
    }
  }
}

/// How the actor fails.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Raise {
  /// It panics with the value.
  Thrown,
  /// It returns the value as its error.
  Returned,
}

/// Which part of the log panics, at every event.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Handler {
  Quiet,
  Subscriber,
  Sink,
}

/// A failure, and what goes wrong beside it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Case {
  pub(crate) scene: Scene,
  pub(crate) raise: Raise,
  pub(crate) handler: Handler,
  pub(crate) drop_panics: bool,
}

impl Case {
  pub(crate) fn all() -> Vec<Self> {
    let handlers = [Handler::Quiet, Handler::Subscriber, Handler::Sink];
    let of_scene = |scene| {
      [Raise::Thrown, Raise::Returned].into_iter().flat_map(move |raise| {
        handlers
          .into_iter()
          .flat_map(move |handler| [false, true].map(|drop_panics| Self { scene, raise, handler, drop_panics }))
      })
    };
    Scene::ALL.into_iter().flat_map(of_scene).collect()
  }
}

/// What has become of the system.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum End {
  Running,
  Terminated,
  /// A panic has left the run of the system.
  Unwound,
  /// The process has left, as it does for a fatal error.
  Exited,
  /// The process was aborted.
  Aborted,
}

/// What a supervised failure has shown.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Shown {
  /// How often the failing actor was made.
  pub(crate) starts: usize,
  /// How often its `post_stop` has run.
  pub(crate) stops: usize,
  /// How many events the subscriber has received.
  pub(crate) received: usize,
  /// How many events the sink has received.
  pub(crate) sunk: usize,
  /// How many failures are gone.
  pub(crate) dropped: usize,
  /// Whether the failing actor still handles a message.
  pub(crate) worker_goes_on: bool,
  /// Whether every other actor does: another top-level actor, and the parent of the failing one.
  pub(crate) others_go_on: bool,
  pub(crate) system: End,
}

impl Shown {
  pub(crate) const NOTHING: Self = Self {
    starts: 0,
    stops: 0,
    received: 0,
    sunk: 0,
    dropped: 0,
    worker_goes_on: false,
    others_go_on: false,
    system: End::Running,
  };

  pub(crate) fn parse(line: &str) -> Self {
    let words: Vec<_> = line.split_whitespace().collect();
    let [starts, stops, received, sunk, dropped, worker, others, system] = words[..] else {
      panic!("not a result: {line}");
    };
    let count = |word: &str| word.parse().expect("a count");
    let ends = [End::Running, End::Terminated, End::Unwound];
    Self {
      starts: count(starts),
      stops: count(stops),
      received: count(received),
      sunk: count(sunk),
      dropped: count(dropped),
      worker_goes_on: worker.parse().expect("yes or no"),
      others_go_on: others.parse().expect("yes or no"),
      system: ends.into_iter().find(|end| format!("{end:?}") == system).expect("an end"),
    }
  }
}

/// The line in which a child process tells its parent what [`Shown::parse`] reads.
impl fmt::Display for Shown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { starts, stops, received, sunk, dropped, worker_goes_on, others_go_on, system } = self;
    write!(f, "{starts} {stops} {received} {sunk} {dropped} {worker_goes_on} {others_go_on} {system:?}")
  }
}

/// What the actors, the log and the drops have told, and the log itself.
struct Journal {
  case: Case,
  shown: Mutex<Shown>,
  worker: Mutex<Option<ActorRef>>,
  /// How many of the other actors have handled a message.
  others: AtomicUsize,
}

impl Journal {
  fn new(case: Case) -> Arc<Self> {
    let shown = Mutex::new(Shown::NOTHING);
    Arc::new(Self { case, shown, worker: Mutex::default(), others: AtomicUsize::new(0) })
  }

  fn note(&self, change: impl FnOnce(&mut Shown)) {
    change(&mut self.shown.lock().expect("no panic holds the notes"));
  }

  fn shown(&self) -> Shown {
    *self.shown.lock().expect("no panic holds the notes")
  }

  fn panic_as(&self, handler: Handler) {
    assert!(self.case.handler != handler, "expected panic of a log handler");
  }

  fn fail(self: &Arc<Self>) -> Result<(), ActorError> {
    let fault = Fault(Arc::clone(self));
    match self.case.raise {
      | Raise::Thrown => panic_any(fault),
      | Raise::Returned => Err(fault.into()),
    }
  }
}

impl EventSink for Journal {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() <= LogLevel::Warning {
      self.note(|shown| shown.sunk += 1);
      self.panic_as(Handler::Sink);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The failure of the user.
struct Fault(Arc<Journal>);

impl Drop for Fault {
  fn drop(&mut self) {
    self.0.note(|shown| shown.dropped += 1);
    assert!(!self.0.case.drop_panics, "expected panic of the drop of a failure");
  }
}

impl StdError for Fault {}

impl fmt::Debug for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the failure of a user")
  }
}

impl fmt::Display for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

enum Order {
  Fail,
  Ping,
}

/// The actor that fails.
struct Worker(Arc<Journal>);

impl Worker {
  fn props(journal: &Arc<Journal>) -> Props {
    let journal = Arc::clone(journal);
    Props::new(move || {
      journal.note(|shown| shown.starts += 1);
      Self(Arc::clone(&journal))
    })
  }
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref() {
      | Some(Order::Fail) => self.0.fail(),
      | _ => {
        self.0.note(|shown| shown.worker_goes_on = true);
        Ok(())
      },
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    if self.0.case.scene == Scene::RestartFails {
      self.0.fail()
    } else {
      Ok(())
    }
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.note(|shown| shown.stops += 1);
    Ok(())
  }
}

/// The parent of a worker.
struct Boss {
  journal: Arc<Journal>,
  decision: Directive,
}

impl Actor for Boss {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let worker = context.actor_of(Worker::props(&self.journal), "worker")?;
    self.journal.worker.lock().expect("no panic holds the worker").replace(worker);
    Ok(())
  }

  /// The cell keeps the `Failed` of its child until the actor handles a message.
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.journal.others.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let decision = self.decision;
    SupervisorStrategy::one_for_one(1).with_decider(move |_, _| decision)
  }
}

/// Another top-level actor.
struct Bystander(Arc<Journal>);

impl Actor for Bystander {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.others.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Runs what waits in `system`, and notes a panic that leaves it.
fn run(system: &mut ActorSystem, journal: &Journal) {
  let outcome = catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
  if outcome.is_err() {
    journal.note(|shown| shown.system = End::Unwound);
  }
}

/// A system whose log is the one of `journal`.
fn system_with_log(journal: &Arc<Journal>, setup: ActorSystemSetup) -> ActorSystem {
  let loggers = LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]);
  let setup = setup.with_setup(loggers);
  let mut system = ActorSystem::with_setup("SupervisedFailure", Arc::new(ChannelBoundary::new()), setup);
  system.set_event_sink(Arc::clone(journal) as Arc<dyn EventSink>);
  let heard = Arc::clone(journal);
  let subscriber = system.function_ref("subscriber", move |_: Option<&ActorRef>, _: Message| {
    heard.note(|shown| shown.received += 1);
    heard.panic_as(Handler::Subscriber);
  });
  for class in [EventClass::of::<Error>(), EventClass::of::<Warning>()] {
    assert!(system.event_stream().subscribe(Some(subscriber.clone()), class), "it is a new subscription");
  }
  system
}

/// Starts the actors of `case`, lets one of them fail, and then sends a message to each. It tells what
/// has been seen behind each of these steps. The logger keeps no event, so the supervision is the
/// last one that holds the failure.
pub(crate) fn supervise(case: Case, setup: ActorSystemSetup, tell: impl Fn(Shown)) {
  let journal = Journal::new(case);
  let mut system = system_with_log(&journal, setup);
  let others = Arc::clone(&journal);
  let mut others = vec![system.actor_of(Props::new(move || Bystander(Arc::clone(&others))))];
  match case.scene.decision() {
    | Some(decision) => {
      let journal = Arc::clone(&journal);
      others.push(system.actor_of(Props::new(move || Boss { journal: Arc::clone(&journal), decision })));
    },
    | None => {
      let worker = system.actor_of(Worker::props(&journal));
      journal.worker.lock().expect("no panic holds the worker").replace(worker);
    },
  }
  run(&mut system, &journal);
  tell(journal.shown());

  let worker = || journal.worker.lock().expect("no panic holds the worker").clone().expect("the worker has started");
  worker().tell(Order::Fail, worker().no_sender());
  run(&mut system, &journal);
  tell(journal.shown());

  worker().tell(Order::Ping, worker().no_sender());
  others.iter().for_each(|other| other.tell(Order::Ping, other.no_sender()));
  run(&mut system, &journal);
  journal.note(|shown| {
    shown.others_go_on = journal.others.load(Ordering::SeqCst) == others.len();
    if system.is_terminated() {
      shown.system = End::Terminated;
    }
  });
  tell(journal.shown());
}

/// Lets a top-level actor fail on a pool of threads, where the guardian and the actor let go of the
/// failure at the same time. It waits for at most `limit` until the actor goes on and the log has heard
/// of the failure, and of the panic of its drop too, which comes behind the drop itself.
pub(crate) fn supervise_on_threads(case: Case, limit: Duration) -> Shown {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let journal = Journal::new(case);
  let mut system = system_with_log(&journal, setup);
  let worker = system.actor_of(Worker::props(&journal));
  worker.tell(Order::Fail, worker.no_sender());
  worker.tell(Order::Ping, worker.no_sender());

  let events = if case.drop_panics { 2 } else { 1 };
  let is_over =
    |shown: Shown| shown.worker_goes_on && shown.dropped > 0 && shown.received >= events && shown.sunk >= events;
  let deadline = Instant::now() + limit;
  while Instant::now() < deadline && !is_over(journal.shown()) {
    thread::yield_now();
  }
  let shown = journal.shown();
  drop(system.terminate_and_run());
  shown
}
