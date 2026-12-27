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

//! The subject of the scenes and of the replay, and what can be seen of it.
//!
//! A scheduler notes the receive timeout, and a listener the Debug events of the
//! subject. The parent runs on the thread that tells it of a failure, so its
//! decision shows between the other steps.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::mem;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{DebugSettings, LoggingSettings};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::receive_timeout::{NotInfluenceReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, FailureCause, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorIdentity, Identify, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const RECEIVE_TIMEOUT: Duration = Duration::from_secs(60);
const TICK: Duration = Duration::from_secs(1);
/// Ends a scene in which the subject fails for ever.
const MOST_RESTARTS: u32 = 20;
const INLINE_DISPATCHER: &str = "inline";
const HELD_DISPATCHER: &str = "held";

pub(crate) const CANCEL: &str = "cancel the timeout";
pub(crate) const SCHEDULE: &str = "schedule the timeout";
pub(crate) const DECIDE: &str = "the parent decides";

/// The steps of the subject, in order.
#[derive(Default)]
pub(crate) struct Journal(Mutex<Vec<String>>);

impl Journal {
  pub(crate) fn note(&self, step: impl Into<String>) {
    self.0.lock().unwrap().push(step.into());
  }

  fn seen(&self) -> Vec<String> {
    self.0.lock().unwrap().clone()
  }

  pub(crate) fn take(&self) -> Vec<String> {
    mem::take(&mut self.0.lock().unwrap())
  }
}

struct NotedTask {
  journal: Option<Arc<Journal>>,
  cancelled: AtomicBool,
}

impl Cancellable for NotedTask {
  fn cancel(&self) -> bool {
    let first = !self.cancelled.swap(true, Ordering::SeqCst);
    if let Some(journal) = self.journal.as_ref().filter(|_| first) {
      journal.note(CANCEL);
    }
    first
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::SeqCst)
  }
}

/// Notes what happens to the receive timeout, and holds the tick of a timer
/// until the test fires it, even one of a cancelled timer.
#[derive(Default)]
struct NotingScheduler {
  journal: Arc<Journal>,
  tick: Mutex<Option<Arc<dyn SchedulerTask>>>,
}

impl Scheduler for NotingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let journal = (delay == RECEIVE_TIMEOUT).then(|| Arc::clone(&self.journal));
    if let Some(journal) = &journal {
      journal.note(SCHEDULE);
    }
    if delay == TICK {
      *self.tick.lock().unwrap() = Some(task);
    }
    Ok(Arc::new(NotedTask { journal, cancelled: AtomicBool::new(false) }))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("no scene repeats a timer".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("no scene repeats a timer".into()))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

/// Runs a task on the thread that hands it over, and counts those that run.
#[derive(Clone, Default)]
struct InlineExecutor(Arc<AtomicUsize>);

impl InlineExecutor {
  fn rests(&self) -> bool {
    self.0.load(Ordering::SeqCst) == 0
  }
}

impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.fetch_add(1, Ordering::SeqCst);
    task.run();
    self.0.fetch_sub(1, Ordering::SeqCst);
    Ok(())
  }

  fn shutdown(&self) {}
}

/// Runs each task on a thread of its own.
#[derive(Clone)]
struct ThreadPerTask;

impl DispatcherExecutor for ThreadPerTask {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    thread::spawn(|| task.run());
    Ok(())
  }

  fn shutdown(&self) {}
}

/// Keeps each task until the test runs it, on a thread of its own. A mailbox
/// that nobody schedules has no task here, so its messages stay where they are.
#[derive(Clone, Default)]
pub(crate) struct HeldTasks(Arc<Mutex<VecDeque<Runnable>>>);

impl HeldTasks {
  fn run_one(&self) -> bool {
    let task = self.0.lock().unwrap().pop_front();
    task.map(|task| thread::spawn(|| task.run()).join().expect("the task ends")).is_some()
  }
}

impl fmt::Debug for HeldTasks {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{} tasks", self.0.lock().unwrap().len())
  }
}

impl DispatcherExecutor for HeldTasks {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

/// Gives a dispatcher its executor.
struct Shares<E>(E);

impl<E: DispatcherExecutor + Clone + 'static> DispatcherExecutorFactory for Shares<E> {
  fn create(&self, _id: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.0.clone())
  }

  fn create_pinned(&self, _id: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.0.clone())
  }
}

/// What the subject does with its context and the target.
type Does = dyn Fn(&mut ActorContext<'_>, &ActorRef) + Send + Sync;

/// Makes the subject do something. It leaves the receive timeout alone, so it
/// leaves no step.
struct Command(Box<Does>);

impl NotInfluenceReceiveTimeout for Command {}

/// An ordinary message that leaves the receive timeout alone.
pub(crate) struct Quiet;

impl NotInfluenceReceiveTimeout for Quiet {}

/// What the test asks of the subject.
#[derive(Default)]
pub(crate) struct Orders {
  /// The next message that `receive` gets is stashed.
  pub(crate) stashes: AtomicBool,
  /// `receive` fails on the next message it gets.
  pub(crate) fails: AtomicBool,
  /// `pre_restart` sends the message again, from its sender.
  pub(crate) resends: AtomicBool,
  /// The last `Terminated` that `receive` got.
  terminated: Mutex<Option<Message>>,
  /// The commands that the subject has not run yet.
  commands: AtomicUsize,
}

#[derive(Clone)]
struct Subject {
  journal: Arc<Journal>,
  orders: Arc<Orders>,
  target: ActorRef,
}

/// The text of a message, or the name of its type for one that has no text.
fn name_of(message: &Message) -> String {
  message.display_text().rsplit("::").next().unwrap().to_string()
}

impl Actor for Subject {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(RECEIVE_TIMEOUT));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      (command.0)(context, &self.target);
      self.orders.commands.fetch_sub(1, Ordering::SeqCst);
      return Ok(());
    }
    self.journal.note(format!("receive {} from {}", name_of(&message), context.sender()));
    if self.orders.stashes.swap(false, Ordering::SeqCst) {
      context.stash()?;
    }
    if message.is::<Terminated>() {
      *self.orders.terminated.lock().unwrap() = Some(message);
    }
    if self.orders.fails.swap(false, Ordering::SeqCst) {
      return Err(ActorError::message("asked to fail"));
    }
    Ok(())
  }

  /// Returns the stash first, as `UnrestrictedStash.preRestart` does (`Stash.scala:88-91`).
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.unstash_all();
    let message = message.expect("a message failed");
    self.journal.note(format!("pre_restart {} from {}", name_of(message), context.sender()));
    if self.orders.resends.load(Ordering::SeqCst) {
      context.self_ref().tell(message.clone(), context.sender());
    }
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(RECEIVE_TIMEOUT));
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.journal.note("post_stop");
    Ok(())
  }
}

/// Makes the subject, and stops or restarts it when it fails.
struct Parent {
  subject: Subject,
  dispatcher: &'static str,
  on_failure: Directive,
  made: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let subject = self.subject.clone();
    let subject = Props::new(move || subject.clone()).with_dispatcher(self.dispatcher);
    let made = context.actor_of(subject, "subject").expect("the subject starts");
    *self.made.lock().unwrap() = Some(made);
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let journal = Arc::clone(&self.subject.journal);
    let on_failure = self.on_failure;
    SupervisorStrategy::one_for_one(MOST_RESTARTS).with_decider(move |_child, _failure| {
      journal.note(DECIDE);
      on_failure
    })
  }
}

struct Target;

impl Actor for Target {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// How the actors of a system run, but for the parent.
#[derive(Debug)]
pub(crate) enum Drive {
  ByHand,
  OnThreads,
  /// On threads, and the subject only when the test runs one of its tasks.
  Held(HeldTasks),
}

impl Drive {
  /// Runs one message that waits for the test, and returns whether one did.
  fn run_one(&self, system: &mut ActorSystem) -> bool {
    match self {
      | Self::ByHand => system.run_one(),
      | Self::OnThreads => false,
      | Self::Held(tasks) => tasks.run_one(),
    }
  }

  /// Runs all that waits for the test.
  fn run_all(&self, system: &mut ActorSystem) {
    match self {
      | Self::ByHand => system.run_until_idle(),
      | Self::OnThreads => {},
      | Self::Held(tasks) => while tasks.run_one() {},
    }
  }

  /// Runs what waits for the test until `done`, and gives the threads the time
  /// to get there.
  fn run_until(&self, system: &mut ActorSystem, done: impl Fn(&ActorSystem) -> bool) {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    loop {
      self.run_all(system);
      if done(system) || Instant::now() >= deadline {
        return;
      }
      thread::yield_now();
    }
  }
}

pub(crate) struct Scene {
  drive: Drive,
  system: ActorSystem,
  scheduler: Arc<NotingScheduler>,
  pub(crate) orders: Arc<Orders>,
  target: ActorRef,
  subject: ActorRef,
  asker: ActorRef,
}

impl Scene {
  pub(crate) fn start(drive: Drive, on_failure: Directive) -> Self {
    let scheduler = Arc::new(NotingScheduler::default());
    let journal = Arc::clone(&scheduler.journal);
    let inline = InlineExecutor::default();
    let mut system = system_of(&drive, &inline, &scheduler);
    system.register_not_influence_receive_timeout::<Command>();
    system.register_not_influence_receive_timeout::<Quiet>();
    let target = system.actor_of(Props::new(|| Target));
    let orders = Arc::new(Orders::default());
    let subject = Subject { journal: Arc::clone(&journal), orders: Arc::clone(&orders), target: target.clone() };
    let dispatcher = if matches!(drive, Drive::Held(_)) { HELD_DISPATCHER } else { DEFAULT_DISPATCHER_ID };
    let made = Arc::new(Mutex::new(None));
    let parent = Props::new({
      let made = Arc::clone(&made);
      move || Parent { subject: subject.clone(), dispatcher, on_failure, made: Arc::clone(&made) }
    });
    system.actor_of(parent.with_dispatcher(INLINE_DISPATCHER));
    // A parent that still runs on another thread would decide on a failure there,
    // and not between the steps of the subject.
    let rests = || made.lock().unwrap().is_some() && inline.rests();
    drive.run_until(&mut system, |_| rests() && journal.seen() == [SCHEDULE]);
    let subject: ActorRef = made.lock().unwrap().clone().expect("the parent made the subject");
    listen(&mut system, &journal, subject.path().to_string());
    let asker = system.function_ref("asker", {
      let journal = Arc::clone(&journal);
      move |_: Option<&ActorRef>, message: Message| {
        assert!(message.is::<ActorIdentity>());
        journal.note("answer the asker");
      }
    });
    journal.take();
    Self { drive, system, scheduler, orders, target, subject, asker }
  }

  pub(crate) fn tell<M: Any + Send + Sync>(&self, message: M) {
    self.subject.tell(message, self.asker.clone());
  }

  pub(crate) fn command(&self, does: impl Fn(&mut ActorContext<'_>, &ActorRef) + Send + Sync + 'static) {
    self.orders.commands.fetch_add(1, Ordering::SeqCst);
    self.tell(Command(Box::new(does)));
  }

  pub(crate) fn stop_target(&self) {
    self.target.tell(PoisonPill, self.system.dead_letters());
  }

  /// The subject starts a timer that brings it `message`.
  pub(crate) fn start_timer(&mut self, message: Message) {
    self.command(move |context, _| {
      context.timers().start_single_timer("tick", message.clone(), TICK).expect("the scheduler takes the timer")
    });
    let scheduler = Arc::clone(&self.scheduler);
    self.drive.run_until(&mut self.system, |_| scheduler.tick.lock().unwrap().is_some());
  }

  pub(crate) fn fire_tick(&self) {
    let tick = self.scheduler.tick.lock().unwrap().take().expect("a timer was started");
    tick.run();
  }

  /// Has the subject watch the target until it stops, and gives the
  /// `Terminated` that it received.
  pub(crate) fn terminated(&mut self) -> Message {
    self.command(|context, target| {
      context.watch(target).expect("a first watch is accepted");
    });
    self.stop_target();
    self.expect(&[CANCEL, "log Terminated(target),target", "receive Terminated from target", SCHEDULE]);
    self.orders.terminated.lock().unwrap().take().expect("the subject received a Terminated")
  }

  /// Runs the system until the subject shows `steps`, and forgets them.
  #[track_caller]
  pub(crate) fn expect(&mut self, steps: &[&str]) {
    let named = self.named();
    let journal = Arc::clone(&self.scheduler.journal);
    let seen = || journal.seen().into_iter().map(&named).collect::<Vec<_>>();
    self.drive.run_until(&mut self.system, |_| seen() == steps);
    assert_eq!(seen(), steps, "{:?}", self.drive);
    journal.take();
  }

  /// Runs all that waits for the test, and gives the steps it showed.
  pub(crate) fn run(&mut self) -> Vec<String> {
    self.drive.run_all(&mut self.system);
    self.take_steps()
  }

  /// Runs the messages up to the last command, and gives the steps they showed.
  pub(crate) fn run_commands(&mut self) -> Vec<String> {
    let mut steps = Vec::new();
    while self.orders.commands.load(Ordering::SeqCst) > 0 {
      steps.extend(self.run_one());
    }
    steps
  }

  /// Runs one message, and gives the steps it showed.
  pub(crate) fn run_one(&mut self) -> Vec<String> {
    assert!(self.drive.run_one(&mut self.system), "no message waits");
    self.take_steps()
  }

  fn take_steps(&self) -> Vec<String> {
    self.scheduler.journal.take().into_iter().map(self.named()).collect()
  }

  /// Gives a step the names of the scene in the place of its references.
  fn named(&self) -> impl Fn(String) -> String {
    let names = [
      (self.subject.to_string(), "self"),
      (self.target.to_string(), "target"),
      (self.asker.to_string(), "asker"),
      (self.system.dead_letters().to_string(), "dead letters"),
    ];
    move |step| names.iter().fold(step, |step, (reference, name)| step.replace(reference, name))
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.drive.run_until(&mut self.system, ActorSystem::is_terminated);
  }
}

/// Settings for a system that prints no log, and whose own actors get no
/// message, so only the subject and the target have messages to run by hand.
pub(crate) fn quiet_setup() -> ActorSystemSetup {
  ActorSystemSetup::empty()
    .and(DebugSettings::defaults().with_autoreceive(true))
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
}

fn system_of(drive: &Drive, inline: &InlineExecutor, scheduler: &Arc<NotingScheduler>) -> ActorSystem {
  let inline = Arc::new(Shares(inline.clone()));
  let dispatchers = Dispatchers::with_defaults().with_executor(INLINE_DISPATCHER, inline, Throughput::new(1));
  let dispatchers = match drive {
    | Drive::ByHand => dispatchers,
    | Drive::OnThreads => {
      let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
      dispatchers.with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5))
    },
    | Drive::Held(tasks) => dispatchers
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(Shares(ThreadPerTask)), Throughput::new(5))
      .with_executor(HELD_DISPATCHER, Arc::new(Shares(tasks.clone())), Throughput::new(1)),
  };
  let scheduler = Arc::clone(scheduler);
  let setup = quiet_setup()
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&scheduler) as Arc<dyn Scheduler>))
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("autoReceive", Arc::new(ChannelBoundary::new()), setup)
}

/// Notes the messages that the actor at the path `source` logs as
/// auto-received, and the answers that go to dead letters.
pub(crate) fn listen(system: &mut ActorSystem, journal: &Arc<Journal>, source: String) {
  let journal = Arc::clone(journal);
  let listener = system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Debug>().filter(|event| event.log_source() == source) {
      let text = event.message().unwrap_or_default();
      let envelope = text.strip_prefix("received AutoReceiveMessage Envelope(").and_then(|rest| rest.strip_suffix(')'));
      if let Some(envelope) = envelope {
        journal.note(format!("log {envelope}"));
      }
    } else if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<ActorIdentity>()) {
      journal.note("answer the dead letters");
    }
  });
  for class in [EventClass::of::<Debug>(), EventClass::of::<DeadLetter>()] {
    assert!(system.event_stream().subscribe(Some(listener.clone()), class));
  }
}

pub(crate) fn identify() -> Identify {
  Identify::new(7_i32)
}
