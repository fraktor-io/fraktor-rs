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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A system in which one thing fails that somebody has to report, while the log handler panics
//! at that report (#3991).
//!
//! The dispatchers run each task where they get it, so everything happens on the thread of the
//! test, or they hand it to threads of their own ([`Host`]). The system does not end the process
//! on a fatal error.

use std::any::{Any, TypeId};
use std::error::Error as StdError;
use std::fmt;
use std::mem;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{
  configuration::FatalErrorSettings, ActorSystem, WeakActorSystem,
};
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics,
};
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message, MessageEnvelope};
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::serialization::SerializationSettings;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

use super::failing_platform::{wait_until, CountedPools, Host, OpenTasks, Platform};

/// The mailbox whose queue throws.
const REFUSING: &str = "refusing";
/// The dispatcher whose executor throws or refuses.
const FLAKY: &str = "flaky";
const FAILED_SEND: &str = "swallowing exception during message send";
const UNCAUGHT: &str = "Uncaught error from thread";
const EMERGENCY: &str = "emergency stop: exception in failure handling for";
const LEFT_BEHIND: &str = "error while enqueuing";
/// What an actor with a short receive timeout waits for its next message.
const SOON: Duration = Duration::from_millis(20);
/// A receive timeout that no test reaches.
const NEVER: Duration = Duration::from_secs(3600);

/// What fails, and who reports it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Source {
  /// The queue of the receiver throws at a message from outside.
  OutsideSend,
  /// The executor refuses the run of the receiver twice.
  RefusedSend,
  /// The message cannot be written and read back.
  FailedCheck,
  /// The queue of the receiver throws at the message of the actor.
  ActorSend,
  /// The queue of the actor throws at the `Terminated` that the actor sends itself.
  OwnNotice,
  /// The same on a platform that keeps nothing of what it catches.
  UnkeptNotice,
  /// The actor fails, and the executor of its parent throws at the `Failed`.
  FailedNotice,
  /// The queue of the actor throws at its `ReceiveTimeout`.
  TimedSend,
  /// The queue of a new actor throws at what the actor was sent before its start.
  HeldSend,
  /// The executor refuses the start of a new actor, whose queue would throw at what it was sent.
  RefusedStart,
  /// The executor takes the start of a new actor and refuses the run for the first of two messages
  /// that the actor was sent before.
  RefusedHandOn,
  /// The queue of a listener throws at the second `Terminate` of an actor that has stopped.
  LeftMessage,
  /// A task of a dispatcher throws, and the executor runs it in the call that hands it over.
  FailedTask,
  /// The queue of a typed actor throws at the message that is made of an event.
  TypedEvent,
  /// A panic leaves the run of the actor outside its `receive`.
  UncaughtError,
}

/// What the log handler does at the report.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Handler {
  Returns,
  Panics,
}

/// What the drop of the thrown value does.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Thrown {
  Quiet,
  PanicsInDrop,
}

/// What came back to whoever caused the failure from outside.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Raised {
  NoPanic,
  ByHandler,
  ByFailure,
}

#[derive(Default)]
struct Counts {
  /// The reports of the failure that the handler got.
  reports: AtomicUsize,
  /// The emergency stops that the handler heard of.
  emergencies: AtomicUsize,
  /// The thrown values that are gone.
  dropped: AtomicUsize,
  starts: AtomicUsize,
  stops: AtomicUsize,
  /// The messages behind the failure that were handled.
  next: AtomicUsize,
  /// The [`Held`] that were handled.
  held: AtomicUsize,
  others: AtomicUsize,
  /// What the guardian of the users failed with. The panic of the handler has no text.
  guardian_failures: Mutex<Vec<Option<String>>>,
  /// The logs of messages that could not go to the dead letters.
  left_behind: Mutex<Vec<String>>,
  /// Whether the handler panics at those logs too.
  panics_at_left_behind: AtomicBool,
}

fn add(count: &AtomicUsize) {
  count.fetch_add(1, Ordering::SeqCst);
}

fn read(count: &AtomicUsize) -> usize {
  count.load(Ordering::SeqCst)
}

/// What the failing code throws.
struct Value {
  counts: Arc<Counts>,
  thrown: Thrown,
}

impl fmt::Debug for Value {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Value")
  }
}

impl fmt::Display for Value {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("the failure (expected)")
  }
}

impl StdError for Value {}

impl Drop for Value {
  fn drop(&mut self) {
    add(&self.counts.dropped);
    assert!(self.thrown == Thrown::Quiet, "the drop of the failure panics (expected)");
  }
}

/// Throws the [`Value`] of one stage.
#[derive(Clone)]
struct Thrower {
  counts: Arc<Counts>,
  thrown: Thrown,
}

impl Thrower {
  fn value(&self) -> Value {
    Value { counts: Arc::clone(&self.counts), thrown: self.thrown }
  }

  fn throw(&self) -> ! {
    panic_any(self.value())
  }
}

/// What the log handler throws.
struct HandlerPanic;

struct LogHandler {
  counts: Arc<Counts>,
  /// The start of the text of the report.
  text: &'static str,
  handler: Handler,
}

impl LogHandler {
  fn handle(&self, event: &dyn LogEvent) {
    // The dispatcher logs a failed task with the text of what it threw, which has none.
    let text = event.message().unwrap_or_default();
    if event.level() != LogLevel::Error {
      return;
    }
    if text.starts_with(EMERGENCY) {
      add(&self.counts.emergencies);
    } else if text.starts_with(LEFT_BEHIND) {
      self.counts.left_behind.lock().expect("no panic holds the logs").push(String::from(text));
      if self.counts.panics_at_left_behind.load(Ordering::SeqCst) {
        panic_any(HandlerPanic);
      }
    } else if text.starts_with(self.text) {
      add(&self.counts.reports);
      if self.handler == Handler::Panics {
        panic_any(HandlerPanic);
      }
    } else if event.log_source().ends_with("/user") {
      let failure = event.message().map(String::from);
      self.counts.guardian_failures.lock().expect("no panic holds the texts").push(failure);
    }
  }
}

impl EventSink for LogHandler {
  fn publish(&self, event: &dyn LogEvent) {
    self.handle(event);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[derive(Clone, Copy, Debug)]
struct Unqueueable;

/// The queue throws as it is asked where the message goes.
#[derive(Clone, Copy, Debug)]
struct Unclassifiable;

/// A message that waits for a start.
#[derive(Clone, Copy, Debug)]
struct Held;

/// A message without a serializer.
#[derive(Clone, Copy, Debug)]
struct Unwritable;

/// Throws when the receive timeout is looked at.
struct Timeless(Thrower);

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.0.throw()
  }
}

/// A queue that throws at an [`Unqueueable`], a `Terminated`, a `ReceiveTimeout` and a dead letter.
struct Refusing {
  queue: PriorityQueue,
  thrower: Thrower,
}

const TAKEN: MessagePriority = MessagePriority::new(0);
const REFUSED: MessagePriority = MessagePriority::new(1);

fn rank(message: &Message, thrower: &Thrower) -> MessagePriority {
  if message.is::<Unclassifiable>() {
    thrower.throw();
  }
  let is_refused = message.is::<Unqueueable>()
    || message.is::<Terminated>()
    || message.is::<ReceiveTimeout>()
    || message.is::<SuppressedDeadLetter>();
  if is_refused {
    REFUSED
  } else {
    TAKEN
  }
}

impl MessageQueue for Refusing {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if envelope.priority() == REFUSED {
      self.thrower.throw();
    }
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

struct Factory(Thrower);

impl MessageQueueFactory for Factory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let thrower = self.0.clone();
    let queue = PriorityQueue::new(move |message| rank(message, &thrower), true, locks);
    Arc::new(Refusing { queue, thrower: self.0.clone() })
  }
}

/// What the executor does with the next task.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
  Runs,
  /// It runs the task to its end before anything else, and refuses the next two.
  RunsOnce,
  /// It refuses the task once more.
  Refuses(usize),
  Throws,
  /// It keeps the task until it is told to run.
  Keeps,
}

/// An executor that runs each task where it gets it or on a thread of its pool, unless it is told to
/// fail.
#[derive(Clone)]
struct Flaky {
  mode: Arc<Mutex<Mode>>,
  kept: Arc<Mutex<Vec<Runnable>>>,
  /// It ends with the last executor that hands it tasks.
  pool: Option<Arc<dyn DispatcherExecutor>>,
  thrower: Thrower,
}

impl Flaky {
  fn new(thrower: &Thrower, name: &str, pools: Option<&CountedPools>) -> Self {
    let pool = pools.map(|pools| Arc::from(pools.create(name)));
    Self { mode: Arc::new(Mutex::new(Mode::Runs)), kept: Arc::default(), pool, thrower: thrower.clone() }
  }

  fn run(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    match &self.pool {
      | Some(pool) => return pool.execute(task),
      | None => task.run(),
    }
    Ok(())
  }

  fn run_to_end(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let (ended, end) = mpsc::channel::<()>();
    self.run(Runnable::new(move || {
      let _ended = ended;
      task.run();
    }))?;
    // The sender goes with the task.
    assert!(end.recv().is_err(), "nobody sends anything");
    Ok(())
  }

  fn set(&self, mode: Mode) {
    *self.mode.lock().expect("no panic holds the mode") = mode;
  }

  /// Runs what it has kept, and each task from now on.
  fn run_kept(&self) {
    self.set(Mode::Runs);
    let kept = mem::take(&mut *self.kept.lock().expect("no panic holds the tasks"));
    kept.into_iter().for_each(|task| self.run(task).expect("the pool takes a task"));
  }

  fn mode(&self) -> Mode {
    *self.mode.lock().expect("no panic holds the mode")
  }
}

impl DispatcherExecutor for Flaky {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    match self.mode() {
      | Mode::Runs => return self.run(task),
      | Mode::RunsOnce => {
        self.run_to_end(task)?;
        self.set(Mode::Refuses(1));
      },
      | Mode::Throws => self.thrower.throw(),
      | Mode::Keeps => self.kept.lock().expect("no panic holds the tasks").push(task),
      | Mode::Refuses(left) => {
        self.set(if left == 0 { Mode::Runs } else { Mode::Refuses(left - 1) });
        let refusal = RejectedExecution::new(task);
        // The second refusal is the one that the send throws.
        let refusal = if left == 0 { refusal.with_cause(Box::new(self.thrower.value())) } else { refusal };
        return Err(refusal.into());
      },
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Flaky {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

enum Order {
  SendTo(ActorRef),
  Watch(ActorRef),
  TimeOut(Duration),
  Fail,
}

/// Counts its starts, its stops, and the texts that it handles.
#[derive(Clone)]
struct Subject {
  counts: Arc<Counts>,
  /// Whether it sends its parent two messages as it starts.
  greets_parent: bool,
}

impl Subject {
  fn new(counts: &Arc<Counts>) -> Self {
    Self { counts: Arc::clone(counts), greets_parent: false }
  }

  fn props(self) -> Props {
    Props::new(move || self.clone())
  }
}

impl Actor for Subject {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    add(&self.counts.starts);
    if self.greets_parent {
      let parent = context.parent();
      (0..2).for_each(|_| parent.tell(Held, parent.no_sender()));
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    add(&self.counts.stops);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::SendTo(target)) => target.tell(Unqueueable, context.self_ref()),
      | Some(Order::Watch(watched)) => {
        context.watch(watched)?;
      },
      | Some(Order::TimeOut(after)) => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(*after)),
      | Some(Order::Fail) => panic!("the actor fails (expected)"),
      | None if message.is::<Held>() => add(&self.counts.held),
      | None if message.is::<String>() => {
        context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
        add(&self.counts.next);
      },
      | None => {},
    }
    Ok(())
  }
}

/// The parent of the [`Subject`], which it hands out.
struct Parent {
  child: Props,
  slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.child.clone(), "subject")?;
    *self.slot.lock().expect("no panic holds the slot") = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Makes a pool when it gets a message.
struct PoolMaker(Props);

impl Actor for PoolMaker {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.actor_of(self.0.clone(), "pool")?;
    Ok(())
  }
}

/// Counts what it handles in the same system.
struct Other(Arc<Counts>);

impl Actor for Other {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    add(&self.0.others);
    Ok(())
  }
}

/// One system with the actor that something fails for, and another actor.
pub struct Stage {
  system: ActorSystem,
  host: Host,
  source: Source,
  counts: Arc<Counts>,
  thrower: Thrower,
  flaky: Flaky,
  /// The executor of the guardian.
  internal: Flaky,
  tasks: OpenTasks,
  subject: ActorRef,
  other: ActorRef,
  raised: Raised,
}

impl Stage {
  /// Starts a system in which `source` is to fail with `thrown`, and whose sink is the log handler.
  pub fn start(source: Source, handler: Handler, thrown: Thrown) -> Self {
    Self::start_on(Host::Test, source, handler, thrown)
  }

  /// Does the same for a system whose tasks run on `host`.
  pub fn start_on(host: Host, source: Source, handler: Handler, thrown: Thrown) -> Self {
    let counts = Arc::new(Counts::default());
    let thrower = Thrower { counts: Arc::clone(&counts), thrown };
    let tasks = OpenTasks::default();
    let pools = (host == Host::Threads).then(|| CountedPools(tasks.clone()));
    // Whoever hands over the task that fails runs it, on every host.
    let pools_of_flaky = pools.as_ref().filter(|_| source != Source::FailedTask);
    let flaky = Flaky::new(&thrower, FLAKY, pools_of_flaky);
    let internal = Flaky::new(&thrower, "internal", pools.as_ref());
    let platform = Platform::new(pools, source != Source::UnkeptNotice);
    let mut system = ActorSystem::with_setup("ReportedFailure", Arc::new(platform), setup(source, &flaky, &internal));
    let text = match source {
      | Source::UncaughtError => UNCAUGHT,
      | Source::FailedTask => "",
      | _ => FAILED_SEND,
    };
    system.set_event_sink(Arc::new(LogHandler { counts: Arc::clone(&counts), text, handler }));
    let others = Arc::clone(&counts);
    let other = system.actor_of(Props::new(move || Other(Arc::clone(&others))));
    let raised = Raised::NoPanic;
    let subject = other.clone();
    let mut stage = Self { system, host, source, counts, thrower, flaky, internal, tasks, subject, other, raised };
    stage.settle();
    // The subject that waits for its start is not there before the failure.
    if !matches!(source, Source::HeldSend | Source::RefusedStart | Source::RefusedHandOn) {
      stage.subject = stage.spawn_subject();
      stage.settle();
    }
    stage
  }

  /// Lets the system go on until nothing is left to do.
  fn settle(&mut self) {
    match self.host {
      | Host::Test => self.system.run_until_idle(),
      | Host::Threads => self.tasks.wait_for_end(),
    }
  }

  /// Moves the log handler from the sink to a subscriber of `events` on the event stream.
  pub fn subscribe_handler(&mut self, events: EventClass, handler: Handler) {
    struct Silent;
    impl EventSink for Silent {
      fn publish(&self, _event: &dyn LogEvent) {}

      fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
      }
    }
    self.system.set_event_sink(Arc::new(Silent));
    let handler = LogHandler { counts: Arc::clone(&self.counts), text: FAILED_SEND, handler };
    let subscriber = self.system.function_ref("handler", move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        handler.handle(error);
      }
    });
    assert!(self.system.event_stream().subscribe(Some(subscriber), events));
  }

  fn spawn_subject(&mut self) -> ActorRef {
    let props = Subject::new(&self.counts).props();
    match self.source {
      | Source::OutsideSend
      | Source::TypedEvent
      | Source::OwnNotice
      | Source::UnkeptNotice
      | Source::TimedSend
      | Source::HeldSend => self.system.actor_of(props.with_mailbox(REFUSING)),
      | Source::RefusedStart => self.system.actor_of(props.with_mailbox(REFUSING).with_dispatcher(FLAKY)),
      | Source::RefusedSend | Source::RefusedHandOn | Source::LeftMessage => {
        self.system.actor_of(props.with_dispatcher(FLAKY))
      },
      | Source::FailedNotice => {
        let slot = Arc::new(Mutex::new(None));
        let handed = Arc::clone(&slot);
        let parent = Props::new(move || Parent { child: props.clone(), slot: Arc::clone(&handed) });
        self.system.actor_of(parent.with_dispatcher(FLAKY));
        self.settle();
        let subject = slot.lock().expect("no panic holds the slot").take();
        subject.expect("the parent creates the subject")
      },
      | _ => self.system.actor_of(props),
    }
  }

  /// Makes the subject, and sends it `messages` before its guardian starts it. The dispatcher of the
  /// subject has `mode` then.
  fn send_before_start(&mut self, spawn: impl FnOnce(&mut Self) -> ActorRef, messages: Vec<Message>, mode: Mode) {
    self.internal.set(Mode::Keeps);
    self.subject = spawn(self);
    messages.into_iter().for_each(|message| self.send_from_outside(message));
    self.flaky.set(mode);
    self.internal.run_kept();
    self.settle();
  }

  fn order(&mut self, order: Order) {
    self.subject.tell(Message::new(order), self.subject.no_sender());
    self.settle();
  }

  fn send_from_outside(&mut self, message: Message) {
    let subject = self.subject.clone();
    self.call_from_outside(|| subject.tell(message, subject.no_sender()));
  }

  fn call_from_outside(&mut self, call: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(call)) {
      self.raised = if payload.is::<HandlerPanic>() { Raised::ByHandler } else { Raised::ByFailure };
    }
  }

  /// Makes the source fail, and runs the system.
  pub fn fail(&mut self) {
    match self.source {
      | Source::OutsideSend => self.send_from_outside(Message::new(Unqueueable)),
      | Source::RefusedSend => {
        self.flaky.set(Mode::Refuses(1));
        self.send_from_outside(Message::new(()));
      },
      | Source::FailedCheck => self.send_from_outside(Message::new(Unwritable)),
      | Source::ActorSend => {
        let receiver = Props::new({
          let counts = Arc::new(Counts::default());
          move || Other(Arc::clone(&counts))
        });
        let receiver = self.system.actor_of(receiver.with_mailbox(REFUSING));
        self.settle();
        self.order(Order::SendTo(receiver));
      },
      | Source::OwnNotice | Source::UnkeptNotice => {
        let watched = self.system.actor_of(Props::new(|| Other(Arc::default())));
        self.order(Order::Watch(watched.clone()));
        watched.tell(PoisonPill, watched.no_sender());
      },
      | Source::FailedNotice => {
        self.flaky.set(Mode::Throws);
        self.order(Order::Fail);
        self.flaky.set(Mode::Runs);
      },
      | Source::TimedSend => {
        let soon = TestTimeFactor::from_env().dilated(SOON);
        self.order(Order::TimeOut(soon));
        match self.host {
          | Host::Test => thread::sleep(soon + soon),
          | Host::Threads => wait_until(|| self.reports() > 0 && self.dropped() > 0),
        }
      },
      | Source::HeldSend => {
        self.send_before_start(Self::spawn_subject, vec![Message::new(Unclassifiable)], Mode::Runs);
      },
      | Source::RefusedStart => {
        self.send_before_start(Self::spawn_subject, vec![Message::new(Unclassifiable)], Mode::Refuses(1));
      },
      | Source::RefusedHandOn => {
        self.send_before_start(Self::spawn_subject, vec![Message::new(Held), Message::new(Held)], Mode::RunsOnce);
      },
      | Source::LeftMessage => self.stop_subject(2),
      | Source::FailedTask => {
        let context = self.system.dispatcher_execution_context(FLAKY).expect("a known dispatcher");
        let thrower = self.thrower.clone();
        self.call_from_outside(|| context.execute(Box::new(move || thrower.throw())).expect("the task runs"));
      },
      | Source::TypedEvent => {
        let stream = self.system.event_stream();
        let (subject, event) = (self.subject.clone(), EventClass::of::<String>());
        stream.subscribe_handing_over(subject, event, |_| Some(Message::new(Unqueueable)));
        self.call_from_outside(|| stream.publish(String::from("event")));
      },
      | Source::UncaughtError => {
        self.order(Order::TimeOut(NEVER));
        self.send_from_outside(Message::from_envelope(Timeless(self.thrower.clone())));
      },
    }
    self.settle();
  }

  /// Stops the subject with `count` messages at once while a listener, whose queue throws, waits for
  /// dead letters, and runs the system.
  pub fn stop_subject(&mut self, count: usize) {
    let listener = Props::new(|| Other(Arc::default())).with_mailbox(REFUSING);
    let listener = self.system.actor_of(listener);
    self.settle();
    assert!(self.system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>()));
    // All of them are there before the subject takes the first one.
    self.flaky.set(Mode::Keeps);
    for _ in 0..count {
      self.system.stop(&self.subject);
    }
    self.settle();
    self.flaky.run_kept();
    self.settle();
  }

  /// Lets the handler panic at the log of a message that could not go to the dead letters as well.
  pub fn panic_at_left_behind(&self) {
    self.counts.panics_at_left_behind.store(true, Ordering::SeqCst);
  }

  /// Returns the logs of the messages that could not go to the dead letters.
  pub fn left_behind(&self) -> Vec<String> {
    self.counts.left_behind.lock().expect("no panic holds the logs").clone()
  }

  /// Sends a pool that waits for its start a message that the queue of its routee throws at, and
  /// one more, and runs the system.
  pub fn fail_behind_start_of_pool(&mut self) {
    let routee = Subject::new(&self.counts).props().with_mailbox(REFUSING);
    let pool = routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
    let messages = vec![Message::new(Unclassifiable), Message::new(String::from("next"))];
    self.send_before_start(|stage| stage.system.actor_of(pool), messages, Mode::Runs);
  }

  /// Sends a pool that waits for its start a message that its queue throws at. The executor then
  /// refuses the start of the head.
  pub fn fail_before_refused_start_of_pool(&mut self) {
    let routee = Subject::new(&self.counts).props().with_mailbox(REFUSING);
    let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(FLAKY);
    let pool = routee.with_router(config);
    self.send_before_start(|stage| stage.system.actor_of(pool), vec![Message::new(Unclassifiable)], Mode::Refuses(1));
  }

  /// Sends a pool two messages before it has started. The executor takes the start of its routee, and
  /// refuses the run for the first message. The guardian makes the pool, or else an actor of the user
  /// does, which starts it at once. The routee then sends the messages.
  pub fn refuse_first_run_behind_start_of_pool(&mut self, is_attached: bool) {
    let routee = Subject { counts: Arc::clone(&self.counts), greets_parent: !is_attached };
    let pool = routee.props().with_dispatcher(FLAKY).with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
    if is_attached {
      let messages = vec![Message::new(Held), Message::new(Held)];
      self.send_before_start(|stage| stage.system.actor_of(pool), messages, Mode::RunsOnce);
      return;
    }
    let maker = self.system.actor_of(Props::new(move || PoolMaker(pool.clone())));
    self.settle();
    self.flaky.set(Mode::RunsOnce);
    maker.tell((), maker.no_sender());
    self.settle();
  }

  /// Lets another actor watch the subject before its guardian starts it, and sends the subject two
  /// messages. The executor takes the start, and refuses the run for the `Watch`, which comes first.
  pub fn refuse_run_for_held_watch(&mut self) {
    let watcher = self.system.actor_of(Subject::new(&Arc::default()).props());
    self.settle();
    let spawn = |stage: &mut Self| {
      let subject = stage.spawn_subject();
      watcher.tell(Message::new(Order::Watch(subject.clone())), watcher.no_sender());
      stage.settle();
      subject
    };
    self.send_before_start(spawn, vec![Message::new(Held), Message::new(Held)], Mode::RunsOnce);
  }

  /// Returns the text of each failure of the guardian. The panic of the handler has none.
  pub fn guardian_failures(&self) -> Vec<Option<String>> {
    self.counts.guardian_failures.lock().expect("no panic holds the texts").clone()
  }

  /// Sends one more message to the subject, and one to the other actor.
  pub fn go_on(&mut self) {
    self.subject.tell(String::from("next"), self.subject.no_sender());
    self.other.tell(String::from("next"), self.other.no_sender());
    self.settle();
  }

  /// Publishes an event for the subject, which gets it in a form of its own as a typed actor does. The
  /// making of that form throws.
  pub fn fail_at_event_for_typed_actor(&mut self) {
    let stream = self.system.event_stream();
    let thrower = self.thrower.clone();
    stream.subscribe_handing_over(self.subject.clone(), EventClass::of::<String>(), move |_| thrower.throw());
    self.call_from_outside(|| stream.publish(String::from("event")));
    self.settle();
  }

  pub fn reports(&self) -> usize {
    read(&self.counts.reports)
  }

  pub fn emergencies(&self) -> usize {
    read(&self.counts.emergencies)
  }

  pub fn dropped(&self) -> usize {
    read(&self.counts.dropped)
  }

  pub fn raised(&self) -> Raised {
    self.raised
  }

  pub fn starts(&self) -> usize {
    read(&self.counts.starts)
  }

  pub fn stops(&self) -> usize {
    read(&self.counts.stops)
  }

  pub fn next_handled(&self) -> usize {
    read(&self.counts.next)
  }

  /// Returns how many of the messages were handled that had waited for the start.
  pub fn held_handled(&self) -> usize {
    read(&self.counts.held)
  }

  /// Returns how many messages the other actor handled.
  pub fn others_handled(&self) -> usize {
    read(&self.counts.others)
  }
}

fn setup(source: Source, flaky: &Flaky, internal: &Flaky) -> ActorSystemSetup {
  let mut settings = DispatchSettings::new();
  let kind = MailboxKind::Custom(Arc::new(Factory(flaky.thrower.clone())), MailboxSemantics::Unbounded);
  settings.define_mailbox(REFUSING, MailboxDefinition::default()).set_mailbox_kind(REFUSING, kind);
  // The logger actor would keep the event, and with it what was thrown.
  let loggers = LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(FLAKY, Arc::new(flaky.clone()), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(internal.clone()), Throughput::new(5));
  ActorSystemSetup::empty()
    .with_setup(settings)
    .with_setup(loggers)
    .with_setup(SerializationSettings::default().with_serialize_messages(source == Source::FailedCheck))
    .with_setup(FatalErrorSettings::new(false))
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
}
