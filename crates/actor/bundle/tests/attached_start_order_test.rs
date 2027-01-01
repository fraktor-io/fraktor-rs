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

//! What waited for the start of a top-level actor is handled behind the start, and a sender
//! that comes meanwhile hands its own message over
//! (`RepointableActorRef.scala:112-137`, `:224-250`, `:267-290`, #3969).

use std::{
  cell::Cell,
  sync::{mpsc, Arc, Mutex},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, UnwindCatcher};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::UnstartedPushTimeout, ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    logging::{LogEvent, Warning},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers,
  },
  event::EventClass,
  message::{Envelope, Message},
  routing::router_config::{PoolKind, RouterConfig},
};
use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  sync::LockFactory,
  ExecutionFailure,
};
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_kit_extension::TestTimeFactor};

const KEPT: &str = "kept";
const LATER: &str = "later";

/// Where a thread waits for the test.
struct Gate {
  reached: Mutex<mpsc::Sender<()>>,
  go_on: Mutex<Option<mpsc::Receiver<()>>>,
}

impl Gate {
  /// Makes a gate, what tells that a thread is at it, and what lets that thread go on.
  fn new() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let ((reached_tx, reached), (go_on_tx, go_on)) = (mpsc::channel(), mpsc::channel());
    (Arc::new(Self { reached: Mutex::new(reached_tx), go_on: Mutex::new(Some(go_on)) }), reached, go_on_tx)
  }

  /// Tells the test, and returns once it says so. Does nothing after the first time.
  fn pass(&self) {
    let go_on = self.go_on.lock().unwrap().take();
    if let Some(go_on) = go_on {
      self.reached.lock().unwrap().send(()).unwrap();
      go_on.recv().unwrap();
    }
  }
}

/// Runs each task on the thread that hands it over. The hand-over in which the actor handles
/// [`KEPT`] stops at the gate.
struct HoldsTheHandOver {
  threads: Arc<Mutex<Vec<ThreadId>>>,
  handled: Arc<Mutex<Vec<&'static str>>>,
  gate: Arc<Gate>,
}

impl TaskExecutor for HoldsTheHandOver {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.threads.lock().unwrap().push(thread::current().id());
    task();
    if self.handled.lock().unwrap().contains(&KEPT) {
      self.gate.pass();
    }
    Ok(())
  }
}

/// A place in a send where the test can hold the sender.
#[derive(Clone, Copy, PartialEq)]
enum Place {
  /// In the failure catcher, which the actor's cell puts around the whole send.
  Catcher,
  /// In a [`HeldQueue`], before it takes the message.
  Queue,
}

thread_local! {
  /// Where the next message that this thread sends stops.
  static HELD_AT: Cell<Option<Place>> = const { Cell::new(None) };
}

/// Stops the sender at `gate` if it has to stop at `place`.
fn hold_at(place: Place, gate: &Gate) {
  if HELD_AT.get() == Some(place) {
    HELD_AT.set(None);
    gate.pass();
  }
}

/// A catcher that holds a sender at the gate before its send begins.
struct HeldCatcher(Arc<Gate>);

impl FailureCatcher for HeldCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    hold_at(Place::Catcher, &self.0);
    UnwindCatcher.run(body)
  }
}

/// A queue that holds a sender at the gate before it takes the message.
struct HeldQueue {
  inner: UnboundedQueue,
  gate: Arc<Gate>,
}

impl MessageQueue for HeldQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    hold_at(Place::Queue, &self.gate);
    self.inner.enqueue_classified(envelope)
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

const HELD_MAILBOX: &str = "held-mailbox";

struct HeldQueueType(Arc<Gate>);

impl MessageQueueFactory for HeldQueueType {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(HeldQueue { inner: UnboundedQueue::new(locks), gate: Arc::clone(&self.0) })
  }
}

/// Whom the test sends to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Placed {
  /// A top-level actor.
  Alone,
  /// The actor of a top-level pool.
  InAPool,
  /// The actor of a pool that another actor makes with `context.actorOf`. It runs on the
  /// calling thread, because the execution context keeps its task until that other actor's
  /// has ended.
  InAChildPool,
}

/// What comes while the start hands on [`KEPT`], or what has come before that and is still on
/// its way.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Late {
  Message,
  /// A message whose send began before the start and goes on while the start hands on.
  MessageFromBefore,
  /// A message whose sender is at the queue when the start turns to what it kept.
  MessageAtTheQueue,
  SystemMessage,
  /// A system message whose send began in the first run and goes on while the start hands on.
  SystemMessageFromBefore,
}

impl Late {
  /// Where the sender stops until the start hands on, or is about to.
  fn place(self) -> Option<Place> {
    match self {
      | Self::Message | Self::SystemMessage => None,
      | Self::MessageFromBefore | Self::SystemMessageFromBefore => Some(Place::Catcher),
      | Self::MessageAtTheQueue => Some(Place::Queue),
    }
  }

  fn send(self, actor: &ActorRef) {
    HELD_AT.set(self.place());
    match self {
      | Self::Message | Self::MessageFromBefore | Self::MessageAtTheQueue => actor.tell(LATER, actor.no_sender()),
      | Self::SystemMessage | Self::SystemMessageFromBefore => actor.send_death_watch_notification(actor, true, false),
    }
  }
}

/// An actor whose constructor, which runs on the thread of the guardian, keeps the guardian from
/// its next message until the test says so.
struct HoldsTheGuardian;

impl Actor for HoldsTheGuardian {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct PoolMaker(Props);

impl Actor for PoolMaker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    drop(context.actor_of(self.0.clone(), "pool").expect("a free name"));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Recorder {
  placed: Placed,
  handled: Arc<Mutex<Vec<&'static str>>>,
  gate: Arc<Gate>,
  begun: mpsc::Sender<ActorRef>,
  kept: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Actor for Recorder {
  /// Runs in the start, so what comes before it ends is kept.
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let target = if self.placed == Placed::Alone { context.self_ref() } else { context.parent() };
    self.begun.send(target).unwrap();
    self.kept.lock().unwrap().recv().unwrap();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.handled.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    if self.placed == Placed::InAChildPool {
      self.gate.pass();
    }
    Ok(())
  }
}

/// What became of a send that came while the start was handing on [`KEPT`].
struct LateSend {
  /// Whether the start handed [`KEPT`] on while the sender was at the queue.
  is_overtaken: bool,
  /// Whether it returned before the start went on.
  is_early: bool,
  /// How many tasks its thread gave the execution context.
  handed_over: usize,
  handled: Vec<&'static str>,
  /// What went to the dead letters.
  dead: Vec<&'static str>,
  /// The path of the actor that the sender sent to.
  path: String,
  /// The dead letters and the warnings about a dropped message, in the order of their events.
  reports: Vec<Report>,
}

/// An event about a message that an actor did not get.
#[derive(Clone, Debug, PartialEq)]
enum Report {
  Warned { source: String, text: String },
  Dead(&'static str),
}

impl Report {
  fn of(message: &Message) -> Option<Self> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      return letter.message().downcast_ref::<&'static str>().map(|text| Self::Dead(text));
    }
    let warning = message.downcast_ref::<Warning>()?;
    let text = warning.message().filter(|text| text.starts_with("dropping message"))?;
    Some(Self::Warned { source: warning.log_source().to_string(), text: text.to_string() })
  }
}

/// Starts an actor for `placed`, and sends `late` to it on another thread while its parent
/// hands on [`KEPT`]. A sender waits for `limit` at most.
fn send_while_handing_on(placed: Placed, limit: UnstartedPushTimeout, late: Late) -> LateSend {
  let dilated = |time| TestTimeFactor::from_env().dilated(time);
  let (wait, soon) = (dilated(Duration::from_secs(10)), dilated(Duration::from_millis(100)));
  let (threads, handled) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
  let (gate, reached, go_on) = Gate::new();
  let (send_gate, send_reached, send_go_on) = Gate::new();
  let (guardian_gate, guardian_reached, guardian_go_on) = Gate::new();
  let queue_type = MailboxKind::Custom(Arc::new(HeldQueueType(Arc::clone(&send_gate))), MailboxSemantics::Unbounded);
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(HELD_MAILBOX, queue_type);
  let context =
    HoldsTheHandOver { threads: Arc::clone(&threads), handled: Arc::clone(&handled), gate: Arc::clone(&gate) };
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty()
    .with_setup(limit)
    .with_setup(settings)
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(context)));
  let (boundary, catcher) = (Arc::new(ChannelBoundary::new()), Arc::new(HeldCatcher(send_gate)));
  let mut system = ActorSystem::with_setup_and_failure_catcher("AttachedStartOrder", boundary, setup, catcher);
  let reports = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("reports", {
    let reports = Arc::clone(&reports);
    move |_sender, message| reports.lock().unwrap().extend(Report::of(&message))
  });
  system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
  system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());
  let holds_the_guardian = Props::new(move || {
    guardian_gate.pass();
    HoldsTheGuardian
  });
  system.actor_of(holds_the_guardian);
  guardian_reached.recv_timeout(wait).expect("the guardian is at its first child");

  let ((kept_tx, kept), (begun_tx, begun)) = (mpsc::channel::<()>(), mpsc::channel());
  let (kept, record) = (Arc::new(Mutex::new(kept)), Arc::clone(&handled));
  let recorder = Props::new(move || Recorder {
    placed,
    handled: Arc::clone(&record),
    gate: Arc::clone(&gate),
    begun: begun_tx.clone(),
    kept: Arc::clone(&kept),
  });
  let pool = |props: Props| props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  let top_level = system.actor_of(match placed {
    | Placed::Alone if late == Late::MessageAtTheQueue => recorder.with_mailbox(HELD_MAILBOX),
    | Placed::Alone => recorder,
    | Placed::InAPool => pool(recorder),
    | Placed::InAChildPool => {
      let props = pool(recorder.with_dispatcher(CALLING_THREAD_DISPATCHER_ID));
      Props::new(move || PoolMaker(props.clone()))
    },
  });
  let (returned_tx, returned) = mpsc::channel();
  let send_to = |actor: &ActorRef| {
    let (actor, returned) = (actor.clone(), returned_tx.clone());
    let sender = thread::spawn(move || {
      late.send(&actor);
      returned.send(()).unwrap();
      thread::current().id()
    });
    if late.place().is_some() {
      send_reached.recv_timeout(wait).expect("the sender is on its way");
    }
    sender
  };
  let mut sender = (late == Late::MessageFromBefore).then(|| send_to(&top_level));
  guardian_go_on.send(()).unwrap();
  // What a pool gets before its start has begun is still routed by the thread of its head.
  let actor = begun.recv_timeout(wait).expect("the start has begun");
  actor.tell(KEPT, actor.no_sender());
  if sender.is_none() && late.place().is_some() {
    sender = Some(send_to(&actor));
  }
  kept_tx.send(()).unwrap();
  let is_at_the_queue = late == Late::MessageAtTheQueue;
  let is_overtaken = is_at_the_queue && reached.recv_timeout(soon).is_ok();
  if is_at_the_queue {
    send_go_on.send(()).unwrap();
  }
  if !is_overtaken {
    reached.recv_timeout(wait).expect("the start hands the kept message on");
  }
  let sender = sender.unwrap_or_else(|| send_to(&actor));
  if late.place() == Some(Place::Catcher) {
    send_go_on.send(()).unwrap();
  }
  let is_early = returned.recv_timeout(soon).is_ok();
  go_on.send(()).unwrap();
  let sender = sender.join().unwrap();
  system.terminate_and_run();

  let handed_over = threads.lock().unwrap().iter().filter(|thread| **thread == sender).count();
  let handled = handled.lock().unwrap().clone();
  let reports = reports.lock().unwrap().clone();
  let dead = reports.iter().filter_map(|report| if let Report::Dead(text) = report { Some(*text) } else { None });
  LateSend {
    is_overtaken,
    is_early,
    handed_over,
    handled,
    dead: dead.collect(),
    path: actor.path().to_string(),
    reports,
  }
}

/// `replaceWith` holds the lock of the `UnstartedCell` from the first message that it hands on
/// to the swap (`RepointableActorRef.scala:224-250`). A sender that has seen one of them
/// handled so waits for the swap and then calls the dispatcher itself (`:267-290`).
#[test]
fn a_sender_that_saw_a_kept_message_handled_hands_its_next_one_over_itself() {
  let late = send_while_handing_on(Placed::Alone, UnstartedPushTimeout::default(), Late::Message);
  assert!(late.handed_over > 0, "the sender hands its own message over");
  assert!(!late.is_early, "the sender waits until the kept messages are handed on");
  assert_eq!(late.handled, [KEPT, LATER]);
}

/// A sender holds the lock of the `UnstartedCell` until its message is on the queue
/// (`RepointableActorRef.scala:267-281`). So the start hands nothing on while one is there, and
/// then finds the message. The sender has left it to the start and runs nothing itself.
#[test]
fn a_start_hands_nothing_on_while_a_sender_is_at_the_queue() {
  let late = send_while_handing_on(Placed::Alone, UnstartedPushTimeout::default(), Late::MessageAtTheQueue);
  assert!(!late.is_overtaken, "the start waits for the sender");
  assert_eq!(late.handed_over, 0, "the sender leaves its message to the start");
  assert_eq!((late.handled, late.reports), (vec![KEPT, LATER], vec![]));
}

/// The limit of a sender is for the lock (`RepointableActorRef.scala:268`). Once its message is on
/// the queue it has nothing to wait for, so it never asks for a run while the start hands on.
#[test]
fn a_sender_at_the_queue_asks_for_no_run_when_its_limit_runs_out() {
  let limit = UnstartedPushTimeout::new(Duration::from_millis(1));
  let late = send_while_handing_on(Placed::Alone, limit, Late::MessageAtTheQueue);
  assert_eq!(late.handed_over, 0, "the sender leaves its message to the start");
  assert_eq!((late.handled, late.reports), (vec![KEPT, LATER], vec![]));
}

/// A send that began before the start takes the lock like any other, so it does not matter what
/// the sender saw first (`RepointableActorRef.scala:136-142`, `:267-290`).
#[test]
fn a_send_from_before_the_start_waits_for_the_hand_on() {
  for placed in [Placed::Alone, Placed::InAPool] {
    let late = send_while_handing_on(placed, UnstartedPushTimeout::default(), Late::MessageFromBefore);
    assert!(!late.is_early, "{placed:?}: the sender waits until the kept messages are handed on");
    assert!(late.handed_over > 0, "{placed:?}: the sender hands its own message over");
    assert_eq!((late.handled, late.reports), (vec![KEPT, LATER], vec![]), "{placed:?}");
  }
}

/// The cell of a pool takes the place of an `UnstartedCell` in the same way, so a sender
/// routes its message itself (`RoutedActorCell.scala:145-150`).
#[test]
fn a_sender_to_a_pool_that_is_handing_on_routes_its_message_itself() {
  for placed in [Placed::InAPool, Placed::InAChildPool] {
    let late = send_while_handing_on(placed, UnstartedPushTimeout::default(), Late::Message);
    assert!(placed == Placed::InAChildPool || late.handed_over > 0, "the sender routes its own message");
    assert!(!late.is_early, "{placed:?}: the sender waits until the kept messages are routed");
    assert_eq!((late.handled, late.reports), (vec![KEPT, LATER], vec![]), "{placed:?}");
  }
}

/// A system message waits for the same lock. It must not be lost, so its sender waits as long as
/// it takes, whatever `unstarted-push-timeout` says (`RepointableActorRef.scala:292-304`).
#[test]
fn a_system_message_waits_for_the_hand_on_without_a_limit() {
  for placed in [Placed::Alone, Placed::InAPool, Placed::InAChildPool] {
    for late in [Late::SystemMessage, Late::SystemMessageFromBefore] {
      let case = format!("{placed:?}, {late:?}");
      let late = send_while_handing_on(placed, UnstartedPushTimeout::new(Duration::from_millis(1)), late);
      assert!(placed == Placed::InAChildPool || late.handed_over > 0, "{case}: the sender asks for the run itself");
      assert!(!late.is_early, "{case}: the sender waits until the kept messages are handed on");
      assert_eq!((late.handled, late.reports), (vec![KEPT], vec![]), "{case}");
    }
  }
}

/// The sender gives up after `unstarted-push-timeout`. It publishes a warning straight on the
/// event stream, and then its message goes to the dead letters
/// (`RepointableActorRef.scala:282-289`). Pekko's text has no space before the class (`:287`).
#[test]
fn a_sender_that_waits_too_long_for_the_hand_on_gives_its_message_up() {
  let now = [Placed::Alone, Placed::InAPool, Placed::InAChildPool].map(|placed| (placed, Late::Message));
  let from_before = [Placed::Alone, Placed::InAPool].map(|placed| (placed, Late::MessageFromBefore));
  for (placed, late) in now.into_iter().chain(from_before) {
    let case = format!("{placed:?}, {late:?}");
    let late = send_while_handing_on(placed, UnstartedPushTimeout::new(Duration::from_millis(1)), late);
    assert!(late.is_early, "{case}: the sender does not wait for the end of the start");
    assert_eq!((late.handled, late.dead), (vec![KEPT], vec![LATER]), "{case}");
    let text = "dropping message of typeclass &str due to lock timeout".to_string();
    assert_eq!(late.reports, [Report::Warned { source: late.path, text }, Report::Dead(LATER)], "{case}");
  }
}
