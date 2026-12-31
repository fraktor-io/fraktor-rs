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
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::UnstartedPushTimeout, ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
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
use fraktor_actor_port::{sync::LockFactory, ExecutionFailure};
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

thread_local! {
  /// Whether the next message that this thread sends stops at the gate of a [`HeldQueue`].
  static IS_HELD: Cell<bool> = const { Cell::new(false) };
}

/// A queue that holds a sender at the gate before it takes the message.
struct HeldQueue {
  inner: UnboundedQueue,
  gate: Arc<Gate>,
}

impl MessageQueue for HeldQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if IS_HELD.replace(false) {
      self.gate.pass();
    }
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

/// What comes while the start hands on [`KEPT`].
#[derive(Clone, Copy, PartialEq)]
enum Late {
  Message,
  /// A message whose sender has come to the queue before the start hands on, and whose send
  /// goes on meanwhile.
  MessageAtTheQueue,
  SystemMessage,
}

impl Late {
  fn send(self, actor: &ActorRef) {
    match self {
      | Self::Message => actor.tell(LATER, actor.no_sender()),
      | Self::MessageAtTheQueue => {
        IS_HELD.set(true);
        actor.tell(LATER, actor.no_sender());
      },
      | Self::SystemMessage => actor.send_death_watch_notification(actor, true, false),
    }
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
  /// Whether it returned before the start went on.
  is_early: bool,
  /// How many tasks its thread gave the execution context.
  handed_over: usize,
  handled: Vec<&'static str>,
  /// What went to the dead letters.
  dead: Vec<&'static str>,
}

/// Starts an actor for `placed`, and sends `late` to it on another thread while its parent
/// hands on [`KEPT`]. A sender waits for `limit` at most.
fn send_while_handing_on(placed: Placed, limit: UnstartedPushTimeout, late: Late) -> LateSend {
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let (threads, handled) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
  let (gate, reached, go_on) = Gate::new();
  let (queue_gate, queue_reached, queue_go_on) = Gate::new();
  let queue_type = MailboxKind::Custom(Arc::new(HeldQueueType(queue_gate)), MailboxSemantics::Unbounded);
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
  let mut system = ActorSystem::with_setup("AttachedStartOrder", Arc::new(ChannelBoundary::new()), setup);
  let dead = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("dead-letters", {
    let dead = Arc::clone(&dead);
    move |_sender, message| {
      let letter = message.downcast_ref::<DeadLetter>();
      dead.lock().unwrap().extend(letter.and_then(|letter| letter.message().downcast_ref::<&'static str>()));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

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
  let _top_level = system.actor_of(match placed {
    | Placed::Alone if late == Late::MessageAtTheQueue => recorder.with_mailbox(HELD_MAILBOX),
    | Placed::Alone => recorder,
    | Placed::InAPool => pool(recorder),
    | Placed::InAChildPool => {
      let props = pool(recorder.with_dispatcher(CALLING_THREAD_DISPATCHER_ID));
      Props::new(move || PoolMaker(props.clone()))
    },
  });
  // What a pool gets before its start has begun is still routed by the thread of its head.
  let actor = begun.recv_timeout(wait).expect("the start has begun");
  actor.tell(KEPT, actor.no_sender());
  let (returned_tx, returned) = mpsc::channel();
  let send = move || {
    thread::spawn(move || {
      late.send(&actor);
      returned_tx.send(()).unwrap();
      thread::current().id()
    })
  };
  let is_at_the_queue = late == Late::MessageAtTheQueue;
  let (sender, send) = if is_at_the_queue { (Some(send()), None) } else { (None, Some(send)) };
  if is_at_the_queue {
    queue_reached.recv_timeout(wait).expect("the sender comes to the queue");
  }
  kept_tx.send(()).unwrap();
  reached.recv_timeout(wait).expect("the start hands the kept message on");
  if is_at_the_queue {
    queue_go_on.send(()).unwrap();
  }
  let sender = sender.or_else(|| send.map(|send| send())).expect("the sender of the late message");
  let is_early = returned.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(100))).is_ok();
  go_on.send(()).unwrap();
  let sender = sender.join().unwrap();
  system.terminate_and_run();

  let handed_over = threads.lock().unwrap().iter().filter(|thread| **thread == sender).count();
  let texts = |texts: &Mutex<Vec<&'static str>>| texts.lock().unwrap().clone();
  LateSend { is_early, handed_over, handled: texts(&handled), dead: texts(&dead) }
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
/// (`RepointableActorRef.scala:267-281`). So none of them runs what has waited on its own
/// thread, also when the start begins to hand on between its look at the start and the queue.
#[test]
fn a_sender_that_is_at_the_queue_when_the_hand_on_begins_waits_for_the_end_of_it() {
  let late = send_while_handing_on(Placed::Alone, UnstartedPushTimeout::default(), Late::MessageAtTheQueue);
  assert!(!late.is_early, "the sender waits until the kept messages are handed on");
  assert_eq!(late.handled, [KEPT, LATER]);
}

/// The cell of a pool takes the place of an `UnstartedCell` in the same way, so a sender
/// routes its message itself (`RoutedActorCell.scala:145-150`).
#[test]
fn a_sender_to_a_pool_that_is_handing_on_routes_its_message_itself() {
  for placed in [Placed::InAPool, Placed::InAChildPool] {
    let late = send_while_handing_on(placed, UnstartedPushTimeout::default(), Late::Message);
    assert!(placed == Placed::InAChildPool || late.handed_over > 0, "the sender routes its own message");
    assert!(!late.is_early, "{placed:?}: the sender waits until the kept messages are routed");
    assert_eq!(late.handled, [KEPT, LATER], "{placed:?}");
  }
}

/// A system message waits for the same lock. It must not be lost, so its sender waits as long as
/// it takes, whatever `unstarted-push-timeout` says (`RepointableActorRef.scala:292-304`).
#[test]
fn a_system_message_waits_for_the_hand_on_without_a_limit() {
  for placed in [Placed::Alone, Placed::InAPool, Placed::InAChildPool] {
    let limit = UnstartedPushTimeout::new(Duration::from_millis(1));
    let late = send_while_handing_on(placed, limit, Late::SystemMessage);
    assert!(placed == Placed::InAChildPool || late.handed_over > 0, "{placed:?}: the sender asks for the run itself");
    assert!(!late.is_early, "{placed:?}: the sender waits until the kept messages are handed on");
    assert_eq!(late.handled, [KEPT], "{placed:?}");
  }
}

/// The sender gives up after `unstarted-push-timeout`, and its message goes to the dead
/// letters (`RepointableActorRef.scala:283-289`).
#[test]
fn a_sender_that_waits_too_long_for_the_hand_on_gives_its_message_up() {
  for placed in [Placed::Alone, Placed::InAPool, Placed::InAChildPool] {
    let limit = UnstartedPushTimeout::new(Duration::from_millis(1));
    let late = send_while_handing_on(placed, limit, Late::Message);
    assert!(late.is_early, "{placed:?}: the sender does not wait for the end of the start");
    assert_eq!((late.handled, late.dead), (vec![KEPT], vec![LATER]), "{placed:?}");
  }
}
