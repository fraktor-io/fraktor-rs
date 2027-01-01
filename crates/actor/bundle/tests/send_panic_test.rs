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

//! A panic while a message is put into a mailbox stays with the receiver.
//!
//! Pekko catches every non-fatal exception of a send in the cell of the
//! receiver and publishes an `Error` with the path of the receiver
//! (`actor/dungeon/Dispatch.scala:136-179,226-228`). The mailbox of a stopped
//! actor is the one of the dead letters, whose `enqueue` runs in the same `try`
//! (`dispatch/Mailboxes.scala:54-55,69-72`). Pekko has no test of its own for
//! it: `actor-tests` names the text only for a rejected dispatch.

use core::any::TypeId;
use std::{
  any::Any,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::FatalErrorSettings, ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    deploy::GroupKind,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics},
    logging::{Error, EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue},
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput,
    INTERNAL_DISPATCHER_ID,
  },
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message, MessageEnvelope},
  routing::{
    management::GetRoutees,
    router_config::{GroupRouterConfig, PoolKind, RouterConfig},
  },
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};

use crate::support::NoCatcherBoundary;

const SYSTEM: &str = "SendPanicTest";
const REFUSING: &str = "refusing";
const THROWING: &str = "throwing";
const TEXT: &str = "swallowing exception during message send";

type Record = Arc<Mutex<Vec<String>>>;

fn note(record: &Record, text: &str) {
  record.lock().expect("no panic holds the record").push(text.to_owned());
}

fn noted(record: &Record) -> Vec<String> {
  record.lock().expect("no panic holds the record").clone()
}

/// A message for which [`Panicking`] panics, as it does for `Terminated`, for
/// [`GetRoutees`] and for an `Error` event.
#[derive(Clone, Copy, Debug)]
struct Unqueueable;

/// The step of a send in which the queue panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
  Classify,
  Enqueue,
}

/// A queue whose user function, or whose own enqueue, panics for some messages.
struct Panicking {
  queue: PriorityQueue,
}

const REFUSED: MessagePriority = MessagePriority::new(1);

fn rank(at: At, message: &Message) -> MessagePriority {
  let refused =
    message.is::<Unqueueable>() || message.is::<Terminated>() || message.is::<GetRoutees>() || message.is::<Error>();
  assert!(!refused || at == At::Enqueue, "no place in the queue");
  if refused {
    REFUSED
  } else {
    MessagePriority::new(0)
  }
}

impl MessageQueue for Panicking {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    assert!(envelope.priority() != REFUSED, "no place in the queue");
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

struct Factory(At);

impl MessageQueueFactory for Factory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let at = self.0;
    Arc::new(Panicking { queue: PriorityQueue::new(move |message| rank(at, message), true, locks) })
  }
}

/// Panics when it is asked for the type of its message.
struct Nameless;

impl MessageEnvelope for Nameless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic!("no message type")
  }
}

/// Records what it handles. A reference it gets is sent an [`Unqueueable`].
struct Recorder(Record);

impl Actor for Recorder {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    note(&self.0, "started");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<ActorRef>() {
      target.tell(Unqueueable, context.self_ref());
      note(&self.0, "sent");
    } else {
      note(&self.0, message.downcast_ref::<&'static str>().copied().unwrap_or("other"));
    }
    Ok(())
  }
}

/// Watches the reference it gets and records the other messages.
struct Watcher(Record);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<ActorRef>() {
      | Some(watched) => {
        context.watch(watched)?;
      },
      | None => note(&self.0, message.downcast_ref::<&'static str>().copied().unwrap_or("other")),
    }
    Ok(())
  }
}

/// Creates a child from the recipe it gets, and sends to it at once.
struct Creator(Record);

impl Actor for Creator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Props>() {
      | Some(props) => {
        let child = context.actor_of(props.clone(), "child")?;
        send_around_a_refusal(&child, Unqueueable);
      },
      | None => note(&self.0, "the creator goes on"),
    }
    Ok(())
  }
}

/// Sends `refused` to `receiver`, with a message before and two behind it.
fn send_around_a_refusal<M: Send + Sync + 'static>(receiver: &ActorRef, refused: M) {
  receiver.tell("before", receiver.no_sender());
  receiver.tell(refused, receiver.no_sender());
  receiver.tell("behind", receiver.no_sender());
  receiver.tell("last", receiver.no_sender());
}

#[derive(Default)]
struct Errors(Record);

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let text = event.message().unwrap_or("no text");
      let cause = event.cause_message().unwrap_or("no cause");
      note(&self.0, &format!("{}: {text}: {cause}", event.log_source()));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Records errors, and sends an [`Unqueueable`] to `target` for each of them.
struct Forwarding {
  errors: Errors,
  target: ActorRef,
}

impl EventSink for Forwarding {
  fn publish(&self, event: &dyn LogEvent) {
    self.errors.publish(event);
    // A report that comes back without end fails the test instead of ending
    // the process with a stack overflow.
    if noted(&self.errors.0).len() < 10 {
      self.target.tell(Unqueueable, self.target.no_sender());
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The dispatcher [`THROWING`]. Its executor runs each task where it gets it.
/// Once the test says so, the executor or the interceptor panics instead.
#[derive(Clone, Default)]
struct Throwing {
  executor: Arc<AtomicBool>,
  interceptor: Arc<AtomicBool>,
}

impl DispatcherExecutor for Throwing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    assert!(!self.executor.load(Ordering::SeqCst), "no thread for the run");
    task.run();
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Throwing {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl MessageDispatcherInterceptor for Throwing {
  fn dispatch(&self, _receiver: &ActorRef) {
    assert!(!self.interceptor.load(Ordering::SeqCst), "no message today");
  }
}

struct Fixture {
  system: ActorSystem,
  errors: Arc<Errors>,
  record: Record,
}

impl Fixture {
  fn new(kind: MailboxKind) -> Self {
    let mut settings = DispatchSettings::new();
    settings.define_mailbox(REFUSING, MailboxDefinition::default()).set_mailbox_kind(REFUSING, kind);
    Self::with_setup(ActorSystemSetup::empty().with_setup(settings))
  }

  /// A system with `dispatchers`. The internal dispatcher, too, runs each task
  /// where it gets it, so a failure is noted once `sending` returns.
  fn with_dispatchers(dispatchers: Dispatchers) -> Self {
    let inline = Arc::new(Throwing::default());
    let dispatchers = dispatchers.with_executor(INTERNAL_DISPATCHER_ID, inline, Throughput::new(5));
    let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory));
    Self::with_setup(ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers))
  }

  fn with_setup(setup: ActorSystemSetup) -> Self {
    Self::with_boundary(setup, Arc::new(ChannelBoundary::new()))
  }

  fn with_boundary(setup: ActorSystemSetup, boundary: Arc<dyn ShardBoundary>) -> Self {
    let setup = setup.with_setup(FatalErrorSettings::new(false));
    let system = ActorSystem::with_setup(SYSTEM, boundary, setup);
    let errors = Arc::new(Errors::default());
    system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
    Self { system, errors, record: Record::default() }
  }

  fn queue(at: At) -> Self {
    Self::new(MailboxKind::Custom(Arc::new(Factory(at)), MailboxSemantics::Unbounded))
  }

  fn recorder(&self) -> Props {
    let record = Arc::clone(&self.record);
    Props::new(move || Recorder(Arc::clone(&record)))
  }

  fn spawn(&mut self, props: Props, name: &str) -> ActorRef {
    let actor = self.system.actor_of_named(props, name).expect("a free name");
    self.system.run_until_idle();
    actor
  }

  /// Runs `send` and the system, neither of which may unwind.
  fn sending(&mut self, send: impl FnOnce()) {
    assert!(catch_unwind(AssertUnwindSafe(send)).is_ok(), "the panic reached the sender");
    assert!(catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).is_ok(), "the panic left the system");
    assert!(!self.system.is_terminated(), "the system goes on");
  }
}

fn swallowed(name: &str, cause: &str) -> String {
  format!("fraktor://{SYSTEM}/user/{name}: {TEXT}: {cause}")
}

#[test]
fn a_panic_of_a_message_queue_is_logged_for_the_receiver_and_the_mailbox_goes_on() {
  for at in [At::Classify, At::Enqueue] {
    let mut fixture = Fixture::queue(at);
    let receiver = fixture.spawn(fixture.recorder().with_mailbox(REFUSING), "receiver");
    fixture.sending(|| {
      receiver.tell("before", receiver.no_sender());
      receiver.tell(Unqueueable, receiver.no_sender());
      receiver.tell("after", receiver.no_sender());
    });
    assert_eq!(noted(&fixture.record), ["started", "before", "after"], "{at:?}");
    assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no place in the queue")], "{at:?}");
  }
}

/// `replaceWith` hands on each message that waited with a `cell.sendMessage` of its own, which
/// catches what the queue throws (`RepointableActorRef.scala:242-246`,
/// `actor/dungeon/Dispatch.scala:136-148,172-179`). So the next message still comes to the queue.
#[test]
fn a_panic_of_the_queue_for_a_message_that_waited_for_the_start_costs_no_other_message() {
  for (at, has_parent) in [(At::Classify, false), (At::Enqueue, false), (At::Classify, true), (At::Enqueue, true)] {
    let mut fixture = Fixture::queue(at);
    let dead = Record::default();
    let letters = Arc::clone(&dead);
    let listener = fixture.system.function_ref("dead-letters", move |_sender, message| {
      let letter = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>());
      note(&letters, letter.copied().unwrap_or("other"));
    });
    fixture.system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    let props = fixture.recorder().with_mailbox(REFUSING);
    let (receiver, name) = if has_parent {
      let parent = fixture.spawn(Props::new(|| Recorder(Record::default())), "parent");
      let (system, strategy) = (fixture.system.downgrade(), SupervisorStrategy::default_strategy());
      let child = system.try_spawn_child(&parent, props, Some("receiver"), strategy);
      (child.expect("the parent takes the child"), "parent/receiver")
    } else {
      (fixture.system.actor_of_named(props, "receiver").expect("a free name"), "receiver")
    };
    fixture.sending(|| {
      receiver.tell(Unqueueable, receiver.no_sender());
      receiver.tell("second", receiver.no_sender());
      receiver.tell(Unqueueable, receiver.no_sender());
      receiver.tell("fourth", receiver.no_sender());
    });
    let report = swallowed(name, "no place in the queue");
    assert_eq!(noted(&dead), Vec::<String>::new(), "{at:?}, below an actor: {has_parent}");
    assert_eq!(noted(&fixture.record), ["started", "second", "fourth"], "{at:?}, below an actor: {has_parent}");
    assert_eq!(noted(&fixture.errors.0), [report.clone(), report], "{at:?}, below an actor: {has_parent}");
  }
}

// `RoutedActorCell.scala:145-150`: what came before the start of a router is routed as
// `replaceWith` hands it on (`RepointableActorRef.scala:242-246`), and the cell of the routee
// catches what its queue throws. So the report names the routee and not the router (#4034).
#[test]
fn a_message_from_before_the_start_of_a_router_that_the_queue_of_its_routee_panics_for_is_logged_for_the_routee() {
  for (at, is_pool) in [(At::Classify, true), (At::Enqueue, true), (At::Classify, false), (At::Enqueue, false)] {
    let mut fixture = Fixture::queue(at);
    let routee = fixture.recorder().with_mailbox(REFUSING);
    let (router, receiver) = if is_pool {
      (routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 1)), "router/$a")
    } else {
      fixture.spawn(routee, "routee");
      let paths = vec![String::from("/user/routee")];
      (Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, paths)), "routee")
    };
    let router = fixture.system.actor_of_named(router, "router").expect("a free name");
    fixture.sending(|| {
      router.tell("before", router.no_sender());
      router.tell(Unqueueable, router.no_sender());
      router.tell("after", router.no_sender());
    });
    assert_eq!(noted(&fixture.record), ["started", "before", "after"], "{at:?}, of a pool: {is_pool}");
    let report = swallowed(receiver, "no place in the queue");
    assert_eq!(noted(&fixture.errors.0), [report], "{at:?}, of a pool: {is_pool}");
  }
}

#[test]
fn a_panic_of_an_envelope_in_a_control_aware_mailbox_is_logged_for_the_receiver() {
  for kind in [MailboxKind::UnboundedControlAware, MailboxKind::BoundedControlAware] {
    let name = format!("{kind:?}");
    let mut fixture = Fixture::new(kind);
    let receiver = fixture.spawn(fixture.recorder().with_mailbox(REFUSING), "receiver");
    fixture.sending(|| {
      receiver.tell(Message::from_envelope(Nameless), receiver.no_sender());
      receiver.tell("after", receiver.no_sender());
    });
    assert_eq!(noted(&fixture.record), ["started", "after"], "{name}");
    assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no message type")], "{name}");
  }
}

#[test]
fn an_actor_that_sends_goes_on_after_a_panic_of_the_receivers_queue() {
  let mut fixture = Fixture::queue(At::Enqueue);
  let receiver = fixture.spawn(fixture.recorder().with_mailbox(REFUSING), "receiver");
  let sender = fixture.spawn(fixture.recorder(), "sender");
  fixture.sending(|| {
    sender.tell(receiver, sender.no_sender());
    sender.tell("next", sender.no_sender());
  });
  assert_eq!(noted(&fixture.record), ["started", "started", "sent", "next"]);
  assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no place in the queue")]);
}

// The default queue runs nothing of the user's, but the executor that gets the
// run may. `Dispatcher.scala:152-166` catches only its rejection, so whatever
// else it throws meets the `try` of the send (`Dispatch.scala:172-179`). The
// mailbox has the scheduled bit by then, so the next message is queued.
#[test]
fn a_panic_of_the_dispatchers_executor_is_logged_for_the_receiver() {
  let throwing = Throwing::default();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(THROWING, Arc::new(throwing.clone()), Throughput::new(5));
  let mut fixture = Fixture::with_dispatchers(dispatchers);
  let receiver = fixture.spawn(fixture.recorder().with_dispatcher(THROWING), "receiver");
  fixture.sending(|| receiver.tell("before", receiver.no_sender()));
  assert_eq!(noted(&fixture.record), ["started", "before"]);
  throwing.executor.store(true, Ordering::SeqCst);
  fixture.sending(|| {
    receiver.tell("unrun", receiver.no_sender());
    receiver.tell("queued", receiver.no_sender());
  });
  throwing.executor.store(false, Ordering::SeqCst);
  assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no thread for the run")]);
}

// The interceptor of `ActorModelSpec` overrides `dispatch`, so it runs inside
// the `try` of the send, before the queue gets the message.
#[test]
fn a_panic_of_the_dispatchers_interceptor_is_logged_for_the_receiver_and_the_mailbox_goes_on() {
  let throwing = Throwing::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(THROWING, Arc::new(throwing.clone()), Throughput::new(5))
    .with_interceptor(THROWING, Arc::new(throwing.clone()));
  let mut fixture = Fixture::with_dispatchers(dispatchers);
  let receiver = fixture.spawn(fixture.recorder().with_dispatcher(THROWING), "receiver");
  fixture.sending(|| receiver.tell("before", receiver.no_sender()));
  throwing.interceptor.store(true, Ordering::SeqCst);
  fixture.sending(|| receiver.tell("intercepted", receiver.no_sender()));
  throwing.interceptor.store(false, Ordering::SeqCst);
  fixture.sending(|| receiver.tell("after", receiver.no_sender()));
  assert_eq!(noted(&fixture.record), ["started", "before", "after"]);
  assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no message today")]);
}

// `Mailboxes.scala:54-55`: the send goes to the dead letters, inside the `try`
// of the stopped cell.
#[test]
fn a_panic_in_the_dead_letters_is_logged_for_the_stopped_receiver() {
  let mut fixture = Fixture::queue(At::Enqueue);
  let receiver = fixture.spawn(fixture.recorder(), "receiver");
  fixture.sending(|| receiver.tell(PoisonPill, receiver.no_sender()));
  fixture.sending(|| receiver.tell(Message::from_envelope(Nameless), receiver.no_sender()));
  assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no message type")]);
}

// `DeathWatch.scala:100-116`: the watcher tells itself `Terminated`, and a send
// that fails there does not fail the watcher.
#[test]
fn a_watcher_goes_on_when_its_queue_panics_for_the_terminated_notice() {
  for at in [At::Classify, At::Enqueue] {
    let mut fixture = Fixture::queue(at);
    let watched = fixture.spawn(fixture.recorder(), "watched");
    let record = Arc::clone(&fixture.record);
    let props = Props::new(move || Watcher(Arc::clone(&record))).with_mailbox(REFUSING);
    let watcher = fixture.spawn(props, "watcher");
    fixture.sending(|| watcher.tell(watched.clone(), watcher.no_sender()));
    fixture.sending(|| watched.tell(PoisonPill, watched.no_sender()));
    fixture.sending(|| watcher.tell("after", watcher.no_sender()));
    assert_eq!(noted(&fixture.record), ["started", "after"], "{at:?}");
    assert_eq!(noted(&fixture.errors.0), [swallowed("watcher", "no place in the queue")], "{at:?}");
  }
}

// The report goes to the event stream, and a subscriber whose own queue panics
// for it is reported inside that report, which ends on the standard output
// (`AbstractDispatcher.scala:70-102`).
#[test]
fn a_subscriber_whose_queue_panics_for_the_report_does_not_report_without_end() {
  let mut fixture = Fixture::queue(At::Enqueue);
  let subscriber = fixture.spawn(fixture.recorder().with_mailbox(REFUSING), "subscriber");
  assert!(fixture.system.event_stream().subscribe(Some(subscriber.clone()), EventClass::of::<Error>()));
  fixture.sending(|| {
    subscriber.tell(Unqueueable, subscriber.no_sender());
    subscriber.tell("after", subscriber.no_sender());
  });
  assert_eq!(noted(&fixture.record), ["started", "after"]);
}

// `AbstractDispatcher.scala:70-102`: a report that is made while another one of
// the same thread is published goes to the standard output. The next failure is
// published again.
#[test]
fn a_sink_that_sends_to_the_failing_queue_does_not_report_without_end() {
  for at in [At::Classify, At::Enqueue] {
    let mut fixture = Fixture::queue(at);
    let receiver = fixture.spawn(fixture.recorder().with_mailbox(REFUSING), "receiver");
    let errors = Record::default();
    let sink = Forwarding { errors: Errors(Arc::clone(&errors)), target: receiver.clone() };
    fixture.system.set_event_sink(Arc::new(sink));
    for reports in 1..=2 {
      fixture.sending(|| receiver.tell(Unqueueable, receiver.no_sender()));
      assert_eq!(noted(&errors), vec![swallowed("receiver", "no place in the queue"); reports], "{at:?}");
    }
    fixture.sending(|| receiver.tell("after", receiver.no_sender()));
    assert_eq!(noted(&fixture.record), ["started", "after"], "{at:?}");
  }
}

// What is sent before the guardian has started the actor waits in the `UnstartedCell`.
// `replaceWith` sends each of these messages with `cell.sendMessage`, so each one has a
// `try` of its own (`RepointableActorRef.scala:224-250`, `Dispatch.scala:172-179`).
#[test]
fn a_held_message_that_the_queue_refuses_with_a_panic_costs_no_start() {
  for at in [At::Classify, At::Enqueue] {
    let mut fixture = Fixture::queue(at);
    let props = fixture.recorder().with_mailbox(REFUSING);
    let receiver = fixture.system.actor_of_named(props, "receiver").expect("a free name");
    fixture.sending(|| send_around_a_refusal(&receiver, Unqueueable));
    fixture.sending(|| receiver.tell("after", receiver.no_sender()));
    assert_eq!(noted(&fixture.record), ["started", "before", "behind", "last", "after"], "{at:?}");
    assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no place in the queue")], "{at:?}");
  }
}

// Each failed send has its own report, and none of them ends the move.
#[test]
fn each_held_message_that_the_queue_refuses_has_its_own_report() {
  let mut fixture = Fixture::queue(At::Enqueue);
  let props = fixture.recorder().with_mailbox(REFUSING);
  let receiver = fixture.system.actor_of_named(props, "receiver").expect("a free name");
  fixture.sending(|| {
    receiver.tell(Unqueueable, receiver.no_sender());
    receiver.tell("between", receiver.no_sender());
    receiver.tell(Unqueueable, receiver.no_sender());
  });
  assert_eq!(noted(&fixture.record), ["started", "between"]);
  assert_eq!(noted(&fixture.errors.0), vec![swallowed("receiver", "no place in the queue"); 2]);
}

// The cell of a router handles a management message itself (`RoutedActorCell.scala:145-150`),
// so its own queue gets it.
#[test]
fn a_held_message_that_the_queue_of_a_router_refuses_costs_no_start() {
  for at in [At::Classify, At::Enqueue] {
    let mut fixture = Fixture::queue(at);
    let router = RouterConfig::new(PoolKind::RoundRobin, 1);
    let props = fixture.recorder().with_mailbox(REFUSING).with_router(router);
    let head = fixture.system.actor_of_named(props, "router").expect("a free name");
    fixture.sending(|| send_around_a_refusal(&head, GetRoutees));
    fixture.sending(|| head.tell("after", head.no_sender()));
    assert_eq!(noted(&fixture.record), ["started", "before", "behind", "last", "after"], "{at:?}");
    assert_eq!(noted(&fixture.errors.0), [swallowed("router", "no place in the queue")], "{at:?}");
  }
}

// A child that an actor creates starts at once (`dungeon/Children.scala:321`). A router among
// them routes what it is sent, so the queue of its routee refuses the message.
#[test]
fn a_message_that_the_queue_of_a_new_child_refuses_costs_no_start() {
  for at in [At::Classify, At::Enqueue] {
    for (router, refusing) in [(None, "creator/child"), (Some(PoolKind::RoundRobin), "creator/child/$a")] {
      let mut fixture = Fixture::queue(at);
      let record = Arc::clone(&fixture.record);
      let creator = fixture.spawn(Props::new(move || Creator(Arc::clone(&record))), "creator");
      let props = fixture.recorder().with_mailbox(REFUSING);
      let props = match router {
        | Some(kind) => props.with_router(RouterConfig::new(kind, 1)),
        | None => props,
      };
      fixture.sending(|| creator.tell(props, creator.no_sender()));
      fixture.sending(|| creator.tell("next", creator.no_sender()));
      let record = noted(&fixture.record);
      assert_eq!(record, ["started", "before", "behind", "last", "the creator goes on"], "{at:?} {refusing}");
      assert_eq!(noted(&fixture.errors.0), [swallowed(refusing, "no place in the queue")], "{at:?} {refusing}");
    }
  }
}

// The members of a balancing team share the queue, and only the end of the start puts on it
// what a member has kept. The queue of the calling thread keeps the message on that thread.
#[test]
fn a_held_message_that_the_queue_of_the_dispatcher_refuses_costs_no_start() {
  for at in [At::Classify, At::Enqueue] {
    for kind in [DispatcherKind::Balancing, DispatcherKind::CallingThread] {
      let mut settings = DispatchSettings::new();
      let queue = MailboxKind::Custom(Arc::new(Factory(at)), MailboxSemantics::Unbounded);
      settings.set_dispatcher_mailbox_kind(THROWING, queue);
      let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: THROWING.into(), kind }]);
      let mut fixture = Fixture::with_setup(ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers));
      let props = fixture.recorder().with_dispatcher(THROWING);
      let receiver = fixture.system.actor_of_named(props, "receiver").expect("a free name");
      fixture.sending(|| send_around_a_refusal(&receiver, Unqueueable));
      fixture.sending(|| receiver.tell("after", receiver.no_sender()));
      let record = noted(&fixture.record);
      assert_eq!(record, ["started", "before", "behind", "last", "after"], "{at:?} {kind:?}");
      assert_eq!(noted(&fixture.errors.0), [swallowed("receiver", "no place in the queue")], "{at:?} {kind:?}");
    }
  }
}

/// Panics at the report of a failed send, and notes every other event.
struct PanickingLog(Record);

impl EventSink for PanickingLog {
  fn publish(&self, event: &dyn LogEvent) {
    let text = event.message().unwrap_or("no text");
    note(&self.0, text);
    assert!(text != TEXT, "the log handler panics");
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

// What a log handler throws at the report leaves the loop of `replaceWith`. The cell has started
// by then, and its supervisor fails (`RepointableActorRef.scala:129-131,241-249`). Message
// `before` is in the mailbox, which goes to the dead letters with the system. Nobody gets the
// two behind the failed one. A failure catcher does not keep the panic of the handler (#3991).
#[test]
fn a_log_handler_that_panics_at_the_report_keeps_the_messages_behind_it_from_being_sent() {
  let catches = || Arc::new(ChannelBoundary::new()) as Arc<dyn ShardBoundary>;
  let catches_nothing = || Arc::new(NoCatcherBoundary::new()) as Arc<dyn ShardBoundary>;
  for (at, boundary) in [
    (At::Classify, catches()),
    (At::Enqueue, catches()),
    (At::Classify, catches_nothing()),
    (At::Enqueue, catches_nothing()),
  ] {
    let mut settings = DispatchSettings::new();
    let queue = MailboxKind::Custom(Arc::new(Factory(at)), MailboxSemantics::Unbounded);
    settings.define_mailbox(REFUSING, MailboxDefinition::default()).set_mailbox_kind(REFUSING, queue);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut fixture = Fixture::with_boundary(setup, boundary);
    let log = Record::default();
    fixture.system.set_event_sink(Arc::new(PanickingLog(Arc::clone(&log))));
    let props = fixture.recorder().with_mailbox(REFUSING);
    let receiver = fixture.system.actor_of_named(props, "receiver").expect("a free name");
    send_around_a_refusal(&receiver, Unqueueable);
    fixture.system.run_until_idle();
    assert!(fixture.system.is_terminated(), "{at:?}: the guardian fails");
    assert_eq!(noted(&fixture.record), ["started"], "{at:?}");
    let log = noted(&log);
    assert_eq!(log[0], TEXT, "{at:?}: {log:?}");
    assert_eq!(log.iter().filter(|text| *text == TEXT).count(), 1, "{at:?}: {log:?}");
    let dead_letters = log.iter().filter(|text| text.contains("was not delivered")).count();
    assert_eq!(dead_letters, 1, "{at:?}: only the message before the failed one was sent: {log:?}");
  }
}
