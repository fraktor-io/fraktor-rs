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

//! What reaches an actor around its creation: a message from another thread
//! that finds the actor by its name before its creator is done, the end of its
//! parent, what comes when its dispatcher fails to register it, and what comes
//! before its parent starts it or throws it away.

use super::pooled_ticket_test::{executor_with, pooled_executor, Counter, Handling, HeldPool};
use super::*;
use crate::kernel::actor::dead_letter::{AnyDeadLetter, SuppressedDeadLetter};
use crate::kernel::actor::logging::{EventSink, LogEvent};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::dispatch::{Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::event::{EventClass, EventStreamBus};
use crate::kernel::executor::dispatcher_execution_context::DISPATCHER_LOG_SOURCE;
use crate::kernel::tests::{Rival, RivalLocks, StdLockFactory};
use alloc::boxed::Box;
use core::any::Any;

/// Pekko queues `Create` before anybody can reach the actor
/// (`dungeon/Dispatch.scala:78-115`). The actor starts first and then gets the
/// message, however early that came (#2625).
#[test]
fn a_message_sent_while_the_actor_is_being_created_arrives() {
  let (rival, pool) = (Rival::default(), HeldPool::default());
  let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
  let executor = pooled_executor("CreationWindow", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let (tree, parent, threads) = (executor.actor_tree(), executor.user_guardian().path(), pool.clone());
  *rival.lock().unwrap() = Some(Box::new(move || {
    let Some(actor) = tree.child_of(&parent, "early-bird") else { return false };
    let threads = threads.clone();
    let send_and_run = move || {
      actor.tell("message", actor.no_sender());
      while threads.run_next() {}
    };
    thread::spawn(send_and_run).join().expect("the other thread sends its message");
    true
  }));

  let received = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&received);
  executor.try_spawn_user(Props::new(move || Counter(Arc::clone(&counter))), Some("early-bird")).unwrap();
  assert!(rival.lock().unwrap().is_none(), "the other thread finds the actor before its creator is done");
  while pool.run_next() {}

  assert_eq!(received.load(Ordering::SeqCst), 1, "the actor gets the message once it has started");
}

/// Whoever runs a test actor first starts it with its handle, so nobody finds
/// one without (`CallingThreadDispatcher.scala:183-191`).
#[cfg(feature = "test-support")]
#[test]
fn a_test_actor_has_its_handle_when_others_can_find_it() {
  let (rival, pool, found_with_a_handle) = (Rival::default(), HeldPool::default(), Arc::new(Mutex::new(None)));
  let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
  let executor = pooled_executor("TestActorWindow", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let (tree, user, found) = (executor.actor_tree(), executor.user_guardian().path(), Arc::clone(&found_with_a_handle));
  *rival.lock().unwrap() = Some(Box::new(move || {
    let Some(actor) = tree.child_of(&user, "wrapped") else { return false };
    let mailbox = actor.mailbox_endpoint().expect("a test actor has a mailbox");
    *found.lock().unwrap() = Some(mailbox.cell_dispatcher_kind().is_some());
    true
  }));

  let props = Props::new(|| Counter(Arc::default()));
  executor.try_spawn_test_actor(None, props, Some("wrapped"), ActorHandle::new()).unwrap();

  assert_eq!(*found_with_a_handle.lock().unwrap(), Some(true));
}

/// Fails to register the actor named "unlucky", after a look at it.
struct FailsToRegister(fn(&ActorRef));

impl MessageDispatcherInterceptor for FailsToRegister {
  fn register(&self, actor: &ActorRef) {
    if actor.path().name() == "unlucky" {
      self.0(actor);
      std_panic::resume_unwind(Box::new("the dispatcher takes no more actors"));
    }
  }
}

/// A system with one actor that its dispatcher has failed to register.
struct FailedRegistration {
  pool: HeldPool,
  executor: Arc<Executor>,
  actor: ActorRef,
  received: Arc<AtomicUsize>,
}

impl FailedRegistration {
  /// `look` is what `register` does with the actor before it fails.
  fn new(look: fn(&ActorRef)) -> Self {
    let (pool, received) = (HeldPool::default(), Arc::new(AtomicUsize::new(0)));
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(FailsToRegister(look)));
    let locks = Arc::new(StdLockFactory);
    let executor = executor_with("FailedRegistration", &Arc::new(ChannelBoundary::new()), dispatchers, locks);
    let counter = Arc::clone(&received);
    let props = Props::new(move || Counter(Arc::clone(&counter)));
    let created =
      std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| executor.try_spawn_user(props, Some("unlucky"))));
    assert!(created.is_err(), "the failure reaches the caller");
    let actor = executor.actor_tree().child_of(&executor.user_guardian().path(), "unlucky").expect("the actor stays");
    Self { pool, executor, actor, received }
  }

  fn run_all(&self) {
    while self.pool.run_next() {}
  }
}

/// Pekko registers a new actor before it schedules its mailbox
/// (`AbstractDispatcher.scala:196-199`). A `register` that throws leaves the
/// actor with its `Create`, and the next message asks for the first run.
#[test]
fn an_actor_that_fails_to_register_starts_with_the_next_message() {
  let system = FailedRegistration::new(|_| {});
  assert!(!system.pool.run_next(), "nobody has asked for a run yet");

  system.actor.tell("message", system.actor.no_sender());
  system.run_all();

  assert_eq!(system.received.load(Ordering::SeqCst), 1, "the actor starts and gets the message");
}

/// Whoever finds the actor asks for its first run, however far its creator is.
#[test]
fn a_message_that_comes_before_the_registration_fails_starts_the_actor() {
  let system = FailedRegistration::new(|actor| actor.tell("message", actor.no_sender()));
  system.run_all();

  assert_eq!(system.received.load(Ordering::SeqCst), 1, "the actor starts and gets the message");
}

#[test]
fn a_system_ends_with_an_actor_that_failed_to_register() {
  let system = FailedRegistration::new(|_| {});

  system.executor.begin_termination();
  system.run_all();

  assert!(system.executor.is_terminated(), "the actor stops, and then the system ends");
}

/// Notes where each event comes from.
struct Sources(Arc<Mutex<Vec<String>>>);

impl EventSink for Sources {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.log_source().to_string());
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Each suspend that a child inherits asks for a run by itself
/// (`dungeon/Children.scala:339-347`, `dungeon/Dispatch.scala:151-153`), and the
/// start asks for one more. When the pool refuses them all, the dispatcher
/// reports each refusal, and the child the ones of its suspends
/// (`dungeon/Dispatch.scala:130-149`).
#[test]
fn every_inherited_suspend_asks_for_a_run_before_the_start() {
  let pool = HeldPool::default();
  let locks = Arc::new(StdLockFactory);
  let executor = pooled_executor("InheritedSuspends", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let parent = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}
  let reports = Arc::new(Mutex::new(Vec::new()));
  executor.set_event_sink(Arc::new(Sources(Arc::clone(&reports))));
  for _ in 0..2 {
    executor.mailbox_of(&parent).unwrap().suspend();
  }
  // The dispatcher offers each run twice.
  pool.next.lock().unwrap().extend((0..6).map(|_| Handling::Refuse));

  let child = executor.spawn_named_child(&parent, Props::new(|| Counter(Arc::default())), "child").unwrap();

  let (dispatcher, child) = (DISPATCHER_LOG_SOURCE, child.path().to_string());
  assert_eq!(*reports.lock().unwrap(), [dispatcher, &child, dispatcher, &child, dispatcher]);
  assert!(!pool.run_next(), "the pool has refused every run");
}

/// The cell of the child catches what its suspend throws
/// (`dungeon/Dispatch.scala:151-153`), so the creator goes on. The mailbox stays
/// scheduled (`dispatch/Dispatcher.scala:146-171`), and nothing ever runs it.
/// Here the start asks the pool once more, and that run does not create the
/// actor either (#2568).
#[test]
fn a_pool_that_panics_for_an_inherited_suspend_does_not_fail_the_creator() {
  let pool = HeldPool::default();
  let locks = Arc::new(StdLockFactory);
  let executor = pooled_executor("PanickingSuspend", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let parent = executor.try_spawn_user(Props::new(|| Counter(Arc::default())), None).unwrap();
  while pool.run_next() {}
  let reports = Arc::new(Mutex::new(Vec::new()));
  executor.set_event_sink(Arc::new(Sources(Arc::clone(&reports))));
  executor.mailbox_of(&parent).unwrap().suspend();
  let no_thread = || std_panic::resume_unwind(Box::new("the pool has no thread"));
  pool.next.lock().unwrap().push_back(Handling::Call(Box::new(no_thread)));
  let created = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&created);
  let props = Props::new(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    Counter(Arc::default())
  });

  let child = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    executor.spawn_named_child(&parent, props, "child").expect("a free name")
  }));

  let child = child.expect("the panic stays with the child");
  assert_eq!(*reports.lock().unwrap(), [child.path().to_string()]);
  while pool.run_next() {}
  executor.begin_termination();
  while pool.run_next() {}
  assert!(executor.is_terminated(), "the system ends with the child");
  assert_eq!(created.load(Ordering::SeqCst), 0, "nothing creates the actor");
}

/// Creates an actor through each entry of `/user`, one started at once and one
/// that waits for the turn of `/user`, each with and without another child of
/// `/user`. Another thread stops `/user` as soon as `now` finds the time right
/// and the creator holds no lock, and runs what that brings. Returns whether the
/// actor was created.
fn create_while_user_stops(now: fn(&SharedTables, &ActorPath) -> bool) -> [bool; 4] {
  type Entry = fn(&Executor, Props) -> Result<ActorRef, ActorCreationError>;
  let start: Entry = |executor, props| executor.try_spawn_user(props, Some("latecomer"));
  let attach: Entry = |executor, props| executor.try_attach_user(props, Some("latecomer"));
  [(start, false), (start, true), (attach, false), (attach, true)].map(|(create, has_another_child)| {
    let (rival, pool) = (Rival::default(), HeldPool::default());
    let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
    let executor = pooled_executor("UserStops", &Arc::new(ChannelBoundary::new()), &pool, locks);
    if has_another_child {
      executor.try_spawn_user(Props::new(|| Counter(Arc::default())), Some("another")).unwrap();
    }
    while pool.run_next() {}
    let (system, threads) = (Arc::downgrade(&executor), pool.clone());
    *rival.lock().unwrap() = Some(Box::new(move || {
      let system = system.upgrade().expect("the creator runs its system");
      let user = system.user_guardian().clone();
      if !now(&system, &user.path()) {
        return false;
      }
      let threads = threads.clone();
      let stop_and_run = move || {
        system.stop(&user);
        while threads.run_next() {}
      };
      thread::spawn(stop_and_run).join().expect("the other thread stops `/user`");
      true
    }));

    let created = Executor::lend(&executor, |executor| create(executor, Props::new(|| Counter(Arc::default()))));
    assert!(rival.lock().unwrap().is_none(), "`/user` stops before the creator is done");
    while pool.run_next() {}

    assert!(executor.is_terminated(), "the system ends behind `/user`; the actor was created: {}", created.is_ok());
    created.is_ok()
  })
}

/// A reserved name is no child (`dungeon/ChildrenContainer.scala:62-74`), so a
/// parent that stops does not wait for it. The creation is refused.
#[test]
fn a_parent_that_stops_does_not_wait_for_a_reserved_name() {
  let is_reserved = |system: &SharedTables, user: &ActorPath| system.actor_tree().has_child_name(user, "latecomer");
  assert_eq!(create_while_user_stops(is_reserved), [false; 4]);
}

#[test]
fn a_parent_that_stops_takes_a_child_with_it_that_has_not_started_yet() {
  let is_found = |system: &SharedTables, user: &ActorPath| system.actor_tree().child_of(user, "latecomer").is_some();
  assert_eq!(create_while_user_stops(is_found), [true; 4]);
}

/// Pekko makes the cell with its `Create` when the parent starts the child, and
/// then replays what has waited (`RepointableActorRef.scala:112-142`, `:224-250`).
#[test]
fn a_parent_puts_create_ahead_of_what_its_child_has_got() {
  let pool = HeldPool::default();
  let locks = Arc::new(StdLockFactory);
  let executor = pooled_executor("WaitingChild", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  while pool.run_next() {}
  let strategy = SupervisorStrategy::default_strategy();
  let child = executor.try_spawn_child_from_weak(&parent, Props::new(|| Guardian), Some("child"), strategy).unwrap();
  executor.send_system(&child, SystemMessage::Suspend);
  let mailbox = executor.mailbox_of(&child).unwrap();
  assert!(matches!(mailbox.queued_system_messages().as_slice(), [SystemMessage::Suspend]), "no `Create` yet");

  assert!(pool.run_next(), "the parent takes `Supervise`");

  assert!(matches!(mailbox.queued_system_messages().as_slice(), [SystemMessage::Create, SystemMessage::Suspend]));
}

/// The parent has not made a `Create` for a child that it throws away, so only
/// what others have sent becomes a dead letter.
#[test]
fn an_actor_thrown_away_unstarted_sends_no_create_to_dead_letters() {
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "ThrownAway")));
  let executor = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let bus = EventStreamBus::new();
  executor.set_dead_letter_bus(bus.downgrade());
  let letters = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&letters);
  let collector = executor.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
    let letter = AnyDeadLetter::from_message(&message).expect("a dead letter");
    let text = match letter.message().downcast_ref::<SystemMessage>() {
      | Some(system) => format!("{system:?}"),
      | None => String::from("a normal message"),
    };
    seen.lock().unwrap().push((letter.recipient().clone(), text));
  });
  bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
  bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  executor.stop(&parent);
  let strategy = SupervisorStrategy::default_strategy();
  let child = executor.try_spawn_child_from_weak(&parent, Props::new(|| Guardian), Some("child"), strategy).unwrap();
  executor.send_system(&child, SystemMessage::Suspend);
  child.tell("message", executor.dead_letters());
  executor.run_until_idle();

  assert!(!executor.has_entry(&child), "the stopping parent throws the child away");
  let letters = letters.lock().unwrap();
  let of_the_child: Vec<&str> = letters.iter().filter(|(to, _)| *to == child).map(|(_, text)| text.as_str()).collect();
  assert_eq!(of_the_child, ["Suspend", "a normal message"], "of all letters {letters:?}");
}
