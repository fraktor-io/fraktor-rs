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
//! that finds the actor by its name before its creator is done, its start by its
//! parent, the end of its parent, what comes when its dispatcher fails to register
//! it, and what comes before its parent starts it or throws it away.

use super::pooled_ticket_test::{
  executor_not_started, executor_under, executor_with, pooled_executor, Counter, Handling, HeldPool,
};
use super::*;
use crate::kernel::actor::dead_letter::{AnyDeadLetter, SuppressedDeadLetter};
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::setup::ActorSystemSetup;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::dispatch::{Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::event::{EventClass, EventStreamBus};
use crate::kernel::executor::dispatcher_execution_context::DISPATCHER_LOG_SOURCE;
use crate::kernel::routing::management::AdjustPoolSize;
use crate::kernel::routing::router_config::{GroupRouterConfig, PoolKind, RouterConfig};
use crate::kernel::routing::{Resizer, Routee};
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
  let (parent, threads) = (executor.user_guardian().clone(), pool.clone());
  *rival.lock().unwrap() = Some(Box::new(move || {
    let Some(actor) = parent.child_by_name("early-bird") else { return false };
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

/// The parent has got the `Supervise` of its child when others can find the
/// child (`RepointableActorRef.scala:95-104`, `dungeon/Children.scala:348`). One of
/// them stops the parent at once, and the child still starts before it stops.
#[test]
fn a_child_that_others_find_starts_before_its_parent_stops() {
  let (rival, pool) = (Rival::default(), HeldPool::default());
  let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
  let executor = pooled_executor("FoundChild", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  while pool.run_next() {}
  let (system, above, threads) = (Arc::downgrade(&executor), parent.clone(), pool.clone());
  *rival.lock().unwrap() = Some(Box::new(move || {
    let system = system.upgrade().expect("the creator runs its system");
    if above.child_by_name("child").is_none() {
      return false;
    }
    let (above, threads) = (above.clone(), threads.clone());
    let stop_and_run = move || {
      system.stop(&above);
      while threads.run_next() {}
    };
    thread::spawn(stop_and_run).join().expect("the other thread stops the parent");
    true
  }));
  let created = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&created);
  let props = Props::new(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    Guardian
  });

  let strategy = SupervisorStrategy::default_strategy();
  let child = executor.try_spawn_child_from_weak(&parent, props, Some("child"), strategy).unwrap();
  assert!(rival.lock().unwrap().is_none(), "the parent stops before the creator is done");
  while pool.run_next() {}

  assert_eq!(created.load(Ordering::SeqCst), 1, "the child has started");
  assert!(!executor.has_entry(&child), "the child has stopped with its parent");
}

/// A router has its routees before it starts (`routing/RoutedActorCell.scala:114-128`).
/// Its parent may start it, and others may use it, before its creator goes on.
#[test]
fn a_router_that_its_parent_starts_at_once_has_its_routees() {
  for is_pool in [false, true] {
    let (rival, pool, received) = (Rival::default(), HeldPool::default(), Arc::new(AtomicUsize::new(0)));
    let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
    let executor = pooled_executor("EarlyRouter", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let counter = Arc::clone(&received);
    let routee = Props::new(move || Counter(Arc::clone(&counter)));
    let router = if is_pool {
      routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 1))
    } else {
      executor.try_spawn_user(routee, Some("routee")).unwrap();
      let paths = vec![String::from("/user/routee")];
      Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, paths))
    };
    let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
    while pool.run_next() {}
    let (above, threads) = (parent.clone(), pool.clone());
    *rival.lock().unwrap() = Some(Box::new(move || {
      if threads.held() == 0 {
        return false;
      }
      let threads = threads.clone();
      let supervise = move || threads.run_next();
      assert!(thread::spawn(supervise).join().expect("the parent starts the router"));
      let router = above.child_by_name("router").expect("the parent has put the router in its place");
      router.tell("message", router.no_sender());
      true
    }));

    let strategy = SupervisorStrategy::default_strategy();
    executor.try_spawn_child_from_weak(&parent, router, Some("router"), strategy).unwrap();
    assert!(rival.lock().unwrap().is_none(), "the router starts before its creator is done");
    while pool.run_next() {}

    assert_eq!(received.load(Ordering::SeqCst), 1, "the routee gets the message, of a pool: {is_pool}");
  }
}

/// Whoever runs a test actor first starts it with its handle, so nobody finds
/// one without (`CallingThreadDispatcher.scala:183-191`).
#[cfg(feature = "test-support")]
#[test]
fn a_test_actor_has_its_handle_when_others_can_find_it() {
  let (rival, pool, found_with_a_handle) = (Rival::default(), HeldPool::default(), Arc::new(Mutex::new(None)));
  let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
  let executor = pooled_executor("TestActorWindow", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let (user, found) = (executor.user_guardian().clone(), Arc::clone(&found_with_a_handle));
  *rival.lock().unwrap() = Some(Box::new(move || {
    let Some(actor) = user.child_by_name("wrapped") else { return false };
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

/// A system whose default dispatcher runs on the pool and fails to register the
/// actor named "unlucky". `look` is what it does with the actor before.
fn system_that_fails_to_register(look: fn(&ActorRef)) -> (HeldPool, Arc<Executor>) {
  let pool = HeldPool::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
    .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(FailsToRegister(look)));
  let locks = Arc::new(StdLockFactory);
  let executor = executor_with("FailedRegistration", &Arc::new(ChannelBoundary::new()), dispatchers, locks);
  while pool.run_next() {}
  (pool, executor)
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
    let (pool, executor) = system_that_fails_to_register(look);
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let props = Props::new(move || Counter(Arc::clone(&counter)));
    let created =
      std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| executor.try_spawn_user(props, Some("unlucky"))));
    assert!(created.is_err(), "the failure reaches the caller");
    let actor = executor.user_guardian().child_by_name("unlucky").expect("the actor stays");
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

/// Notes the names of the actors a dispatcher registers.
struct Registered(Arc<Mutex<Vec<String>>>);

impl MessageDispatcherInterceptor for Registered {
  fn register(&self, actor: &ActorRef) {
    self.0.lock().unwrap().push(actor.path().name().to_string());
  }
}

/// A system whose default dispatcher runs on the pool and notes whom it
/// registers. `guardian` is `/user`, if there is one.
fn system_that_notes_registrations(guardian: Option<Props>) -> (HeldPool, Arc<Executor>, Arc<Mutex<Vec<String>>>) {
  let (pool, registered) = (HeldPool::default(), Arc::new(Mutex::new(Vec::new())));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
    .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(Registered(Arc::clone(&registered))));
  let (boundary, locks) = (Arc::new(ChannelBoundary::new()), Arc::new(StdLockFactory));
  let executor = executor_under(guardian, "Registration", &boundary, dispatchers, locks);
  (pool, executor, registered)
}

/// The guardian that a system is given starts with its system
/// (`ActorRefProvider.scala:565-591`), and its dispatcher registers it then.
#[test]
fn a_dispatcher_registers_a_given_guardian() {
  let (_pool, _executor, registered) = system_that_notes_registrations(Some(Props::new(|| Guardian)));

  assert_eq!(*registered.lock().unwrap(), ["user"]);
}

/// A dispatcher registers an actor as the actor starts
/// (`dispatch/AbstractDispatcher.scala:196-199`). A child that its parent starts does
/// so in the turn of the parent (`RepointableActorRef.scala:112-142`).
#[test]
fn a_dispatcher_registers_a_child_when_the_child_starts() {
  let (pool, executor, registered) = system_that_notes_registrations(None);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), Some("parent")).unwrap();
  while pool.run_next() {}

  let strategy = SupervisorStrategy::default_strategy();
  executor.try_spawn_child_from_weak(&parent, Props::new(|| Guardian), Some("later"), strategy).unwrap();
  assert_eq!(*registered.lock().unwrap(), ["parent"], "the child waits for its parent");
  assert!(pool.run_next(), "the parent takes `Supervise`");
  assert_eq!(*registered.lock().unwrap(), ["parent", "later"]);

  executor.spawn_named_child(&parent, Props::new(|| Guardian), "now").unwrap();
  assert_eq!(*registered.lock().unwrap(), ["parent", "later", "now"], "nobody has run the child yet");
}

/// Makes the pool panic as it is asked for the next run.
fn panic_at_the_next_run(pool: &HeldPool) {
  let no_thread = || std_panic::resume_unwind(Box::new("the pool has no thread"));
  pool.next.lock().unwrap().push_back(Handling::Call(Box::new(no_thread)));
}

/// Children whose start panics: `register` does, for an actor and for a pool that
/// has made its routee by then, or the executor that is asked for the first run.
fn children_that_fail_to_start() -> [(&'static str, Props); 3] {
  let pool = Props::new(|| Guardian).with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  [("unlucky", Props::new(|| Guardian)), ("unlucky", pool), ("without-a-thread", Props::new(|| Guardian))]
}

/// A start that throws in the turn of the parent fails the parent
/// (`ActorCell.scala:541-544`). The child stays in its parent and has not started
/// (`RepointableActorRef.scala:129-131`), and the parent waits for it no more than
/// Pekko's does (`dungeon/Children.scala:132-146`).
#[test]
fn a_child_that_fails_to_start_fails_the_parent_that_starts_it() {
  for (name, props) in children_that_fail_to_start() {
    let (pool, executor) = system_that_fails_to_register(|_| {});
    let (_bus, letters) = collect_dead_letters(&executor);
    let created = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&created);
    let above = Props::new(move || {
      counter.fetch_add(1, Ordering::SeqCst);
      Guardian
    });
    let parent = executor.try_spawn_user(above, None).unwrap();
    while pool.run_next() {}

    let strategy = SupervisorStrategy::default_strategy();
    let child = executor.try_spawn_child_from_weak(&parent, props, Some(name), strategy);
    let child = child.expect("the creator does not see the failure");
    if name != "unlucky" {
      panic_at_the_next_run(&pool);
    }
    while pool.run_next() {}

    assert_eq!(created.load(Ordering::SeqCst), 2, "the parent of {name} has restarted");
    assert_eq!(parent.child_by_name(name), Some(child.clone()), "the child stays");
    assert!(!executor.mailbox_of(&child).unwrap().is_started(), "{name} has not started");

    executor.stop(&parent);
    while pool.run_next() {}
    // `Terminate` waits in the unstarted child for ever (`RepointableActorRef.scala:292-304`).
    assert!(!executor.has_entry(&parent) && !child.mailbox_is_closed(), "only the parent goes");
    assert_eq!(texts_of(&letters, &child), Vec::<String>::new(), "{name} keeps what it was sent");
    executor.begin_termination();
    while pool.run_next() {}
    assert!(executor.is_terminated(), "nothing holds the end of the system up");
  }
}

/// A deferred router keeps its unstarted endpoint until `cell.start()` returns
/// (`RepointableActorRef.scala:121-123`). If `register` panics, messages sent
/// during `register` or after it stay buffered in the unstarted mailbox instead
/// of reaching the routees.
#[test]
fn a_deferred_router_that_fails_to_register_keeps_messages_buffered() {
  let (pool, executor) = system_that_fails_to_register(|actor| actor.tell("during-register", actor.no_sender()));
  let (_bus, letters) = collect_dead_letters(&executor);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  while pool.run_next() {}

  let received = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&received);
  let router_props =
    Props::new(move || Counter(Arc::clone(&counter))).with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  let strategy = SupervisorStrategy::default_strategy();
  let router = executor.try_spawn_child_from_weak(&parent, router_props, Some("unlucky"), strategy).unwrap();
  while pool.run_next() {}

  assert!(!executor.mailbox_of(&router).unwrap().is_started(), "the router has not started");
  router.tell("after-panic", router.no_sender());
  while pool.run_next() {}
  assert_eq!(received.load(Ordering::SeqCst), 0, "no message escapes to the routees");

  executor.stop(&parent);
  while pool.run_next() {}
  assert_eq!(executor.mailbox_of(&router).unwrap().number_of_messages(), 2, "the unstarted router keeps both messages");
  assert_eq!(texts_of(&letters, &router), Vec::<String>::new(), "nothing goes to dead letters");
  executor.begin_termination();
  while pool.run_next() {}
  assert!(executor.is_terminated(), "nothing holds the end of the system up");
}

/// `/` stops a guardian that fails (`ActorRefProvider.scala:525-529`), and the
/// system ends behind `/user`.
#[test]
fn an_actor_that_fails_to_start_in_the_turn_of_user_ends_the_system() {
  for (name, props) in children_that_fail_to_start() {
    let (pool, executor) = system_that_fails_to_register(|_| {});

    let actor = executor.try_attach_user(props, Some(name));
    assert!(actor.is_ok(), "the creator does not see the failure");
    assert!(!executor.is_terminated());
    if name != "unlucky" {
      panic_at_the_next_run(&pool);
    }
    while pool.run_next() {}

    assert!(executor.is_terminated(), "`/user` has failed with {name}");
  }
}

/// `/` is an actor with its own mailbox (`ActorRefProvider.scala:544`), so a
/// child attached below `/` starts in `/`'s turn (`Supervise`) and a start
/// failure fails `/` -> `BubbleWalker` stops `/`.
#[test]
fn an_actor_below_the_root_that_fails_to_start_leaves_nothing_behind() {
  for (name, props) in children_that_fail_to_start() {
    let (pool, executor) = system_that_fails_to_register(|_| {});
    let (root, strategy) = (executor.root_guardian().clone(), SupervisorStrategy::default_strategy());
    let child = executor
      .try_spawn_child_from_weak(&root, props, Some(name), strategy)
      .expect("attaching below / queues Supervise asynchronously");
    if name != "unlucky" {
      panic_at_the_next_run(&pool);
    }
    while pool.run_next() {}

    assert!(executor.bubble_walker.has_failed(), "`/` failed when starting {name}");
    assert!(!executor.mailbox_of(&child).is_some_and(|mb| mb.is_started()), "{name} never started");
    executor.force_release();
    assert!(executor.is_terminated(), "forced release closes the root-failed system");
  }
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

  let result = executor.spawn_named_child(&parent, Props::new(|| Counter(Arc::default())), "child");
  assert!(matches!(result, Err(ActorCreationError::RejectedExecution(_))), "expected RejectedExecution: {result:?}");
  let child = parent.children_hub().and_then(|hub| hub.child("child")).expect("child stays registered");

  let (dispatcher, child) = (DISPATCHER_LOG_SOURCE, child.path().to_string());
  assert_eq!(*reports.lock().unwrap(), [dispatcher, &child, dispatcher, &child, dispatcher]);
  assert!(!pool.run_next(), "the pool has refused every run");
}

/// The cell of the child catches what its suspend throws
/// (`dungeon/Dispatch.scala:151-153`), so the creator goes on. The mailbox stays
/// scheduled (`dispatch/Dispatcher.scala:146-171`), so the subsequent `start()`
/// asks the pool for nothing (even if another panic is queued on the pool) and
/// nothing ever runs the child (#2440, #2568).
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
  panic_at_the_next_run(&pool);
  // Queue a second panic to prove `start()` / `Mailbox::attach` does not ask
  // the pool again once the inherited suspend left the mailbox scheduled.
  panic_at_the_next_run(&pool);
  let created = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&created);
  let props = Props::new(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    Counter(Arc::default())
  });

  let child = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
    executor.spawn_named_child(&parent, props, "child").expect("a free name")
  }));

  let child = child.expect("the panic stays with the child and start() asks the pool for nothing");
  assert_eq!(*reports.lock().unwrap(), [child.path().to_string()]);
  assert_eq!(pool.next.lock().unwrap().len(), 1, "start() must not consume the second queued pool action");
  assert!(
    executor.mailbox_of(&child).unwrap().status_for_replay().is_scheduled(),
    "mailbox must remain scheduled after executor panic"
  );
  pool.next.lock().unwrap().clear();
  while pool.run_next() {}
  assert_eq!(created.load(Ordering::SeqCst), 0, "nothing creates the actor");
  executor.begin_termination();
  while pool.run_next() {}
  assert!(!executor.is_terminated(), "the permanently scheduled child keeps its parent waiting as in Pekko");
  assert_eq!(created.load(Ordering::SeqCst), 0, "nothing creates the actor");
}

/// What the pool throws leaves the start of the guardian, and there is no system
/// then (`ActorRefProvider.scala:589`, `dungeon/Dispatch.scala:130-134`). The
/// mailbox stays scheduled (`dispatch/Dispatcher.scala:146-171`), so nothing ever
/// runs or creates the guardian (#2440).
#[test]
fn a_guardian_that_its_dispatcher_cannot_start_is_never_created() {
  let (pool, created) = (HeldPool::default(), Arc::new(AtomicUsize::new(0)));
  let counter = Arc::clone(&created);
  let guardian = Props::new(move || {
    counter.fetch_add(1, Ordering::SeqCst);
    Counter(Arc::default())
  });
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let (boundary, locks) = (Arc::new(ChannelBoundary::new()), Arc::new(StdLockFactory));
  let executor = executor_not_started(Some(guardian), "GuardianWithoutThread", &boundary, setup, locks);
  let no_thread = || std_panic::resume_unwind(Box::new("the pool has no thread"));
  // The pool runs `/` too, which starts before `/user`.
  pool.next.lock().unwrap().extend([Handling::Keep, Handling::Call(Box::new(no_thread))]);

  let started = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| executor.start_guardians()));

  assert!(started.is_err(), "the panic reaches whoever starts the system");
  let guardian_mailbox = executor.mailbox_of(executor.user_guardian()).expect("guardian mailbox exists");
  assert!(guardian_mailbox.status_for_replay().is_scheduled(), "guardian mailbox stays scheduled after panic");
  executor.begin_termination();
  while pool.run_next() {}
  assert!(!executor.is_terminated(), "nothing ever runs the permanently scheduled guardian");
  assert_eq!(created.load(Ordering::SeqCst), 0, "nothing creates the guardian");
}

/// Creates an actor through each entry of `/user`, one started at once and one
/// that waits for the turn of `/user`, each with and without another child of
/// `/user`. Another thread stops `/user` as soon as `now` finds the time right
/// and the creator holds no lock, and runs what that brings if it `goes_on`.
/// Returns whether the actor was created.
fn create_while_user_stops(now: fn(&SharedTables, &ActorRef) -> bool, goes_on: bool) -> [bool; 4] {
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
      if !now(&system, &user) {
        return false;
      }
      let threads = threads.clone();
      let stop_and_run = move || {
        system.stop(&user);
        while goes_on && threads.run_next() {}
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

fn is_reserved(_system: &SharedTables, user: &ActorRef) -> bool {
  user.children_hub().is_some_and(|hub| hub.has_child_name("latecomer"))
}

/// A reserved name is no child (`dungeon/ChildrenContainer.scala:62-74`), so a
/// parent that stops does not wait for it. The system has ended when the creation
/// goes on, and refuses it.
#[test]
fn a_parent_that_stops_does_not_wait_for_a_reserved_name() {
  assert_eq!(create_while_user_stops(is_reserved, true), [false; 4]);
}

/// While `/user` has only received `Terminate` in its mailbox and has not yet
/// run that turn (`goes_on == false`), its container is not yet in
/// `Terminating` (`Children.scala:313`), so every top-level creation succeeds
/// and is then stopped when `/user` processes `Terminate`.
#[test]
fn a_parent_that_has_only_begun_to_stop_takes_an_actor_it_would_start_later() {
  assert_eq!(create_while_user_stops(is_reserved, false), [true, true, true, true]);
}

#[test]
fn a_parent_that_stops_takes_a_child_with_it_that_has_not_started_yet() {
  let is_found = |_system: &SharedTables, user: &ActorRef| user.child_by_name("latecomer").is_some();
  assert_eq!(create_while_user_stops(is_found, true), [true; 4]);
}

/// A routee that a refused pool leaves behind goes on
/// (`routing/RoutedActorCell.scala:114-130`), and `/user` waits neither for it nor for
/// what it creates. The routee may be left at any moment while it creates a
/// child (#2651).
#[test]
fn a_system_ends_when_an_actor_is_left_behind_while_it_creates_a_child() {
  type Create = fn(&Executor, &ActorRef);
  let at_once: Create = |executor, parent| {
    executor.spawn_named_child(parent, Props::new(|| Guardian), "late").unwrap();
  };
  let later: Create = |executor, parent| {
    let strategy = SupervisorStrategy::default_strategy();
    executor.try_spawn_child_from_weak(parent, Props::new(|| Guardian), Some("late"), strategy).unwrap();
  };
  for create in [at_once, later] {
    let moments = (0..).take_while(|moment| ends_after_leaving_the_creator(create, *moment)).count();
    assert!(moments > 1, "the creator is left before and after it has the child");
  }
}

/// Leaves the creator behind at the given moment after it has reserved the name
/// of its child. Returns `false` when the creator is done before that moment.
fn ends_after_leaving_the_creator(create: fn(&Executor, &ActorRef), moment: usize) -> bool {
  let (rival, pool) = (Rival::default(), HeldPool::default());
  let locks = Arc::new(RivalLocks(Arc::clone(&rival)));
  let executor = pooled_executor("LeftCreator", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  while pool.run_next() {}
  let (left, mut moments_before) = (parent.clone(), moment);
  *rival.lock().unwrap() = Some(Box::new(move || {
    if !left.children_hub().is_some_and(|hub| hub.has_child_name("late")) {
      return false;
    }
    if moments_before > 0 {
      moments_before -= 1;
      return false;
    }
    SharedTables::leave_running_without_parent(&left);
    true
  }));

  create(&executor, &parent);
  if rival.lock().unwrap().take().is_some() {
    return false;
  }

  executor.begin_termination();
  while pool.run_next() {}
  assert!(executor.is_terminated(), "the system ends, left at moment {moment}");
  true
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

  assert!(matches!(
    mailbox.queued_system_messages().as_slice(),
    [SystemMessage::Create { .. }, SystemMessage::Suspend]
  ));
}

/// Dead letters by their recipient: a system message, or "a normal message".
pub(super) type Letters = Arc<Mutex<Vec<(ActorRef, String)>>>;

/// Collects the dead letters of `executor` as long as the bus lives.
pub(super) fn collect_dead_letters(executor: &Executor) -> (EventStreamBus, Letters) {
  let bus = EventStreamBus::new();
  executor.set_dead_letter_bus(bus.downgrade());
  let letters = Letters::default();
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
  (bus, letters)
}

/// Returns what of `letters` was sent to `actor`.
fn texts_of(letters: &Letters, actor: &ActorRef) -> Vec<String> {
  letters.lock().unwrap().iter().filter(|(to, _)| to == actor).map(|(_, text)| text.clone()).collect()
}

/// The parent has not made a `Create` for a child that it throws away, so only
/// what others have sent becomes a dead letter.
#[test]
fn an_actor_thrown_away_unstarted_sends_no_create_to_dead_letters() {
  let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "ThrownAway")));
  let executor = Executor::new(root, Arc::new(ChannelBoundary::new()));
  let (_bus, letters) = collect_dead_letters(&executor);
  let parent = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
  executor.run_until_idle();

  executor.stop(&parent);
  let strategy = SupervisorStrategy::default_strategy();
  let child = executor.try_spawn_child_from_weak(&parent, Props::new(|| Guardian), Some("child"), strategy).unwrap();
  executor.send_system(&child, SystemMessage::Suspend);
  child.tell("message", executor.dead_letters());
  executor.run_until_idle();

  assert!(!executor.has_entry(&child), "the stopping parent throws the child away");
  assert_eq!(texts_of(&letters, &child), ["Suspend", "a normal message"]);
}

/// A plain child whose start was refused is a child like any other: the end of its
/// parent stops it (`dungeon/FaultHandling.scala:188`, `dungeon/Children.scala:132-146`).
/// Only a refused router head leaves such a routee as it is
/// (`routing/RoutedActorCell.scala:114-130`).
#[test]
fn only_a_refused_router_head_leaves_a_child_whose_start_was_refused() {
  type End = fn(&Executor, &ActorRef);
  let ends: [(&str, End, bool); 2] = [
    ("an ordinary parent", |executor, parent| executor.finalize_actor_node(parent), true),
    ("a refused head", |executor, parent| executor.abort_rejected_router_head(parent, None, None), false),
  ];
  for (who, end, is_stopped) in ends {
    let pool = HeldPool::default();
    let locks = Arc::new(StdLockFactory);
    let executor = pooled_executor("RefusedChild", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    while pool.run_next() {}
    pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);
    let refusal = executor.spawn_named_child(&parent, Props::empty(), "child");
    assert!(matches!(refusal, Err(ActorCreationError::RejectedExecution(_))), "{who}: {refusal:?}");
    let child = parent.child_by_name("child").expect("the child stays under its parent");

    end(&executor, &parent);
    while pool.run_next() {}

    assert_eq!(child.mailbox_is_closed(), is_stopped, "{who}");
    executor.force_release();
  }
}

/// Notes itself when it starts, and every message it takes.
struct Survivor {
  started: Arc<Mutex<Vec<ActorRef>>>,
  taken: Arc<AtomicUsize>,
}

impl Actor for Survivor {
  fn pre_start(&mut self, context: &mut ActorContext) -> Result<(), ActorError> {
    self.started.lock().unwrap().push(context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext, _message: Message) -> Result<(), ActorError> {
    self.taken.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Where a resizer fails the start of its pool.
#[derive(Clone, Copy, PartialEq)]
enum FailsAt {
  TimeCheck,
  /// It sends its pool a message first.
  Resize,
  /// It asks for one more routee, which the executor refuses.
  AddedRoutee,
  /// It sends its pool a message, and fails when the pool routes it.
  HeldMessage,
}

struct FailingResizer {
  at: FailsAt,
}

impl Resizer for FailingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if self.at == FailsAt::TimeCheck || message_counter > 0 {
      return Err(ActorError::message("the resizer fails (expected)"));
    }
    Ok(true)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    match self.at {
      | FailsAt::AddedRoutee => return Ok(1),
      | FailsAt::Resize | FailsAt::HeldMessage => {
        // `makeChild` files the pool only after its start (`dungeon/Children.scala:330-338`),
        // so its routees are the way to it.
        let Some(Routee::ActorRef(routee)) = current_routees.first() else {
          panic!("the pool has a routee while it starts: {current_routees:?}");
        };
        let pool = routee.actor_node().and_then(|node| node.parent().upgrade()).expect("the head of the routee");
        pool.tell("held", pool.no_sender());
      },
      | FailsAt::TimeCheck => {},
    }
    if self.at == FailsAt::Resize {
      return Err(ActorError::message("the resizer fails (expected)"));
    }
    Ok(0)
  }
}

/// `RoutedActorCell.start` makes the routees, runs `preSuperStart` and starts the head
/// (`routing/RoutedActorCell.scala:114-130`). Whichever of these fails, nobody stops the
/// routees made before: `ActorRefProvider.scala:756-761` only wraps the failure (#3031).
#[test]
fn a_pool_that_fails_partway_through_its_start_leaves_its_routees_running() {
  use Handling::{Keep, Refuse};
  let second_ticket_is_refused = || vec![Keep, Refuse, Refuse];
  let failures = [
    ("a later routee", 2, None, second_ticket_is_refused()),
    ("the time check of the resizer", 1, Some(FailsAt::TimeCheck), vec![]),
    ("the resize", 1, Some(FailsAt::Resize), vec![]),
    ("a routee that the resizer adds", 1, Some(FailsAt::AddedRoutee), second_ticket_is_refused()),
    ("a message that waited for the start", 1, Some(FailsAt::HeldMessage), vec![]),
    ("the head", 1, None, second_ticket_is_refused()),
  ];
  for (what, size, fails_at, tickets) in failures {
    let pool = HeldPool::default();
    let locks = Arc::new(StdLockFactory);
    let executor = pooled_executor("PartlyStarted", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    while pool.run_next() {}
    let (started, taken) = (Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)));
    let (notes, count) = (Arc::clone(&started), Arc::clone(&taken));
    let routee = Props::new(move || Survivor { started: Arc::clone(&notes), taken: Arc::clone(&count) });
    let config = RouterConfig::new(PoolKind::RoundRobin, size);
    let config = match fails_at {
      | Some(at) => config.with_resizer(FailingResizer { at }),
      | None => config,
    };
    pool.next.lock().unwrap().extend(tickets);

    let refusal = executor.spawn_named_child(&parent, routee.with_router(config), "pool");

    assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{what}: {refusal:?}");
    assert!(parent.child_by_name("pool").is_none(), "{what}: the name is free");
    while pool.run_next() {}
    let survivors = started.lock().unwrap().clone();
    assert_eq!(survivors.len(), 1, "{what}: one routee had started");
    survivors[0].tell("message", survivors[0].no_sender());
    while pool.run_next() {}
    assert_eq!(taken.load(Ordering::SeqCst), 1, "{what}: the routee goes on");

    executor.begin_termination();
    while pool.run_next() {}
    assert!(executor.is_terminated(), "{what}: the system waits for no routee");
    assert!(survivors[0].mailbox_is_closed(), "{what}: the end of the system closes the routee");
  }
}

/// The head gets the refusal of the executor as it is, and not as a panic
/// (`dungeon/Children.scala:349`, `dungeon/Dispatch.scala:130-134`).
#[test]
fn a_routee_that_the_executor_refuses_is_refused_to_its_head_without_a_panic() {
  let pool = HeldPool::default();
  let locks = Arc::new(StdLockFactory);
  let executor = pooled_executor("RefusedRoutee", &Arc::new(ChannelBoundary::new()), &pool, locks);
  let config = RouterConfig::new(PoolKind::RoundRobin, 1);
  let head = executor.try_spawn_user(Props::empty().with_router(config), Some("pool")).unwrap();
  while pool.run_next() {}
  pool.next.lock().unwrap().extend([Handling::Refuse, Handling::Refuse]);

  let refusal = executor.spawn_pool_routee(&head, Props::empty());

  assert!(matches!(refusal, Err(ActorCreationError::RejectedExecution(_))), "{refusal:?}");
}

/// What a resizer says when it is asked for the change of the pool.
type ResizeAnswer = fn() -> Result<i32, ActorError>;

/// Ends the parent of its pool while the pool starts, alone or with the whole system, and a
/// routee before that if asked. Then it answers with `answer`.
struct EndsTheParent {
  executor: Weak<Executor>,
  parent: ActorRef,
  threads: HeldPool,
  ends_routee_first: bool,
  ends_system: bool,
  answer: ResizeAnswer,
  routee: Arc<Mutex<Option<ActorRef>>>,
}

impl Resizer for EndsTheParent {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let executor = self.executor.upgrade().expect("the creator runs its system");
    let [Routee::ActorRef(routee)] = current_routees else {
      panic!("the pool has one routee while it starts: {current_routees:?}");
    };
    *self.routee.lock().unwrap() = Some(routee.clone());
    if self.ends_routee_first {
      executor.stop(routee);
      while self.threads.run_next() {}
      assert!(routee.mailbox_is_closed(), "the routee ends before its pool is refused");
    }
    if self.ends_system {
      executor.force_release();
    } else {
      executor.stop(&self.parent);
    }
    while self.threads.run_next() {}
    assert!(self.parent.mailbox_is_closed(), "the parent ends while its pool starts");
    (self.answer)()
  }
}

/// Pekko files a pool after its start (`dungeon/Children.scala:321, 348`). A parent that has
/// ended meanwhile takes no child, so the creation is refused here, and the routees are
/// stopped. The head has watched them on its own cell. Nothing runs in that cell any more,
/// so the end of a routee reaches nobody, whether that comes before the refusal or after it
/// (#3052).
///
/// The start itself fails if the resizer does, or asks an ended system for a routee. Nobody
/// but the refused pool knows its routees then either, so the forced end closes them too.
#[test]
fn a_pool_that_its_ended_parent_does_not_take_ends_its_routees_in_silence() {
  let fails: ResizeAnswer = || Err(ActorError::message("the resizer fails (expected)"));
  let cases: [(&str, bool, bool, ResizeAnswer, bool); 8] = [
    ("the parent ends", false, false, || Ok(0), false),
    ("the routee and the parent end", true, false, || Ok(0), false),
    ("the system ends", false, true, || Ok(0), false),
    ("the routee and the system end", true, true, || Ok(0), false),
    ("the system ends, one more routee", false, true, || Ok(1), true),
    ("the routee and the system end, one more routee", true, true, || Ok(1), true),
    ("the system ends, the resizer fails", false, true, fails, true),
    ("the routee and the system end, the resizer fails", true, true, fails, true),
  ];
  for (what, ends_routee_first, ends_system, answer, start_fails) in cases {
    let pool = HeldPool::default();
    let locks = Arc::new(StdLockFactory);
    let executor = pooled_executor("NotTaken", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let (_bus, letters) = collect_dead_letters(&executor);
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    while pool.run_next() {}
    let made = Arc::new(Mutex::new(None));
    let resizer = EndsTheParent {
      executor: Arc::downgrade(&executor),
      parent: parent.clone(),
      threads: pool.clone(),
      ends_routee_first,
      ends_system,
      answer,
      routee: Arc::clone(&made),
    };
    let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);

    let refusal = executor.spawn_named_child(&parent, Props::empty().with_router(config), "pool");

    match refusal {
      | Err(ActorCreationError::Configuration(error)) if start_fails => {
        // `ActorRefProvider.scala:756-761` wraps what `makeChild` throws to the resize.
        let refused_routee = error.with_cause_ref::<ActorSpawnError, _>(Clone::clone).unwrap();
        let expected = what.ends_with("one more routee").then_some(ActorSpawnError::Terminating);
        assert_eq!(refused_routee, expected, "{what}: {error:?}");
      },
      | Err(ActorCreationError::Spawn(_)) if !start_fails => {},
      | other => panic!("{what}: {other:?}"),
    }
    let routee = made.lock().unwrap().take().expect("the pool has made its routee");
    let head = routee.actor_node().and_then(|node| node.parent().upgrade());
    while pool.run_next() {}
    assert!(routee.mailbox_is_closed(), "{what}: nobody else knows the routee, so it is closed");
    assert_eq!(letters.lock().unwrap().clone(), [], "{what}, the head: {head:?}");
  }
}

/// The user guardian starts a top-level pool in its own run, and fails with what
/// `RoutedActorCell.start` throws (`RepointableActorRef.scala:112-131`,
/// `ActorCell.scala:730-733`). That does not stop the routee made before either.
#[test]
fn a_top_level_pool_that_fails_partway_through_its_start_sends_its_routee_no_stop() {
  struct FailsAfterLook(Arc<Mutex<Vec<Routee>>>);
  impl Resizer for FailsAfterLook {
    fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
      Ok(true)
    }

    fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
      self.0.lock().unwrap().extend_from_slice(current_routees);
      Err(ActorError::message("the resizer fails (expected)"))
    }
  }

  let pool = HeldPool::default();
  let locks = Arc::new(StdLockFactory);
  let executor = pooled_executor("TopLevelPool", &Arc::new(ChannelBoundary::new()), &pool, locks);
  while pool.run_next() {}
  let made = Arc::new(Mutex::new(Vec::new()));
  let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(FailsAfterLook(Arc::clone(&made)));
  executor.try_attach_user(Props::empty().with_router(config), Some("pool")).unwrap();
  while made.lock().unwrap().is_empty() {
    assert!(pool.run_next(), "the user guardian starts the pool");
  }

  let routee = match &made.lock().unwrap()[..] {
    | [Routee::ActorRef(routee)] => routee.clone(),
    | other => panic!("one routee is made: {other:?}"),
  };
  let mailbox = executor.mailbox_of(&routee).expect("the routee has its mailbox");
  let waiting = mailbox.queued_system_messages();
  assert!(!waiting.iter().any(|message| matches!(message, SystemMessage::Terminate)), "nobody stops it: {waiting:?}");
  assert!(!mailbox.has_messages(), "nobody sends it `PoisonPill`");
}

/// Notes what it fails with, and keeps its children over a restart.
struct KeepsChildren(Arc<Mutex<Vec<Option<String>>>>);

impl Actor for KeepsChildren {
  fn receive(&mut self, _context: &mut ActorContext, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext,
    reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.0.lock().unwrap().push(reason.message().map(String::from));
    Ok(())
  }
}

/// `point` calls `cell.start()` outside its `try` (`RepointableActorRef.scala:112-135`), so
/// the parent that handles `Supervise` fails with what `RoutedActorCell.start` throws
/// (`ActorCell.scala:541-544, 730-733`), whichever part of the start it is. The pool stays
/// an `UnstartedCell`: it keeps its name and what it is sent, and nothing starts it again,
/// also when the parent restarts (#3039).
#[test]
fn an_attached_pool_whose_start_fails_fails_its_parent_and_never_starts() {
  use Handling::{Keep, Refuse};
  let rejected = RejectedExecutionError::execution_rejected().to_string();
  let rejected = rejected.as_str();
  let resizer = "the resizer fails (expected)";
  let failures = [
    ("the first routee", 1, None, vec![Keep, Refuse, Refuse], rejected, 2),
    ("a later routee", 2, None, vec![Keep, Keep, Refuse, Refuse], rejected, 2),
    ("the time check of the resizer", 1, Some(FailsAt::TimeCheck), vec![], resizer, 2),
    ("the resize", 1, Some(FailsAt::Resize), vec![], resizer, 3),
    ("a routee that the resizer adds", 1, Some(FailsAt::AddedRoutee), vec![Keep, Keep, Refuse, Refuse], rejected, 2),
  ];
  for (what, size, fails_at, tickets, reason, kept) in failures {
    let pool = HeldPool::default();
    let locks = Arc::new(StdLockFactory);
    let executor = pooled_executor("NeverStarts", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let (_bus, letters) = collect_dead_letters(&executor);
    let strategy = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Restart);
    let failed_with = Arc::new(Mutex::new(Vec::new()));
    let notes = Arc::clone(&failed_with);
    let above = executor.user_guardian().clone();
    let props = Props::new(move || KeepsChildren(Arc::clone(&notes)));
    let parent = executor.try_spawn_child_from_weak(&above, props, Some("parent"), strategy.clone()).unwrap();
    while pool.run_next() {}
    let taken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&taken);
    let routee = Props::new(move || Counter(Arc::clone(&count)));
    let config = RouterConfig::new(PoolKind::RoundRobin, size);
    let config = match fails_at {
      | Some(at) => config.with_resizer(FailingResizer { at }),
      | None => config,
    };
    pool.next.lock().unwrap().extend(tickets);

    let head = executor.try_spawn_child_from_weak(&parent, routee.with_router(config), Some("pool"), strategy).unwrap();
    head.tell("before the start", head.no_sender());
    while pool.run_next() {}
    head.tell("after the start", head.no_sender());
    while pool.run_next() {}

    assert!(pool.next.lock().unwrap().is_empty(), "{what}: the executor has refused what it had to");
    assert_eq!(*failed_with.lock().unwrap(), [Some(String::from(reason))], "{what}: the parent fails once");
    let mailbox = executor.mailbox_of(&head).expect("the head has its mailbox");
    assert!(!mailbox.is_started() && !mailbox.is_closed(), "{what}: the head stays unstarted");
    assert_eq!(parent.child_by_name("pool").as_ref(), Some(&head), "{what}: the pool keeps its name");
    assert_eq!(mailbox.number_of_messages(), kept, "{what}: the pool keeps what it was sent");
    assert_eq!(texts_of(&letters, &head), Vec::<String>::new(), "{what}: nothing goes to dead letters");
    assert_eq!(taken.load(Ordering::SeqCst), 0, "{what}: no routee takes a message");

    executor.begin_termination();
    while pool.run_next() {}
    assert!(executor.is_terminated(), "{what}: the system does not wait for the pool");
    assert!(mailbox.is_closed(), "{what}: the end of the system closes the pool");
  }
}

/// `replaceWith` swaps the started cell in although a message it hands over throws
/// (`RepointableActorRef.scala:129-131, 224-250`). `context.actorOf` wraps the failure and
/// frees the name (`ActorRefProvider.scala:752-762`, `dungeon/Children.scala:330-338`), and
/// nobody stops the head, which goes on until somebody does or the system ends (#3056).
#[test]
fn a_pool_that_fails_on_a_message_held_during_its_start_leaves_its_head_running() {
  for is_stopped in [true, false] {
    let pool = HeldPool::default();
    let locks = Arc::new(StdLockFactory);
    let executor = pooled_executor("HeadGoesOn", &Arc::new(ChannelBoundary::new()), &pool, locks);
    let (_bus, letters) = collect_dead_letters(&executor);
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    while pool.run_next() {}
    let started = Arc::new(Mutex::new(Vec::new()));
    let (notes, taken) = (Arc::clone(&started), Arc::new(AtomicUsize::new(0)));
    let count = Arc::clone(&taken);
    let routee = Props::new(move || Survivor { started: Arc::clone(&notes), taken: Arc::clone(&count) });
    let resizer = FailingResizer { at: FailsAt::HeldMessage };
    let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);

    let refusal = executor.spawn_named_child(&parent, routee.with_router(config), "pool");

    assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{refusal:?}");
    assert!(parent.child_by_name("pool").is_none(), "the name is free");
    while pool.run_next() {}
    let first = started.lock().unwrap()[0].clone();
    let head = first.actor_node().and_then(|node| node.parent().upgrade()).expect("the head of the routee");
    head.tell(AdjustPoolSize::new(1), head.no_sender());
    while pool.run_next() {}
    assert_eq!(started.lock().unwrap().len(), 2, "the head takes messages and makes a routee");
    assert_eq!(taken.load(Ordering::SeqCst), 0, "the message that threw is not routed");
    assert_eq!(texts_of(&letters, &head), Vec::<String>::new(), "nothing goes to dead letters");
    assert!(executor.spawn_named_child(&parent, Props::empty(), "pool").is_ok(), "the name can be taken again");

    if is_stopped {
      executor.stop(&head);
      while pool.run_next() {}
      assert!(head.mailbox_is_closed(), "somebody who has the head can stop it");
      assert!(started.lock().unwrap().iter().all(ActorRef::mailbox_is_closed), "its routees end with it");
      assert!(!executor.has_orphaned_stopping.load(Ordering::Acquire), "nothing remembers the head");
      assert!(!parent.mailbox_is_closed(), "the parent does not care");
    }
    executor.begin_termination();
    while pool.run_next() {}
    assert!(executor.is_terminated(), "the system does not wait for the head");
    assert!(head.mailbox_is_closed(), "the end of the system closes the head");
  }
}
