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

//! What becomes of the messages that a top-level router holds until `/user` starts it
//! (`RepointableActorRef.scala:112-137`, `:224-250`, `:267-290`, #4034), when `/user` never
//! does so, when the queue of the head cannot be made, and when the executor refuses the head.

use super::creation_window_test::{collect_dead_letters, Letters};
use super::pooled_ticket_test::{executor_set_up, Counter, Handling, HeldPool};
use super::*;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::{Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::event::EventStreamBus;
use crate::kernel::routing::routed_endpoint::RoutedEndpoint;
use crate::kernel::routing::router_config::{GroupRouterConfig, PoolKind, RouterConfig};
use crate::kernel::tests::StdLockFactory;
use alloc::string::String;
use core::any::Any;

const ROUTER: &str = "router";
const NO_QUEUE: &str = "no-queue";

#[derive(Clone, Copy, Debug)]
enum Kind {
  Pool,
  Group,
}

const KINDS: [Kind; 2] = [Kind::Pool, Kind::Group];

/// A mailbox type that makes no queue for the head of the router.
struct NoQueueForTheHead;

impl MessageQueueFactory for NoQueueForTheHead {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    assert!(owner.is_none_or(|owner| owner.path().name() != ROUTER), "no queue for the head (expected)");
    Arc::new(UnboundedQueue::new(locks))
  }
}

/// A message that counts its drops and panics in each.
struct PanicsInDrop(Arc<AtomicUsize>);

impl Drop for PanicsInDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    std_panic::resume_unwind(Box::new("the drop of a message panics (expected)"));
  }
}

/// Sends a message to the router while its dispatcher registers the head, which is in the
/// middle of its start, and notes the router and how many messages it holds then.
#[derive(Clone, Default)]
struct SendsToTheRouter(Arc<Mutex<Option<Held>>>);

/// A router and how many messages it held.
type Held = (Weak<RoutedEndpoint>, usize);

impl MessageDispatcherInterceptor for SendsToTheRouter {
  fn register(&self, actor: &ActorRef) {
    if let Some(routed) = actor.routed_endpoint() {
      actor.tell("first", actor.no_sender());
      *self.0.lock().unwrap() = Some((Arc::downgrade(routed), routed.held_count()));
    }
  }
}

/// Notes the texts that it gets.
struct Notes(Arc<Mutex<Vec<&'static str>>>);

impl Actor for Notes {
  fn receive(&mut self, _context: &mut ActorContext, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    Ok(())
  }
}

/// A system on a pool that runs nothing by itself, so `/user` starts nobody until the test
/// lets it.
struct System {
  pool: HeldPool,
  executor: Arc<Executor>,
  /// How many messages the routees have handled.
  routed: Arc<AtomicUsize>,
  letters: Letters,
  _bus: EventStreamBus,
}

impl System {
  fn new() -> Self {
    let pool = HeldPool::default();
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
    let mut settings = DispatchSettings::new();
    let no_queue = MailboxKind::Custom(Arc::new(NoQueueForTheHead), MailboxSemantics::Unbounded);
    settings.set_mailbox_kind(NO_QUEUE, no_queue);
    let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(settings);
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_set_up(None, "HeldRouter", &boundary, setup, Arc::new(StdLockFactory));
    let (bus, letters) = collect_dead_letters(&executor);
    let system = Self { pool, executor, routed: Arc::default(), letters, _bus: bus };
    system.executor.try_spawn_user(system.counter(), Some("routee")).unwrap();
    system.run();
    system
  }

  fn counter(&self) -> Props {
    let routed = Arc::clone(&self.routed);
    Props::new(move || Counter(Arc::clone(&routed)))
  }

  fn run(&self) {
    while self.pool.run_next() {}
  }

  fn router(&self, kind: Kind) -> Props {
    match kind {
      | Kind::Pool => self.counter().with_router(RouterConfig::new(PoolKind::RoundRobin, 1)),
      | Kind::Group => {
        let paths = vec![String::from("/user/routee")];
        Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, paths))
      },
    }
  }

  /// Puts a router below `/user`, which has still to start it.
  fn attach(&self, router: Props) -> ActorRef {
    self.executor.try_attach_user(router, Some(ROUTER)).expect("a free name")
  }

  /// Returns what went to the dead letters, each with the path it was sent to.
  fn dead(&self) -> Vec<(String, String)> {
    self.letters.lock().unwrap().iter().map(|(to, text)| (to.path().to_string(), text.clone())).collect()
  }

  fn routed(&self) -> usize {
    self.routed.load(Ordering::SeqCst)
  }
}

impl Drop for System {
  fn drop(&mut self) {
    self.executor.force_release();
  }
}

fn tell_twice(router: &ActorRef) {
  router.tell("first", router.no_sender());
  router.tell("second", router.no_sender());
}

fn two_dead_letters() -> Vec<(String, String)> {
  vec![(String::from("pekko://HeldRouter/user/router"), String::from("a normal message")); 2]
}

/// Ways in which `/user` comes to its end before it starts the router.
type End = fn(&Executor);

const ENDS: [(&str, End); 2] = [
  ("`/user` is stopped", |executor| executor.stop(executor.user_guardian())),
  ("the system terminates", |executor| executor.begin_termination()),
];

/// The router holds what it gets until `/user` starts it, and then `/user` routes it behind the
/// start of the head (`RepointableActorRef.scala:242-246`, `RoutedActorCell.scala:145-150`).
#[test]
fn a_router_holds_its_messages_outside_the_mailbox_of_its_head() {
  for kind in KINDS {
    let system = System::new();
    let router = system.attach(system.router(kind));
    tell_twice(&router);

    let mailbox = system.executor.mailbox_of(&router).expect("the head has its mailbox");
    assert_eq!(mailbox.number_of_messages(), 0, "{kind:?}: the head gets none of them");
    assert_eq!(router.routed_endpoint().map(|routed| routed.held_count()), Some(2), "{kind:?}");

    assert!(system.pool.run_next(), "{kind:?}: `/user` starts the router");
    assert!(mailbox.is_started(), "{kind:?}");
    assert_eq!(mailbox.number_of_messages(), 0, "{kind:?}: `/user` has routed them itself");
    assert_eq!(router.routed_endpoint().map(|routed| routed.held_count()), Some(0), "{kind:?}");
    system.run();
    assert_eq!(system.routed(), 2, "{kind:?}");
    assert_eq!(system.dead(), [], "{kind:?}");
  }
}

/// A parent that stops does not start its child (`ActorCell.scala:712-713`). Pekko leaves the
/// `UnstartedCell` with its messages then. Here the parent closes such a child, a router like any
/// other, and its messages go to the dead letters (`docs/pekko-differences`, #2440).
#[test]
fn a_router_that_is_never_started_sends_its_messages_to_dead_letters() {
  for (kind, (what, end)) in KINDS.into_iter().flat_map(|kind| ENDS.map(|end| (kind, end))) {
    let system = System::new();
    end(&system.executor);
    let router = system.attach(system.router(kind));
    tell_twice(&router);
    assert_eq!(system.dead(), [], "{kind:?}, {what}: the router holds them");
    system.run();

    assert!(system.executor.is_terminated(), "{kind:?}, {what}");
    assert_eq!(system.routed(), 0, "{kind:?}, {what}: no routee gets one");
    assert_eq!(system.dead(), two_dead_letters(), "{kind:?}, {what}");
    router.tell("late", router.no_sender());
    assert_eq!(router.routed_endpoint().map(|routed| routed.held_count()), Some(0), "{kind:?}, {what}");
  }
}

/// A mailbox type that throws leaves the router a plain cell that fails in its `Create`, so the
/// router routes nothing (`RepointableActorRef.scala:112-121`, `ActorCell.scala:541-544`). The
/// messages are in the mailbox of that cell when it ends (`dispatch/Mailbox.scala:354-368`).
#[test]
fn a_router_without_a_queue_sends_its_messages_to_dead_letters() {
  for kind in KINDS {
    let system = System::new();
    let router = system.attach(system.router(kind).with_mailbox(NO_QUEUE));
    tell_twice(&router);
    system.run();

    assert!(router.mailbox_is_closed() && !system.executor.is_terminated(), "{kind:?}: only the router has ended");
    assert_eq!(system.routed(), 0, "{kind:?}: no routee gets one");
    assert_eq!(system.dead(), two_dead_letters(), "{kind:?}");
  }
}

/// A start that the executor refuses throws out of `point` before `replaceWith`, so the
/// `UnstartedCell` keeps what it has (`RepointableActorRef.scala:129-131`, #2651, #3039).
#[test]
fn a_router_that_the_executor_refuses_keeps_its_messages() {
  use Handling::{Keep, Refuse};
  for (kind, without_a_queue) in KINDS.into_iter().flat_map(|kind| [false, true].map(|flag| (kind, flag))) {
    let system = System::new();
    let router = system.router(kind);
    let router = system.attach(if without_a_queue { router.with_mailbox(NO_QUEUE) } else { router });
    tell_twice(&router);
    // Only a pool starts a routee first, and only if its head has a queue.
    let routees = (matches!(kind, Kind::Pool) && !without_a_queue).then_some(Keep);
    system.pool.next.lock().unwrap().extend(routees.into_iter().chain([Refuse, Refuse]));
    assert!(system.pool.run_next(), "`/user` tries to start the router");

    let what = format!("{kind:?}, without a queue: {without_a_queue}");
    assert!(system.pool.next.lock().unwrap().is_empty(), "{what}: the executor has refused the head");
    let mailbox = system.executor.mailbox_of(&router).expect("the head has its mailbox");
    assert!(!mailbox.is_started() && !mailbox.is_closed(), "{what}: the head stays unstarted");
    assert_eq!(router.mailbox_message_count(), 2, "{what}: it keeps what it was sent");
    assert_eq!((system.routed(), system.dead()), (0, vec![]), "{what}");
  }
}

/// Messages that panic in their drop go one by one, so two of them do not abort the process,
/// whichever end the router comes to before its start.
#[test]
fn messages_that_panic_in_their_drop_go_one_by_one() {
  let forced: (&str, End) = ("the system is released", |executor| executor.force_release());
  let ends = [ENDS[0], ENDS[1], forced];
  for (kind, (what, end)) in KINDS.into_iter().flat_map(|kind| ends.map(|end| (kind, end))) {
    let system = System::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let is_forced = what == forced.0;
    if !is_forced {
      end(&system.executor);
    }
    let router = system.attach(system.router(kind));
    for _ in 0..3 {
      router.tell(PanicsInDrop(Arc::clone(&drops)), router.no_sender());
    }
    // Which part of the end gets the panic is not what this test is about.
    let ended: [Result<(), Box<dyn Any + Send>>; 2] = [
      std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| {
        if is_forced {
          end(&system.executor)
        }
      })),
      std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| system.run())),
    ];

    assert_eq!(drops.load(Ordering::SeqCst), 3, "{kind:?}, {what}: {ended:?}");
    assert_eq!(system.routed(), 0, "{kind:?}, {what}");
  }
}

/// What a router holds names the router itself. Nobody is left with it once the router has
/// come to its end, whether `/user` has tried to start it or not.
#[test]
fn a_router_that_never_starts_is_let_go() {
  for (kind, is_refused) in KINDS.into_iter().flat_map(|kind| [false, true].map(|flag| (kind, flag))) {
    let system = System::new();
    let router = system.attach(system.router(kind));
    tell_twice(&router);
    if is_refused {
      let panics = || std_panic::resume_unwind(Box::new("the pool has no thread"));
      system.pool.next.lock().unwrap().push_back(Handling::Call(Box::new(panics)));
      assert!(system.pool.run_next(), "`/user` tries to start the router");
    }
    let endpoint = Arc::downgrade(router.routed_endpoint().expect("a router"));
    drop(router);
    drop(system);

    assert!(endpoint.upgrade().is_none(), "{kind:?}, refused: {is_refused}");
  }
}

/// A system with a parent whose next child is a router of `kind`, which gets a message in the
/// middle of its start.
struct Child {
  pool: HeldPool,
  executor: Arc<Executor>,
  parent: ActorRef,
  router: Props,
  /// What the router held when the message had come.
  sent: SendsToTheRouter,
  noted: Arc<Mutex<Vec<&'static str>>>,
}

impl Child {
  fn new(kind: Kind) -> Self {
    let (pool, sent) = (HeldPool::default(), SendsToTheRouter::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(sent.clone()));
    let setup = ActorSystemSetup::empty().with_setup(dispatchers);
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_set_up(None, "ChildRouter", &boundary, setup, Arc::new(StdLockFactory));
    let noted = Arc::new(Mutex::new(Vec::new()));
    let notes = Arc::clone(&noted);
    let routee = Props::new(move || Notes(Arc::clone(&notes)));
    let router = match kind {
      | Kind::Pool => routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 1)),
      | Kind::Group => {
        executor.try_spawn_user(routee, Some("routee")).unwrap();
        let paths = vec![String::from("/user/routee")];
        Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, paths))
      },
    };
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    while pool.run_next() {}
    Self { pool, executor, parent, router, sent, noted }
  }

  fn create(&self) -> Result<ActorRef, ActorCreationError> {
    self.executor.spawn_named_child(&self.parent, self.router.clone(), ROUTER)
  }
}

impl Drop for Child {
  fn drop(&mut self) {
    self.executor.force_release();
  }
}

/// A router that `context.actorOf` starts at once is an `UnstartedCell` until then as well
/// (`RepointableActorRef.scala:95-104`). So what comes during its start is routed by the one that
/// starts it, ahead of everything that comes later.
#[test]
fn a_child_router_routes_what_comes_during_its_start_ahead_of_what_comes_later() {
  for kind in KINDS {
    let child = Child::new(kind);
    let router = child.create().unwrap();
    let held = child.sent.0.lock().unwrap().as_ref().map(|(_, held)| *held);
    assert_eq!(held, Some(1), "{kind:?}: the router holds what comes during its start");
    router.tell("second", router.no_sender());
    let mailbox = child.executor.mailbox_of(&router).expect("the head has its mailbox");
    assert_eq!(mailbox.number_of_messages(), 0, "{kind:?}: the head gets none of them");
    while child.pool.run_next() {}

    assert_eq!(*child.noted.lock().unwrap(), ["first", "second"], "{kind:?}");
  }
}

/// A refused start throws out of `actorOf` (`RepointableActorRef.scala:129-131`,
/// `ActorRefProvider.scala:745-762`), so nobody gets the router or what it holds.
#[test]
fn a_child_router_whose_start_is_refused_routes_nothing_and_is_let_go() {
  use Handling::{Keep, Refuse};
  for kind in KINDS {
    let child = Child::new(kind);
    let routees = matches!(kind, Kind::Pool).then_some(Keep);
    child.pool.next.lock().unwrap().extend(routees.into_iter().chain([Refuse, Refuse]));

    assert!(child.create().is_err(), "{kind:?}: the executor refuses the head");
    let (router, held) = child.sent.0.lock().unwrap().take().expect("the router got a message");
    assert_eq!(held, 1, "{kind:?}");
    while child.pool.run_next() {}
    assert_eq!(*child.noted.lock().unwrap(), Vec::<&str>::new(), "{kind:?}");
    drop(child);

    assert!(router.upgrade().is_none(), "{kind:?}");
  }
}
