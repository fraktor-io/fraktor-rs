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

//! What a creation is refused for and in which order (`Children.makeChild`
//! checks a named child and an unnamed one the same way), which mailbox an
//! actor gets when its recipe has a router, and when an actor that was created
//! does not start.

use super::pooled_ticket_test::{executor_under, Counter};
use super::router_mailbox_selection_mbt_test::ThrowingQueues;
use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::dispatch_settings::{MailboxDefinition, MailboxRequirement};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::{GuardianSupervisorStrategy, RestartLimit, RestartWindow};
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::executor::noop_boundary::NoOpBoundary;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::tests::StdLockFactory;
use core::error::Error;
use fraktor_actor_kernel_domain::actor::Address;
use std::panic::catch_unwind;

type Create = fn(&SharedTables, &ActorRef, SupervisorStrategy) -> ActorRef;
type CreateNamed = fn(&SharedTables, &ActorRef, Props, &str) -> Result<ActorRef, ActorCreationError>;
type MakeParent = fn() -> (Executor, ActorRef);

const UNNAMED: (&str, Create) =
  ("unnamed", |tables, parent, strategy| tables.spawn_child(parent, Props::empty(), None, strategy));
const NAMED: (&str, Create) =
  ("named", |tables, parent, strategy| tables.spawn_child(parent, Props::empty(), Some("late"), strategy));
const ANONYMOUS: (&str, Create) =
  ("anonymous", |tables, parent, _| tables.spawn_anonymous_child(parent, Props::empty()));

fn executor_on(boundary: Arc<dyn ShardBoundary>) -> Executor {
  Executor::new(ActorPath::from_root(RootActorPath::new(Address::new("pekko", "ChildCreation"))), boundary)
}

/// Returns what the creation panicked with, after it left no child behind.
fn refusal(executor: &Executor, parent: &ActorRef, create: Create, strategy: SupervisorStrategy) -> Option<String> {
  let children = || parent.children();
  let before = children();
  let refused = catch_unwind(std_panic::AssertUnwindSafe(|| create(executor, parent, strategy)));
  assert_eq!(children(), before, "a refused child is in the tree");
  let payload = refused.err()?;
  payload.downcast_ref::<String>().cloned().or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string))
}

fn actor_with_a_child() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  executor.spawn_child(&parent, Props::empty(), Some("child"), SupervisorStrategy::default_strategy());
  executor.run_until_idle();
  (executor, parent)
}

fn stopping_actor() -> (Executor, ActorRef) {
  let (executor, parent) = actor_with_a_child();
  executor.stop(&parent);
  // The parent takes its `Terminate` and waits for the child, which has not run.
  run_popped_task(&executor, ManualExecutor::pop(&executor.manual).unwrap());
  assert!(!executor.is_actor_terminated(&parent));
  (executor, parent)
}

fn user_guardian_with_a_child() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  executor.try_spawn_user(Props::empty(), Some("child")).unwrap();
  executor.run_until_idle();
  let user = executor.user_guardian().clone();
  (executor, user)
}

fn user_guardian_that_is_down() -> (Executor, ActorRef) {
  let (executor, user) = user_guardian_with_a_child();
  executor.stop(&user);
  // `/user` takes its `Terminate` and waits for its child, which has not run.
  run_popped_task(&executor, ManualExecutor::pop(&executor.manual).unwrap());
  assert!(executor.guardian_is_down(&user) && !executor.is_terminated());
  (executor, user)
}

fn actor_of_an_ended_system() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
  executor.run_until_idle();
  end_now(&executor);
  assert!(executor.is_terminated());
  (executor, parent)
}

#[test]
fn a_parent_that_ends_refuses_every_child() {
  let parents: [(&str, MakeParent); 3] = [
    ("a stopping actor", stopping_actor),
    ("the user guardian that is down", user_guardian_that_is_down),
    ("an actor of an ended system", actor_of_an_ended_system),
  ];
  for (parent_name, make_parent) in parents {
    for (child_name, create) in [UNNAMED, NAMED, ANONYMOUS] {
      let (executor, parent) = make_parent();
      let refusal = refusal(&executor, &parent, create, SupervisorStrategy::default_strategy());
      assert_eq!(refusal.as_deref(), Some(TERMINATED_MESSAGE), "{parent_name}, {child_name} child");
    }
  }
}

fn stopping_pool_head() -> (Executor, ActorRef) {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let pool = Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  let head = executor.try_spawn_user(pool, Some("pool")).unwrap();
  executor.run_until_idle();
  executor.stop(&head);
  // The head takes its `Terminate` and waits for its routee, which has not run.
  run_popped_task(&executor, ManualExecutor::pop(&executor.manual).unwrap());
  assert!(executor.is_terminating(&head) && !executor.is_actor_terminated(&head));
  (executor, head)
}

/// `makeChild` throws to the pool that asks for a routee, whose head fails with it
/// (`dungeon/Children.scala:313-314`, `routing/RouterConfig.scala:212`). A host that
/// catches no panic gets the refusal as well, so it has to be a value (#3040).
#[test]
fn a_head_that_ends_refuses_a_routee_without_a_panic() {
  let heads: [(&str, MakeParent); 4] = [
    ("a stopping head", stopping_pool_head),
    ("a stopping actor", stopping_actor),
    ("the user guardian that is down", user_guardian_that_is_down),
    ("an actor of an ended system", actor_of_an_ended_system),
  ];
  for (head_name, make_head) in heads {
    let (executor, head) = make_head();
    let before = head.children();

    let refused = catch_unwind(std_panic::AssertUnwindSafe(|| executor.spawn_pool_routee(&head, Props::empty())));

    let refusal = refused.unwrap_or_else(|_| panic!("{head_name}: the refusal is a panic"));
    assert_eq!(refusal, Err(ActorSpawnError::Terminating.into()), "{head_name}");
    assert_eq!(head.children(), before, "{head_name}: a refused routee is in the tree");
  }
}

/// A head of another system is refused as one that has ended.
#[test]
fn a_head_of_another_system_refuses_a_routee_without_a_panic() {
  let (_other, head) = actor_with_a_child();
  let executor = executor_on(Arc::new(ChannelBoundary::new()));

  let refused = catch_unwind(std_panic::AssertUnwindSafe(|| executor.spawn_pool_routee(&head, Props::empty())));

  let refusal = refused.unwrap_or_else(|_| panic!("the refusal is a panic"));
  assert_eq!(refusal, Err(ActorSpawnError::Terminating.into()));
}

/// A guardian of the user is an actor. It takes children until it handles its
/// `Terminate` (`dungeon/Children.scala:313-314`), however long the system has been ending.
#[test]
fn a_guardian_of_the_user_takes_every_child_until_it_handles_its_stop() {
  for (child_name, create) in [UNNAMED, NAMED, ANONYMOUS] {
    let (boundary, locks) = (Arc::new(ChannelBoundary::new()), Arc::new(StdLockFactory));
    let executor = executor_under(Some(Props::empty()), "Own", &boundary, Dispatchers::with_defaults(), locks);
    executor.run_until_idle();
    let user = executor.user_guardian().clone();
    executor.begin_termination();
    assert!(executor.settle_attention.is_end_raised() && !executor.is_actor_terminated(&user));

    let child = create(&executor, &user, SupervisorStrategy::default_strategy());

    settle_now(&executor);
    assert!(executor.is_actor_terminated(&child), "the {child_name} child outlives its parent");
    assert!(executor.is_terminated(), "the system waits, {child_name} child");
  }
}

/// `actorOf` and `attachChild` look at the form of the name first
/// (`Children.scala:61-66`). `makeChild` asks whether the parent ends, reserves
/// the name, and lets the provider verify the recipe last (`:313-329`).
#[test]
fn a_named_child_is_refused_for_a_bad_name_then_its_parent_then_a_taken_name_then_its_recipe() {
  let creators: [(&str, CreateNamed); 2] = [
    ("the parent", |tables, parent, props, name| tables.spawn_named_child(parent, props, name)),
    ("another thread", |tables, parent, props, name| {
      tables.try_spawn_child_from_weak(parent, props, Some(name), SupervisorStrategy::default_strategy())
    }),
  ];
  let refusals: [(MakeParent, &str, &str); 8] = [
    (stopping_actor, "", "actor name must not be empty"),
    (stopping_actor, "child", "cannot create children while terminating or terminated"),
    (actor_with_a_child, "child", "actor name [child] is not unique!"),
    (
      actor_with_a_child,
      "other",
      "Dispatcher [undefined] not configured for path pekko://ChildCreation/user/parent/other",
    ),
    (user_guardian_that_is_down, "", "actor name must not be empty"),
    (user_guardian_that_is_down, "child", "cannot create children while terminating or terminated"),
    (user_guardian_with_a_child, "child", "actor name [child] is not unique!"),
    (
      user_guardian_with_a_child,
      "other",
      "Dispatcher [undefined] not configured for path pekko://ChildCreation/user/other",
    ),
  ];
  for (creator, create) in creators {
    for (make_parent, name, reason) in refusals {
      let (executor, parent) = make_parent();
      let refused = create(&executor, &parent, Props::empty().with_dispatcher("undefined"), name);
      let refusal = refused.err().map(|error| error.to_string());
      assert_eq!(refusal.as_deref(), Some(reason), "{name} created by {creator}");
    }
  }
}

/// Returns the recipe of a pool with one routee, whose head runs on `head`.
fn pool(routee: Props, head: &str) -> Props {
  routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(head))
}

/// An executor whose dispatchers `head` and `routees` give their actors other
/// queues and other limits.
fn executor_with_two_mailboxes() -> Executor {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  executor.inner.with(|s| {
    s.dispatch_settings
      .define_dispatcher("head", MailboxDefinition::bounded(3, 5))
      .set_dispatcher_mailbox_kind("head", MailboxKind::Bounded)
      .define_dispatcher("routees", MailboxDefinition::bounded(7, 9))
      .set_dispatcher_mailbox_kind("routees", MailboxKind::BoundedControlAware);
  });
  executor
}

/// The provider asks about the dispatcher of the routees, then about the one of
/// the head, and looks for the mailboxes last (`ActorRefProvider.scala:733-752`).
#[test]
fn a_router_is_refused_for_its_routees_then_its_head_then_its_mailbox() {
  let executor = executor_with_two_mailboxes();
  for (routees, head, reason) in [
    (
      "undefined",
      "undefined",
      "Dispatcher [undefined] not configured for routees of pekko://ChildCreation/user/router",
    ),
    ("routees", "undefined", "Dispatcher [routees] not configured for router of pekko://ChildCreation/user/router"),
    ("routees", "head", "Mailbox Type [undefined] not configured"),
  ] {
    let recipe = pool(Props::empty().with_dispatcher(routees).with_mailbox("undefined"), head);
    let Err(ActorCreationError::Configuration(refused)) = executor.try_spawn_user(recipe, Some("router")) else {
      panic!("a wrong recipe was accepted");
    };
    let found = refused.source().map_or_else(|| refused.to_string(), ToString::to_string);
    assert_eq!(found, reason);
  }
}

struct NeedsControlAwareQueue;

impl Actor for NeedsControlAwareQueue {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::ControlAware)
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The recipe of a head names `RouterActor` as its class, which requires no
/// queue (`ActorRefProvider.scala:739-747`).
#[test]
fn the_head_of_a_router_need_not_have_the_queue_its_routees_require() {
  let executor = executor_with_two_mailboxes();
  let router = pool(Props::new(|| NeedsControlAwareQueue).with_dispatcher("routees"), "head");

  let head = executor.try_spawn_user(router, None).unwrap();

  assert_eq!(executor.capacities_of(&head), (CapacityLimit::from_count(3), CapacityLimit::from_count(5)));
}

/// `TestActorRef` looks for the mailbox of its recipe and starts a plain actor,
/// whatever router the recipe has (`TestActorRef.scala:57-72`).
#[cfg(feature = "test-support")]
#[test]
fn a_test_actor_gets_the_mailbox_of_a_routee_from_the_recipe_of_a_router() {
  let executor = executor_with_two_mailboxes();
  let router = pool(Props::empty().with_dispatcher("routees"), "head");

  let actor = executor.try_spawn_test_actor(None, router, None, ActorHandle::new()).unwrap();

  assert_eq!(executor.capacities_of(&actor), (CapacityLimit::from_count(7), CapacityLimit::from_count(9)));
}

#[test]
fn a_finite_restart_window_needs_a_clock_for_every_child() {
  for (child_name, create) in [UNNAMED, NAMED] {
    let executor = executor_on(Arc::new(NoOpBoundary));
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    let windowed =
      SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(1)));
    let refusal = refusal(&executor, &parent, create, windowed);
    assert_eq!(refusal.as_deref(), Some("a finite restart window needs a monotonic clock"), "{child_name} child");
  }
}

/// Another thread can stop an actor after its registration and before its
/// `Create` is queued, and an outside caller can have made a child below it by
/// then. The actor waits for that child when `Create` comes, so it never starts.
#[test]
fn an_actor_that_already_waits_for_its_children_does_not_start() {
  let executor = executor_on(Arc::new(ChannelBoundary::new()));
  let parent = executor.try_spawn_user(Props::empty(), None).unwrap();
  let starts = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&starts);
  let props = Props::new(move || {
    counted.fetch_add(1, Ordering::SeqCst);
    Counter(Arc::clone(&counted))
  });
  let actor = executor.spawn_child(&parent, props, None, SupervisorStrategy::default_strategy());
  executor.spawn_child(&actor, Props::empty(), None, SupervisorStrategy::default_strategy());

  assert!(executor.stop_children_and_wait(&actor, WaitReason::Termination));
  executor.run_until_idle();

  assert_eq!(starts.load(Ordering::SeqCst), 0, "the actor started while it waited");
  assert!(executor.is_actor_terminated(&actor), "the actor did not end after its child");
}

struct Fails;

impl Actor for Fails {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("the child fails")
  }
}

/// Stops a child that fails, and starts one that fails at once.
struct StopsItsFailedChild(Arc<AtomicUsize>);

impl Actor for StopsItsFailedChild {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let starts = Arc::clone(&self.0);
    let child = context.actor_of(
      Props::new(move || {
        starts.fetch_add(1, Ordering::SeqCst);
        Fails
      }),
      "child",
    )?;
    child.tell("fail", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The guardian builds the queue of a top-level actor. When it throws, the
/// start fails before there is an instance that knows its strategy
/// (`RepointableActorRef.scala:112-121`), and a restart brings the first one.
#[test]
fn an_actor_whose_queue_threw_supervises_by_its_own_strategy_after_a_restart() {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind("throwing", MailboxKind::Custom(Arc::new(ThrowingQueues), MailboxSemantics::Unbounded));
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "ChildCreation",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings).with_setup(GuardianSupervisorStrategy::new(|| {
      SupervisorStrategy::one_for_one_restarting_initialization_failures(1)
    })),
    Arc::new(UnwindCatcher),
  );
  let (actor_starts, child_starts) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let counted = (Arc::clone(&actor_starts), Arc::clone(&child_starts));
  let props = Props::new(move || {
    counted.0.fetch_add(1, Ordering::SeqCst);
    StopsItsFailedChild(Arc::clone(&counted.1))
  });

  let actor = system.actor_of(props.with_mailbox("throwing"));
  system.run_until_idle();

  assert_eq!(actor_starts.load(Ordering::SeqCst), 1, "the restart did not start the actor");
  assert!(!system.is_actor_terminated(&actor));
  assert_eq!(child_starts.load(Ordering::SeqCst), 1, "the default strategy restarted the child");
  assert!(system.executor_for_test().children_of(&actor).is_empty(), "the failed child is still there");
}
