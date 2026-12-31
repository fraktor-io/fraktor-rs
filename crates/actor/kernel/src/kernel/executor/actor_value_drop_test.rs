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

//! How long the recipe of an actor lives (#2480): a cell keeps it for a restart, whatever its
//! hooks do, and a router head that does not start has let it go before its name is free.
//! An actor lives until its value has gone, whatever its `post_stop` does.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::fmt::{self, Display, Formatter};
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::fatal_end_test::{executor_with as executor_without_catcher, CALLING_THREAD};
use super::mailbox_close_unwind_test::PanickingDrains;
use super::pooled_ticket_test::{executor_with, Counter, Handling, HeldPool};
use super::*;
use crate::kernel::actor::deploy::{DeployedRouter, GroupKind};
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::executor::children::ChildrenHub;
use crate::kernel::routing::consistent_hashing::ConsistentHashMapping;
use crate::kernel::routing::router_config::{CustomRouterConfig, GroupRouterConfig, PoolKind, RouterConfig};
use crate::kernel::routing::{Resizer, Routee, Router};

/// The code of the user that runs on what its cell has lent out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Hook {
  PreStart,
  ChildTerminated,
  PreRestart,
  Recipe,
  PostRestart,
}

/// Panics once, in the hook that the test names.
#[derive(Clone, Default)]
struct Trap(Arc<Mutex<Option<Hook>>>);

impl Trap {
  fn set(&self, hook: Hook) {
    *self.0.lock().unwrap() = Some(hook);
  }

  fn spring(&self, hook: Hook) {
    let is_set = self.0.lock().unwrap().take_if(|set| *set == hook).is_some();
    assert!(!is_set, "{hook:?} panics (expected)");
  }
}

/// Counts the messages it takes, and keeps its children over a restart.
struct Fragile {
  trap: Trap,
  taken: Arc<AtomicUsize>,
}

impl Actor for Fragile {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let trap = self.trap.clone();
    SupervisorStrategy::default_strategy().with_child_terminated(move |_, _, _| trap.spring(Hook::ChildTerminated))
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.trap.spring(Hook::PreStart);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.taken.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.trap.spring(Hook::PreRestart);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.trap.spring(Hook::PostRestart);
    Ok(())
  }
}

/// Restarts `actor` as its supervisor does, on the thread of the caller.
fn restart(executor: &Executor, actor: &ActorRef) {
  if !executor.mailbox_of(actor).unwrap().is_suspended() {
    executor.send_system(actor, SystemMessage::Suspend);
  }
  executor.send_system(actor, SystemMessage::Recreate { cause: RestartCause::new(ActorError::message("restart")) });
}

/// Returns how many messages the actor takes that is restarted after `hook` has panicked. The
/// panic goes to the caller, on whose thread the actor runs, and the system stays open (#2658).
fn messages_taken_after_a_panic_in(hook: Hook) -> usize {
  let strategy = SupervisorStrategy::default_strategy();
  let executor = executor_without_catcher("PanickedHook", None, Arc::new(StdLockFactory), strategy);
  let (trap, taken) = (Trap::default(), Arc::new(AtomicUsize::new(0)));
  let (set, count) = (trap.clone(), Arc::clone(&taken));
  let recipe = Props::new(move || {
    set.spring(Hook::Recipe);
    Fragile { trap: set.clone(), taken: Arc::clone(&count) }
  });
  let on_callers_thread = |props: Props| props.with_dispatcher(CALLING_THREAD);

  if hook == Hook::PreStart {
    trap.set(hook);
  }
  let start = || executor.try_spawn_user(on_callers_thread(recipe), Some("fragile")).map(drop);
  let started = catch_unwind(AssertUnwindSafe(start));
  let actor = executor.user_guardian().child_by_name("fragile").expect("the parent holds the actor");
  let panicked = match hook {
    | Hook::PreStart => started.is_err(),
    | Hook::ChildTerminated => {
      let child = executor.spawn_named_child(&actor, on_callers_thread(Props::empty()), "child").unwrap();
      trap.set(hook);
      catch_unwind(AssertUnwindSafe(|| executor.stop(&child))).is_err()
    },
    | Hook::PreRestart | Hook::Recipe | Hook::PostRestart => {
      trap.set(hook);
      catch_unwind(AssertUnwindSafe(|| restart(&executor, &actor))).is_err()
    },
  };
  assert!(panicked, "{hook:?} panics on the thread of the caller");
  assert!(!executor.is_terminated(), "a panic in {hook:?} leaves the system open");

  restart(&executor, &actor);
  actor.tell("message", actor.no_sender());
  taken.load(Ordering::SeqCst)
}

#[test]
fn a_restart_after_a_panicked_hook_still_builds_the_actor_from_its_recipe() {
  let hooks = [Hook::PreStart, Hook::ChildTerminated, Hook::PreRestart, Hook::Recipe, Hook::PostRestart];
  let taken = hooks.map(|hook| (hook, messages_taken_after_a_panic_in(hook)));
  assert_eq!(taken, hooks.map(|hook| (hook, 1)), "the actor of the recipe takes the message");
}

/// Ends its system in `post_stop` and panics there. Its destructor notes whether the actor lives,
/// and panics too.
struct EndsTheSystemUnderItself {
  tables: Arc<SharedTables>,
  stopping: Option<ActorRef>,
  lives_in_its_drop: Arc<Mutex<Option<bool>>>,
}

impl Actor for EndsTheSystemUnderItself {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stopping = Some(context.self_ref());
    self.tables.force_release();
    panic!("post_stop panics (expected)");
  }
}

impl Drop for EndsTheSystemUnderItself {
  fn drop(&mut self) {
    *self.lives_in_its_drop.lock().unwrap() = self.stopping.as_ref().map(|own| self.tables.is_live(own));
    panic!("the destructor panics (expected)");
  }
}

/// The mailbox is closed and `post_stop` has unwound, so only the frame keeps the actor alive. The
/// panic of the destructor stays inside, and the stop goes on to its end.
#[test]
fn an_actor_lives_until_its_value_has_gone_behind_a_post_stop_that_unwinds() {
  let strategy = SupervisorStrategy::default_strategy();
  let executor = executor_without_catcher("UnwoundPostStop", None, Arc::new(StdLockFactory), strategy);
  let (tables, lives_in_its_drop) = (executor.shared_arc(), Arc::new(Mutex::new(None)));
  let noted = Arc::clone(&lives_in_its_drop);
  let recipe = Props::new(move || EndsTheSystemUnderItself {
    tables: Arc::clone(&tables),
    stopping: None,
    lives_in_its_drop: Arc::clone(&noted),
  });
  let actor = executor.try_spawn_user(recipe.with_dispatcher(CALLING_THREAD), Some("ended")).unwrap();

  let stopped = catch_unwind(AssertUnwindSafe(|| executor.stop(&actor)));

  let first = stopped.expect_err("the actor runs on the thread of the caller");
  assert_eq!(first.downcast_ref(), Some(&"post_stop panics (expected)"), "the caller gets the first panic");
  assert_eq!(*lives_in_its_drop.lock().unwrap(), Some(true), "a destructor is code of the actor");
  assert!(!executor.is_live(&actor), "the actor has ended behind its last code");
}

/// The panic of every frame that [`with_panicking_frames`] pushes.
const FRAME_PANIC: &str = "the drop of a frame panics (expected)";

/// Counts its drop and panics.
struct PanickingFrame(Arc<AtomicUsize>);

impl Drop for PanickingFrame {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("{FRAME_PANIC}");
  }
}

/// Pushes two frames when it starts for the first time.
struct Stacked(Option<Arc<AtomicUsize>>);

impl Actor for Stacked {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    for dropped in self.0.iter().flat_map(|dropped| [dropped, dropped]) {
      let held = PanickingFrame(Arc::clone(dropped));
      context.push_behavior(move |_, _| {
        let _kept = &held;
        Ok(())
      });
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A system that catches, with an actor whose two frames panic. The counter is of their drops.
fn with_panicking_frames(pool: &HeldPool) -> (Arc<Executor>, ActorRef, Arc<AtomicUsize>) {
  let (executor, _) = parent_of_a_router(pool);
  let dropped = Arc::new(AtomicUsize::new(0));
  let first = Mutex::new(Some(Arc::clone(&dropped)));
  let recipe = Props::new(move || Stacked(first.lock().unwrap().take())).with_dispatcher(CALLING_THREAD);
  let actor = executor.try_spawn_user(recipe, Some("stacked")).unwrap();
  assert_eq!(dropped.load(Ordering::SeqCst), 0, "the stack holds both frames");
  (executor, actor, dropped)
}

/// A restart that reaches an actor whose mailbox is not suspended empties the stack too
/// (`dungeon/FaultHandling.scala:110-113`). Both frames panic, and the system reports each (#3890).
#[test]
fn a_restart_without_a_suspension_reports_each_old_frame_that_panics() {
  let pool = HeldPool::default();
  let (executor, actor, dropped) = with_panicking_frames(&pool);
  let reported = Arc::new(Mutex::new(Vec::new()));
  executor.set_event_sink(Arc::new(Reports(Arc::clone(&reported))));

  let cause = RestartCause::new(ActorError::message("restart"));
  executor.send_system(&actor, SystemMessage::Recreate { cause });

  assert_eq!(dropped.load(Ordering::SeqCst), 2, "each frame goes");
  let errors = reported.lock().unwrap().iter().filter(|text| text.contains(FRAME_PANIC)).count();
  assert_eq!(errors, 2, "the system reports each frame: {:?}", reported.lock().unwrap());
}

/// Without a catcher the panic of an old frame goes to the caller, behind the restart. The other
/// frame goes too, and the next instance runs (#3988).
#[test]
fn a_restart_whose_old_frame_unwinds_builds_the_actor() {
  let strategy = SupervisorStrategy::default_strategy();
  let executor = executor_without_catcher("UnwoundFrame", None, Arc::new(StdLockFactory), strategy);
  let (dropped, made) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (first, count) = (Mutex::new(Some(Arc::clone(&dropped))), Arc::clone(&made));
  let recipe = Props::new(move || {
    count.fetch_add(1, Ordering::SeqCst);
    Stacked(first.lock().unwrap().take())
  });
  let actor = executor.try_spawn_user(recipe.with_dispatcher(CALLING_THREAD), Some("stacked")).unwrap();

  let unwound = catch_unwind(AssertUnwindSafe(|| restart(&executor, &actor))).expect_err("the first frame unwinds");

  assert_eq!(unwound.downcast_ref::<String>().map(String::as_str), Some(FRAME_PANIC));
  assert_eq!(dropped.load(Ordering::SeqCst), 2, "each frame goes");
  assert_eq!(made.load(Ordering::SeqCst), 2, "the restart builds the next instance");
  assert!(!executor.mailbox_of(&actor).unwrap().is_suspended(), "the actor goes on");
}

type Notes = Arc<Mutex<Vec<&'static str>>>;

/// Notes its drop.
struct NotedFrame(Notes);

impl Drop for NotedFrame {
  fn drop(&mut self) {
    self.0.lock().unwrap().push("the frame goes");
  }
}

/// Pushes a frame in its start, which fails.
struct FailsToStart(Notes);

impl Actor for FailsToStart {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let held = NotedFrame(Arc::clone(&self.0));
    context.push_behavior(move |_, _| {
      let _kept = &held;
      Ok(())
    });
    Err(ActorError::message("the start fails (expected)"))
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Notes that it hears of the failure of a child, and stops the child.
struct NotingSupervisor(Notes);

impl Actor for NotingSupervisor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let notes = Arc::clone(&self.0);
    SupervisorStrategy::default_strategy().with_decider(move |_, _| {
      notes.lock().unwrap().push("the supervisor decides");
      Directive::Stop
    })
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `create` empties the stack before `systemInvoke` hands the failure to the supervisor
/// (`ActorCell.scala:662-666`, `ActorCell.scala:542-543`). The supervisor runs on the thread of
/// the failed start, so it decides as soon as it is told (#3988).
#[test]
fn a_failed_start_drops_its_frames_before_the_supervisor_hears_of_it() {
  let (executor, _) = parent_of_a_router(&HeldPool::default());
  let notes = Notes::default();
  let (heard, own) = (Arc::clone(&notes), Arc::clone(&notes));
  let supervisor = Props::new(move || NotingSupervisor(Arc::clone(&heard))).with_dispatcher(CALLING_THREAD);
  let supervisor = executor.try_spawn_user(supervisor, Some("supervisor")).unwrap();
  let recipe = Props::new(move || FailsToStart(Arc::clone(&own))).with_dispatcher(CALLING_THREAD);

  executor.spawn_named_child(&supervisor, recipe, "child").unwrap();

  assert_eq!(*notes.lock().unwrap(), ["the frame goes", "the supervisor decides"]);
}

/// An error of the user, whose drop panics.
#[derive(Debug)]
struct PanickingError;

impl Display for PanickingError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
    formatter.write_str("the start fails (expected)")
  }
}

impl Drop for PanickingError {
  fn drop(&mut self) {
    panic!("the drop of the error panics (expected)");
  }
}

/// Pushes a frame that panics in each start, and fails in the one that `fails` names. A restart
/// starts the next instance too.
struct FailsInStart {
  notes: Notes,
  starts: Arc<AtomicUsize>,
  fails: usize,
}

impl Actor for FailsInStart {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.starts.fetch_add(1, Ordering::SeqCst) != self.fails {
      return Ok(());
    }
    let held = (NotedFrame(Arc::clone(&self.notes)), PanickingFrame(Arc::default()));
    context.push_behavior(move |_, _| {
      let _kept = &held;
      Ok(())
    });
    Err(ActorError::custom(PanickingError))
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Without a catcher the panic of a frame goes to the caller, but the supervisor still hears of the
/// failed start or the failed restart. The error of the failure, which panics as well, does not go
/// in the unwind of the frame, which would end the process (#3988).
#[test]
fn a_frame_that_unwinds_keeps_no_failure_from_the_supervisor() {
  for fails in [0, 1] {
    let strategy = SupervisorStrategy::default_strategy();
    let executor = executor_without_catcher("UnwoundFailure", None, Arc::new(StdLockFactory), strategy);
    let (notes, starts) = (Notes::default(), Arc::new(AtomicUsize::new(0)));
    let (heard, own) = (Arc::clone(&notes), Arc::clone(&notes));
    let supervisor = Props::new(move || NotingSupervisor(Arc::clone(&heard))).with_dispatcher(CALLING_THREAD);
    let supervisor = executor.try_spawn_user(supervisor, Some("supervisor")).unwrap();
    let recipe = Props::new(move || FailsInStart { notes: Arc::clone(&own), starts: Arc::clone(&starts), fails });

    let run = || {
      let child = executor.spawn_named_child(&supervisor, recipe.with_dispatcher(CALLING_THREAD), "child").unwrap();
      restart(&executor, &child);
    };
    let unwound = catch_unwind(AssertUnwindSafe(run)).expect_err("the frame unwinds");

    assert_eq!(unwound.downcast_ref::<String>().map(String::as_str), Some(FRAME_PANIC), "failure in start {fails}");
    assert_eq!(*notes.lock().unwrap(), ["the frame goes", "the supervisor decides"], "failure in start {fails}");
  }
}

/// A forced end drops the cells without a stop, and nobody is left to report to (#3890).
#[test]
fn a_forced_end_drops_each_frame_that_panics() {
  let pool = HeldPool::default();
  let (executor, actor, dropped) = with_panicking_frames(&pool);

  executor.force_release();

  assert!(!executor.is_live(&actor), "the actor has ended");
  assert_eq!(dropped.load(Ordering::SeqCst), 2, "each frame goes");
}

const HEAD: &str = "head";
const PINNED: &str = "pinned";

/// The children that `parent` knows by their names.
pub(super) fn children_of(parent: &ActorRef) -> Arc<ChildrenHub> {
  Arc::clone(parent.children_hub().expect("the parent has its children"))
}

/// Whether the name of the head was still taken when its recipe went.
type NameAtTheEnd = Arc<Mutex<Option<bool>>>;

/// Something that only the recipe of a router head holds.
struct Captured {
  siblings: Arc<ChildrenHub>,
  name_at_the_end: NameAtTheEnd,
}

impl Drop for Captured {
  fn drop(&mut self) {
    let (_, _, is_taken) = self.siblings.check_named_state(HEAD);
    *self.name_at_the_end.lock().unwrap() = Some(is_taken);
  }
}

/// A pool whose head alone holds `captured`: a routee that has started goes on with its
/// parts of the recipe (`routing/RoutedActorCell.scala:114-130`).
pub(super) fn pool_of(size: usize, captured: impl Send + Sync + 'static) -> RouterConfig {
  let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    let _kept = &captured;
    Directive::Restart
  });
  RouterConfig::new(PoolKind::RoundRobin, size).with_supervisor_strategy(strategy)
}

struct FailingResizer;

impl Resizer for FailingResizer {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    Err(ActorError::message("the resizer fails (expected)"))
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

struct NoRouter(#[expect(dead_code, reason = "only its end is looked at")] Captured);

impl CustomRouterConfig for NoRouter {
  fn create_router(&self) -> Result<Router, ActorError> {
    Err(ActorError::message("the configuration makes no router (expected)"))
  }
}

/// Keeps the text of everything the system reports.
struct Reports(Arc<Mutex<Vec<String>>>);

impl EventSink for Reports {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().extend(event.message().map(|text| text.to_string()));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A queue factory that fails, so the head gets no mailbox.
struct NoQueues;

impl MessageQueueFactory for NoQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic!("the factory makes no queue (expected)");
  }
}

/// The mailbox type whose queue panics when its mailbox closes.
pub(super) const PANICKING_DRAIN: &str = "panicking-drain";

/// A system on `pool` with the mailbox types of the tests, and a parent for a router. The parent
/// runs on the thread that sends to it, so it takes `Supervise` within the abort of a router.
pub(super) fn parent_of_a_router(pool: &HeldPool) -> (Arc<Executor>, ActorRef) {
  let kinds = [(CALLING_THREAD, DispatcherKind::CallingThread), (PINNED, DispatcherKind::Pinned)];
  let dispatchers = Dispatchers::new(kinds.map(|(id, kind)| DispatcherConfig { id: id.to_string(), kind }).into())
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  let locks = Arc::new(StdLockFactory);
  let executor = executor_with("RefusedHead", &Arc::new(ChannelBoundary::new()), dispatchers, locks);
  let mut settings = DispatchSettings::new();
  let queues: [(&str, Arc<dyn MessageQueueFactory>); 2] =
    [("no-queue", Arc::new(NoQueues)), (PANICKING_DRAIN, Arc::new(PanickingDrains))];
  for (name, factory) in queues {
    settings.set_mailbox_kind(name, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  }
  executor.set_dispatch_settings(settings);
  let parent = executor.try_spawn_user(Props::empty().with_dispatcher(CALLING_THREAD), Some("parent")).unwrap();
  while pool.run_next() {}
  (executor, parent)
}

/// The dispatcher offers a run twice (`dispatch/Dispatcher.scala:146-171`).
fn refused_run() -> Vec<Handling> {
  vec![Handling::Refuse, Handling::Refuse]
}

type Recipe = fn(Captured) -> Props;

/// `makeChild` frees the name when `provider.actorOf` fails (`dungeon/Children.scala:321-337`),
/// and the user can create another actor under it at once.
#[test]
fn the_recipe_of_a_refused_router_goes_before_its_name_is_free() {
  let cases: [(&str, Recipe, Vec<Handling>); 6] = [
    ("the first run of a head", |captured| Props::empty().with_router(pool_of(0, captured)), refused_run()),
    ("the first run of a routee", |captured| Props::empty().with_router(pool_of(1, captured)), refused_run()),
    (
      "the resizer of a pool",
      |captured| Props::empty().with_router(pool_of(0, captured).with_resizer(FailingResizer)),
      vec![],
    ),
    (
      "the queue of a head",
      |captured| Props::empty().with_mailbox("no-queue").with_router(pool_of(0, captured)),
      vec![],
    ),
    (
      "the first run of the head of a group",
      |captured| {
        let recipe = Props::new(move || {
          let _kept = &captured;
          Counter(Arc::default())
        });
        recipe.with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new()))
      },
      refused_run(),
    ),
    (
      "the router of a custom configuration",
      |captured| Props::empty().with_deployed_router(DeployedRouter::Custom(Arc::new(NoRouter(captured)))),
      vec![],
    ),
  ];
  let expected = cases.each_ref().map(|(what, ..)| (*what, Some(true)));
  let seen = cases.map(|(what, recipe, tickets)| {
    let pool = HeldPool::default();
    let (executor, parent) = parent_of_a_router(&pool);
    let name_at_the_end = NameAtTheEnd::default();
    let props = recipe(Captured { siblings: children_of(&parent), name_at_the_end: Arc::clone(&name_at_the_end) });
    pool.next.lock().unwrap().extend(tickets);

    let refusal = executor.spawn_named_child(&parent, props, HEAD);

    assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{what} fails: {refusal:?}");
    assert!(executor.spawn_named_child(&parent, Props::empty(), HEAD).is_ok(), "{what} fails: the name is free");
    let name_at_the_end = *name_at_the_end.lock().unwrap();
    (what, name_at_the_end)
  });
  assert_eq!(seen, expected, "whether the name was still taken when the recipe went");
}

/// `RepointableActorRef.initialize` sends `Supervise` before `point` starts the head
/// (`RepointableActorRef.scala:95-104`), and the parent takes it after the creation has failed
/// and freed the name (`dungeon/Children.scala:321-337`). So it reports a child that it does not
/// know (`ActorCell.scala:712-727`). A parent that took it before that would keep the head for
/// its child, because the name is reserved (`dungeon/Children.scala:169-179`).
#[test]
fn the_parent_of_a_refused_router_reports_an_unregistered_child() {
  let group = || Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new()));
  let pool_with = |config: RouterConfig| Props::empty().with_router(config);
  let round_robin = |size| RouterConfig::new(PoolKind::RoundRobin, size);
  let cases = [
    ("the first run of a head", pool_with(round_robin(0)), refused_run()),
    ("the first run of a routee", pool_with(round_robin(1)), refused_run()),
    ("the resizer of a pool", pool_with(round_robin(0).with_resizer(FailingResizer)), vec![]),
    ("the first run of the head of a group", group(), refused_run()),
  ];
  for (what, props, tickets) in cases {
    let pool = HeldPool::default();
    let (executor, parent) = parent_of_a_router(&pool);
    let reported = Arc::new(Mutex::new(Vec::new()));
    executor.set_event_sink(Arc::new(Reports(Arc::clone(&reported))));
    pool.next.lock().unwrap().extend(tickets);

    let refusal = executor.spawn_named_child(&parent, props, HEAD);

    assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{what} fails: {refusal:?}");
    let reported = reported.lock().unwrap();
    let is_reported = reported.iter().any(|text| text.starts_with("received Supervise from unregistered child"));
    assert!(is_reported, "{what} fails: {reported:?}");
  }
}

/// The queue of a refused head may panic when its mailbox closes. The parent does not keep the
/// name of the head for that.
#[test]
fn a_refused_router_head_whose_queue_panics_leaves_its_name_free() {
  let pool = HeldPool::default();
  let (executor, parent) = parent_of_a_router(&pool);
  pool.next.lock().unwrap().extend(refused_run());
  let config = RouterConfig::new(PoolKind::RoundRobin, 0);
  let props = Props::empty().with_mailbox(PANICKING_DRAIN).with_router(config);

  let created = catch_unwind(AssertUnwindSafe(|| executor.spawn_named_child(&parent, props, HEAD).map(drop)));

  assert!(created.is_err(), "the panic of the queue goes on to the creator");
  assert!(executor.spawn_named_child(&parent, Props::empty(), HEAD).is_ok(), "the name is free");
}

/// Panics when it goes, but not while a failed test unwinds.
struct Volatile;

impl Drop for Volatile {
  fn drop(&mut self) {
    assert!(thread::panicking(), "a part of the recipe panics (expected)");
  }
}

/// Nobody but the creation holds the factory of a group, which makes no routee, or the hash
/// mapping of a pool that does not hash. The creation lets go of them before the head starts, so
/// a panic there leaves no head behind, and neither its name nor its own dispatcher.
#[test]
fn a_recipe_that_panics_at_its_end_leaves_nothing_of_its_router() {
  let group = {
    let volatile = Volatile;
    let recipe = Props::new(move || {
      let _kept = &volatile;
      Counter(Arc::default())
    });
    let config = GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new());
    recipe.with_group_router(config.with_router_dispatcher(PINNED))
  };
  let pool_router = {
    let volatile = Volatile;
    let mapping = ConsistentHashMapping::new(move |_| {
      let _kept = &volatile;
      None
    });
    let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_hash_mapping(mapping);
    Props::empty().with_router(config.with_router_dispatcher(PINNED))
  };
  for (what, props) in [("a group", group), ("a pool", pool_router)] {
    let pool = HeldPool::default();
    let (executor, parent) = parent_of_a_router(&pool);
    let dispatchers = || {
      let pools = executor.manual.pool().expect("the system has pools");
      (0..64).filter(|slot| pools.dispatcher(*slot).is_some()).count()
    };
    let before = dispatchers();

    let created = catch_unwind(AssertUnwindSafe(|| executor.spawn_named_child(&parent, props, HEAD).map(drop)));

    assert!(created.is_err(), "{what}: the panic goes on to the creator");
    assert_eq!(
      (dispatchers(), pool.held()),
      (before, 0),
      "{what}: the dispatcher of the head is gone, and nothing runs"
    );
    assert!(executor.spawn_named_child(&parent, Props::empty(), HEAD).is_ok(), "{what}: the name is free");
  }
}
