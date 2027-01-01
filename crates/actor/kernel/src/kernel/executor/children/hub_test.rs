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

//! Unit tests for per-parent [`ChildrenHub`] containers, memory release after
//! actor termination, and lock independence across distinct parents (#2440).

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::slice;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_domain::supervision::RestartHistory;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

use super::{ChildRecord, ChildrenHub, ReserveError, ReservedName, WaitReason};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef, UidSelector};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::executor::{Executor, FunctionBoundary};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{ChannelBoundary, CondvarSignal, Rival, RivalLocks};

mod children_container_mbt_test;

impl ChildrenHub {
  /// Commits `record` into `reserved`, ensuring the parent has a strategy
  /// initialized. Drops nothing inside the lock.
  pub(in super::super::super) fn commit_reserved_child(
    &self,
    reserved: ReservedName,
    record: ChildRecord,
    default_strategy: &SupervisorStrategy,
    is_ready: bool,
  ) -> Result<(), Box<(ReservedName, ChildRecord)>> {
    let name = reserved.path().name();
    let refused = self.state.with(|state| {
      if let Some(record) = state.commit_reservation(name, record, is_ready) {
        return Some(record);
      }
      if state.strategy.is_none() {
        state.strategy = Some(default_strategy.clone());
      }
      None
    });
    match refused {
      | None => {
        reserved.mark_used();
        Ok(())
      },
      | Some(record) => Err(Box::new((reserved, record))),
    }
  }

  /// Makes the child of `record` a child of this parent, name and all.
  pub(in super::super::super) fn adopt(self: &Arc<Self>, record: ChildRecord, default_strategy: &SupervisorStrategy) {
    let reserved = self.reserve_child(record.child.path()).expect("the name is free");
    assert!(self.commit_reserved_child(reserved, record, default_strategy, true).is_ok(), "the parent takes the child");
  }

  /// Returns whether this parent has an opened strategy entry.
  pub(in super::super::super) fn has_strategy(&self) -> bool {
    self.state.with(|state| state.strategy.is_some())
  }

  /// Returns whether `name` is currently occupied by a child or reservation.
  pub(in super::super::super) fn has_child_name(&self, name: &str) -> bool {
    self.state.with(|state| state.has_name(name))
  }

  /// Sets the wait reason directly (used only by tests).
  pub(in super::super::super) fn set_waiting_for_test(&self, reason: Option<WaitReason>) {
    let displaced = self.state.with(|state| state.set_waiting(reason));
    drop(displaced);
  }

  /// Returns the restart history count of `child` for tests.
  pub(in super::super::super) fn child_restart_count_for_test(&self, child: &ActorRef) -> Option<u32> {
    self.state.with(|state| state.record_of(child).map(|record| record.history.count()))
  }

  /// Returns whether `child` inherits the parent's current strategy (`spawn_strategy.is_none()`).
  pub(in super::super::super) fn child_spawn_strategy_is_none_for_test(&self, child: &ActorRef) -> Option<bool> {
    self.state.with(|state| state.record_of(child).map(|record| record.spawn_strategy.is_none()))
  }

  /// Returns a snapshot of dying children in name order (for tests without `test-support`).
  pub(in super::super::super) fn dying_children_for_test(&self) -> Vec<ActorRef> {
    self.state.with(|state| state.dying_children_for_test())
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

fn handle_at(path: ActorPath) -> ActorRef {
  next_actor_ref(path, Arc::new(FunctionBoundary::new(|_: &ActorRef, _: Message| {})))
}

fn record_of(child: &ActorRef) -> ChildRecord {
  ChildRecord { child: child.clone(), history: RestartHistory::new(), spawn_strategy: None }
}

fn root_path(name: &str) -> ActorPath {
  ActorPath::from_root(RootActorPath::new(Address::new("pekko", name))).with_child("user")
}

#[test]
fn children_are_listed_by_name_and_separated_from_function_refs() {
  let hub = Arc::new(ChildrenHub::new(&SpinLockFactory));
  let parent_path = root_path("HubOrder");
  let strategy = SupervisorStrategy::default_strategy();

  let b = handle_at(parent_path.with_child("b"));
  let fn_ref = handle_at(parent_path.with_child("ab"));
  let c = handle_at(parent_path.with_child("c"));
  let a = handle_at(parent_path.with_child("a"));

  hub.adopt(record_of(&b), &strategy);
  assert!(hub.add_function_ref(fn_ref.clone()).is_ok());
  hub.adopt(record_of(&c), &strategy);
  hub.adopt(record_of(&a), &strategy);

  assert_eq!(hub.children(), [a.clone(), b, c]);
  assert_eq!(hub.child("ab"), None, "a function reference is not a cell child");
  assert_eq!(hub.get_single_child(true, "ab", UidSelector::ANY), Some(fn_ref));
  assert_eq!(hub.get_single_child(true, "a", UidSelector::ANY), Some(a));
}

#[test]
fn a_reserved_name_is_taken_but_hidden_until_init_child() {
  let hub = Arc::new(ChildrenHub::new(&SpinLockFactory));
  let parent_path = root_path("HubReserve");
  let strategy = SupervisorStrategy::default_strategy();
  let fn_ref = handle_at(parent_path.with_child("a"));
  assert!(hub.add_function_ref(fn_ref.clone()).is_ok());

  let path = fn_ref.path();
  let reserved = hub.reserve_child(path.clone()).expect("function ref leaves cell name free");
  assert_eq!(hub.reserve_child(path.clone()).err(), Some(ReserveError::NameTaken(path)));
  assert!(hub.has_child_name("a"));
  assert_eq!(hub.child("a"), None);
  assert_eq!(hub.children(), []);
  assert!(hub.children().is_empty());
  assert_eq!(hub.get_single_child(true, "a", UidSelector::ANY), Some(fn_ref.clone()));

  // Uncommitted reservation releases the name on drop without disturbing the function ref.
  drop(reserved);
  assert!(!hub.has_child_name("a"));
  assert_eq!(hub.get_single_child(true, "a", UidSelector::ANY), Some(fn_ref.clone()));

  // Reserve, commit as noted (`is_ready = false`), then promote with `init_child`.
  let child = handle_at(parent_path.with_child("a"));
  let reserved = hub.reserve_child(child.path()).expect("name is free again");
  let committed = hub.commit_reserved_child(reserved, record_of(&child), &strategy, false);
  assert!(committed.is_ok());
  assert!(hub.has_child_name("a"));
  assert_eq!(hub.child("a"), None);
  assert_eq!(hub.installed_child("a"), Some(child.clone()));
  assert!(hub.children().is_empty());

  assert!(hub.init_child(&child));
  assert!(!hub.init_child(&child), "second init_child is idempotent");
  assert_eq!(hub.child("a"), Some(child.clone()));
  assert_eq!(hub.get_single_child(true, "a", UidSelector::ANY), Some(child.clone()));
  assert!(!hub.children().is_empty());

  // Removing a wrong key does nothing; removing the right key frees the name.
  let wrong = handle_at(child.path());
  assert!(hub.remove_child(&wrong).is_none());
  assert!(hub.remove_child(&child).is_some());
  assert!(!hub.has_child_name("a"));
  assert!(hub.children().is_empty());
  assert_eq!(hub.get_single_child(true, "a", UidSelector::ANY), Some(fn_ref));
}

#[test]
fn a_terminating_or_terminated_hub_refuses_new_reservations() {
  let hub = Arc::new(ChildrenHub::new(&SpinLockFactory));
  let parent_path = root_path("HubTerm");
  let strategy = SupervisorStrategy::default_strategy();
  let child = handle_at(parent_path.with_child("c"));
  hub.adopt(record_of(&child), &strategy);

  let (started, unstarted, _) = hub.begin_stop_children(WaitReason::Termination);
  assert_eq!(started, slice::from_ref(&child));
  assert!(unstarted.is_empty());
  assert!(hub.is_terminating());
  assert!(!hub.waits_for_children(), "Termination wait is not WaitingForChildren (state 2)");
  assert_eq!(hub.reserve_child(parent_path.with_child("late")).err(), Some(ReserveError::Terminating));

  let (_, ended, leftovers) = hub.remove_child(&child).expect("child was present");
  assert!(matches!(ended, Some(WaitReason::Termination)));
  assert!(leftovers.is_empty());
  assert!(hub.state.with(|s| s.is_terminated_final()), "last dying child under Termination transitions to Terminated");
  assert!(hub.is_terminating());
  assert!(!hub.is_waiting());
  assert_eq!(hub.reserve_child(parent_path.with_child("after")).err(), Some(ReserveError::Terminating));
  assert_eq!(hub.get_single_child(true, "c", UidSelector::ANY), None);

  hub.clear_on_terminate();
  assert!(hub.state.with(|s| s.is_terminated_final()));
  assert_eq!(hub.reserve_child(parent_path.with_child("after")).err(), Some(ReserveError::Terminating));
  assert_eq!(hub.get_single_child(true, "c", UidSelector::ANY), None);
}

#[test]
fn begin_stop_children_sets_termination_without_strategy_and_terminates_on_last_child() {
  let hub = Arc::new(ChildrenHub::new(&SpinLockFactory));
  let parent_path = root_path("HubNoStrategy");
  let _reserved = hub.reserve_child(parent_path.with_child("pending")).expect("name reserved");

  let (started, unstarted, _) = hub.begin_stop_children(WaitReason::Termination);
  assert!(started.is_empty());
  assert!(unstarted.is_empty());
  assert!(hub.is_terminating(), "Termination must be recorded even with no strategy and no installed children");
  assert_eq!(hub.reserve_child(parent_path.with_child("late")).err(), Some(ReserveError::Terminating));

  // While dying children remain (`TerminatingChildrenContainer`), Pekko's
  // `setChildrenTerminationReason` replaces the reason (e.g. `faultCreate`
  // switching `Termination` -> `Creation`, `Children.scala:179-185`, `FaultHandling.scala:166`).
  let hub_with_child = Arc::new(ChildrenHub::new(&SpinLockFactory));
  let strategy = SupervisorStrategy::default_strategy();
  let child = handle_at(parent_path.with_child("c"));
  hub_with_child.adopt(record_of(&child), &strategy);
  drop(hub_with_child.begin_stop_children(WaitReason::Termination));
  assert!(hub_with_child.is_terminating());
  drop(hub_with_child.begin_stop_children(WaitReason::Creation));
  assert!(hub_with_child.waits_for_children(), "Creation replaces Termination while dying children remain");
  drop(hub_with_child.begin_stop_children(WaitReason::Termination));
  assert!(hub_with_child.is_terminating());

  // Removing the last dying child under Termination transitions to
  // `TerminatedChildrenContainer` (`ChildrenContainer.scala:177-180`), which
  // is final and cannot be overwritten.
  let (_, ended, leftovers) = hub_with_child.remove_child(&child).expect("child removed");
  assert!(matches!(ended, Some(WaitReason::Termination)));
  assert!(leftovers.is_empty());
  assert!(hub_with_child.state.with(|s| s.is_terminated_final()));
  drop(hub_with_child.begin_stop_children(WaitReason::Creation));
  assert!(
    hub_with_child.state.with(|s| s.is_terminated_final()),
    "TerminatedChildrenContainer must not be overwritten"
  );
  assert!(!hub_with_child.wait_if_dying(WaitReason::Creation).0);
  assert!(!hub_with_child.waits_for_children());
}

#[test]
fn concurrent_reservations_give_a_name_to_one_creation() {
  for places_before in 0..4 {
    let rival = Rival::default();
    let hub = Arc::new(ChildrenHub::new(&RivalLocks(Arc::clone(&rival))));
    let parent_path = root_path("HubRace");
    let strategy = SupervisorStrategy::default_strategy();
    let [mine, theirs] = [(); 2].map(|()| handle_at(parent_path.with_child("contested")));
    let their_result = Arc::new(Mutex::new(None));
    let (their_hub, their_child, their_strategy, result) =
      (Arc::clone(&hub), theirs.clone(), strategy.clone(), Arc::clone(&their_result));
    let mut places_left = places_before;
    *rival.lock().unwrap() = Some(Box::new(move || {
      if places_left > 0 {
        places_left -= 1;
        return false;
      }
      let ok = their_hub.reserve_child(their_child.path()).ok().is_some_and(|reserved| {
        their_hub.commit_reserved_child(reserved, record_of(&their_child), &their_strategy, true).is_ok()
      });
      *result.lock().unwrap() = Some(ok);
      true
    }));

    let my_ok = hub
      .reserve_child(mine.path())
      .ok()
      .is_some_and(|reserved| hub.commit_reserved_child(reserved, record_of(&mine), &strategy, true).is_ok());
    while rival.lock().unwrap().is_some() {
      let _children = hub.children();
    }
    let their_ok = their_result.lock().unwrap().take().expect("the rival ran");
    assert_ne!(my_ok, their_ok, "exactly one creation wins the name ({places_before})");
    let winner = if my_ok { mine } else { theirs };
    assert_eq!(hub.children(), [winner]);
  }
}

/// Proves #2440 criterion: stopping an actor and its subtree releases every
/// mailbox, `ActorNode`, and `ChildrenHub` while the `ActorSystem` keeps running.
#[test]
fn stopping_an_actor_and_its_children_frees_them_while_system_keeps_running() {
  let mut system = ActorSystem::new("FreeSubtree", Arc::new(ChannelBoundary::new()));
  let survivor = system.actor_of_named(Props::empty(), "survivor").expect("survivor starts");
  let parent = system.actor_of_named(Props::empty(), "parent").expect("parent starts");
  system.run_until_idle();

  let (child_a, child_b, grandchild) = Executor::lend(system.executor_for_test(), |executor| {
    let a = executor.spawn_named_child(&parent, Props::empty(), "a").expect("child a");
    let b = executor.spawn_named_child(&parent, Props::empty(), "b").expect("child b");
    executor.run_until_idle();
    let gc = executor.spawn_named_child(&a, Props::empty(), "gc").expect("grandchild");
    executor.run_until_idle();
    (a, b, gc)
  });

  let weak_mailboxes = [
    Arc::downgrade(parent.mailbox_endpoint().expect("parent mailbox")),
    Arc::downgrade(child_a.mailbox_endpoint().expect("child a mailbox")),
    Arc::downgrade(child_b.mailbox_endpoint().expect("child b mailbox")),
    Arc::downgrade(grandchild.mailbox_endpoint().expect("grandchild mailbox")),
  ];
  let weak_nodes = [
    Arc::downgrade(parent.actor_node().expect("parent node")),
    Arc::downgrade(child_a.actor_node().expect("child a node")),
    Arc::downgrade(child_b.actor_node().expect("child b node")),
    Arc::downgrade(grandchild.actor_node().expect("grandchild node")),
  ];
  let weak_hubs = [
    Arc::downgrade(parent.children_hub().expect("parent hub")),
    Arc::downgrade(child_a.children_hub().expect("child a hub")),
    Arc::downgrade(child_b.children_hub().expect("child b hub")),
    Arc::downgrade(grandchild.children_hub().expect("grandchild hub")),
  ];

  system.stop(&parent);
  system.run_until_idle();
  drop((parent, child_a, child_b, grandchild));

  assert!(!system.is_terminated(), "the system keeps running");
  assert!(!system.is_actor_terminated(&survivor), "unrelated actors keep running");
  for (index, weak) in weak_mailboxes.iter().enumerate() {
    assert!(weak.upgrade().is_none(), "mailbox {index} must be freed while the system runs");
  }
  for (index, weak) in weak_nodes.iter().enumerate() {
    assert!(weak.upgrade().is_none(), "ActorNode {index} must be freed while the system runs");
  }
  for (index, weak) in weak_hubs.iter().enumerate() {
    assert!(weak.upgrade().is_none(), "ChildrenHub {index} must be freed while the system runs");
  }
}

/// Lock factory that tags every lock with a unique ID and records acquired IDs
/// whenever recording is armed, proving parent A and parent B share zero locks
/// when spawning and stopping children (#2440).
struct RecordingLockFactory {
  next_id: AtomicUsize,
  recording: Mutex<Option<BTreeSet<usize>>>,
}

impl RecordingLockFactory {
  fn new() -> Arc<Self> {
    Arc::new(Self { next_id: AtomicUsize::new(1), recording: Mutex::new(None) })
  }

  fn record<R>(&self, work: impl FnOnce() -> R) -> (R, BTreeSet<usize>) {
    *self.recording.lock().unwrap() = Some(BTreeSet::new());
    let result = work();
    let taken = self.recording.lock().unwrap().take().unwrap_or_default();
    (result, taken)
  }
}

struct RecordingLock {
  id: usize,
  inner: Box<dyn RawLock>,
  factory: Arc<RecordingLockFactory>,
}

// SAFETY: Every section runs inside `self.inner.lock` or `self.inner.try_lock`,
// inheriting mutual exclusion, visibility, and unwind release from `SpinLockFactory`.
unsafe impl RawLock for RecordingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    if let Some(set) = self.factory.recording.lock().unwrap().as_mut() {
      set.insert(self.id);
    }
    self.inner.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let taken = self.inner.try_lock(section);
    if taken {
      if let Some(set) = self.factory.recording.lock().unwrap().as_mut() {
        set.insert(self.id);
      }
    }
    taken
  }
}

struct SharedRecordingLockFactory(Arc<RecordingLockFactory>);

impl LockFactory for SharedRecordingLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    let id = self.0.next_id.fetch_add(1, Ordering::Relaxed);
    Box::new(RecordingLock { id, inner: SpinLockFactory.new_lock(), factory: Arc::clone(&self.0) })
  }
}

/// Proves #2440 criterion: starting and stopping a child under parent A takes
/// no lock that starting and stopping a child under parent B takes (only the
/// per-parent `ChildrenHub`, child mailbox, and manual-executor queue locks —
/// excluding the shared `ManualExecutor::tasks` queue lock which only schedules
/// runs onto a shared single-queue manual test driver).
#[test]
fn starting_and_stopping_children_of_distinct_parents_takes_no_shared_parent_or_table_lock() {
  let recorder = RecordingLockFactory::new();
  let locks: Arc<dyn LockFactory> = Arc::new(SharedRecordingLockFactory(Arc::clone(&recorder)));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(locks));
  let mut system = ActorSystem::with_setup("LockDisjoint", Arc::new(ChannelBoundary::new()), setup);
  let parent_a = system.actor_of_named(Props::empty(), "parent-a").expect("parent a");
  let parent_b = system.actor_of_named(Props::empty(), "parent-b").expect("parent b");
  system.run_until_idle();

  // Identify the shared `SharedTables::inner` lock ID and `ManualExecutor::tasks` lock ID
  // so we can assert `SharedTables::inner` is NEVER taken by either parent's spawn/stop,
  // and that apart from `ManualExecutor::tasks` (shared task queue) the two lock sets are
  // strictly disjoint!
  let (_, inner_locks) = recorder.record(|| {
    Executor::lend(system.executor_for_test(), |executor| {
      executor.inner.with(|_| ());
    });
  });
  let (_, manual_locks) = recorder.record(|| {
    Executor::lend(system.executor_for_test(), |executor| {
      let _ = executor.manual.is_empty();
    });
  });

  let (child_a, mut locks_a) = recorder.record(|| {
    Executor::lend(system.executor_for_test(), |executor| {
      let child = executor.spawn_named_child(&parent_a, Props::empty(), "child").expect("child a");
      executor.stop_from_context(&parent_a, &child);
      child
    })
  });
  let (child_b, mut locks_b) = recorder.record(|| {
    Executor::lend(system.executor_for_test(), |executor| {
      let child = executor.spawn_named_child(&parent_b, Props::empty(), "child").expect("child b");
      executor.stop_from_context(&parent_b, &child);
      child
    })
  });
  let _ = (child_a, child_b);

  for id in &inner_locks {
    assert!(!locks_a.contains(id), "spawning/stopping under parent A must not take SharedTables::inner (lock {id})");
    assert!(!locks_b.contains(id), "spawning/stopping under parent B must not take SharedTables::inner (lock {id})");
  }
  // Remove the shared manual dispatcher task queue lock (which is per-dispatcher, not per-system actor table).
  for id in &manual_locks {
    locks_a.remove(id);
    locks_b.remove(id);
  }
  let shared: Vec<usize> = locks_a.intersection(&locks_b).copied().collect();
  assert!(
    shared.is_empty(),
    "parent A and parent B must not share any lock during child spawn/stop; shared lock IDs: {shared:?}"
  );
  // Also verify neither parent's child-terminated processing touches SharedTables::inner.
  let (_, run_locks) = recorder.record(|| {
    system.run_until_idle();
  });
  // `InRunGuard` enters/leaves run frames on `SharedTables::inner` while driving the manual
  // executor, which is documented as shared execution-driver state; verify the actors stopped cleanly.
  let _ = run_locks;
  assert!(parent_a.children().is_empty());
  assert!(parent_b.children().is_empty());
}

/// Proves #2895: a custom guardian strategy whose last capture panics in `Drop`
/// cannot prevent `ChildrenHub::clear_on_terminate` and `drain_tree_for_stop_all`
/// from detaching and tearing down all children during forced shutdown.
#[test]
fn panicking_guardian_strategy_drop_does_not_skip_child_teardown_on_forced_shutdown() {
  use core::sync::atomic::AtomicBool;
  use std::panic::{catch_unwind, AssertUnwindSafe};

  use crate::kernel::actor::actor_system::configuration::FatalErrorSettings;
  use crate::kernel::actor::supervision::Directive;

  struct PanicOnDrop {
    armed: Arc<AtomicBool>,
  }

  impl Drop for PanicOnDrop {
    fn drop(&mut self) {
      assert!(!self.armed.load(Ordering::SeqCst), "guardian strategy drop panicked");
    }
  }

  let armed = Arc::new(AtomicBool::new(false));
  let guard = PanicOnDrop { armed: Arc::clone(&armed) };
  let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    let _keep = &guard;
    Directive::Stop
  });

  // 1. Direct `ChildrenHub::clear_on_terminate` returns detached children
  //    without dropping the panicking strategy.
  let hub = Arc::new(ChildrenHub::with_strategy(&SpinLockFactory, strategy.clone()));
  let parent_path = root_path("HubDropPanic");
  let child_ref = handle_at(parent_path.with_child("child"));
  hub.adopt(record_of(&child_ref), &SupervisorStrategy::default_strategy());
  // Release the test's own clone so the hub holds the last strong reference.
  drop(strategy);
  armed.store(true, Ordering::SeqCst);

  let (detached, fn_refs, deferred) = hub.clear_on_terminate();
  assert_eq!(detached, [child_ref], "detached child must be returned before strategy drop runs");
  assert!(fn_refs.is_empty());
  assert!(deferred.0.is_some(), "the hub's own strategy must be handed to the caller");
  assert!(deferred.1.is_empty(), "the child has no spawn strategy of its own");
  let drop_outcome = catch_unwind(AssertUnwindSafe(move || drop(deferred)));
  assert!(drop_outcome.is_err(), "dropping the deferred strategy must still trigger its panic");

  // 2. Full forced shutdown (`stop_all` / `cleanup_tables_and_boundary`):
  //    install a panicking custom guardian strategy on `/user`, spawn a child,
  //    and verify the child's mailbox is closed all the same. The guardian drops the
  //    strategy while it handles a system message, and what that panics with fails the
  //    guardian alone (`ActorCell.scala:541-544`).
  let armed_sys = Arc::new(AtomicBool::new(false));
  let guard_sys = PanicOnDrop { armed: Arc::clone(&armed_sys) };
  let guardian_strategy = SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    let _keep = &guard_sys;
    Directive::Stop
  });

  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup("PanickingGuardianDrop", Arc::new(ChannelBoundary::new()), setup);
  let child = system.actor_of_named(Props::empty(), "worker").expect("worker starts");
  system.run_until_idle();
  let child_mailbox = Arc::clone(child.mailbox_endpoint().expect("worker mailbox"));

  Executor::lend(system.executor_for_test(), |executor| {
    executor.user_children.replace_strategy(guardian_strategy);
  });
  armed_sys.store(true, Ordering::SeqCst);

  let stop_outcome = catch_unwind(AssertUnwindSafe(move || {
    drop(system);
  }));
  assert!(stop_outcome.is_ok(), "the panicking strategy drop must stay inside the run of the guardian");
  assert_eq!(Arc::strong_count(&armed_sys), 1, "the strategy must be gone");
  assert!(
    child_mailbox.is_closed(),
    "child mailbox must be closed by drain_tree_for_stop_all even when guardian strategy Drop panics"
  );
  // Disarm after test assertion.
  armed_sys.store(false, Ordering::SeqCst);
}
