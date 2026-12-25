// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values the executor releases, and user code it calls, run outside the
//! lock they were taken under (#401).
//!
//! A probe re-enters the kernel locks from its `Drop` (or the decider) through
//! operations that take them: the executor's tables, its actor tree and its
//! dispatcher's tasks, and the gate and the queue of each mailbox it names.
//! The kernel's spin lock is not re-entrant, so a release inside a lock never
//! returns; each scenario runs on its own thread and fails when it does not
//! finish in time.

use crate::kernel::tests::dilated;
use alloc::boxed::Box;
use core::{
  any::Any,
  mem,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};

use spin::Mutex;

use super::*;
use crate::kernel::{
  actor::actor_path::RootActorPath,
  actor::actor_system::WeakActorSystem,
  actor::dispatch_settings::{DispatchSettings, MailboxDefinition},
  actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting},
  dispatch::mailbox::Mailbox,
  executor::{ActorCell, SharedTables},
  sync::{LockCell, Weak},
  tests::finishes_within,
};
use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::actor::dispatch_settings::PushTimeout;
use crate::kernel::actor::supervision::{FailureKind, RestartWindow};
/// Runs `scenario` and fails when it does not finish within 20 seconds:
/// `released` re-entered the lock it was released under.
use core::any;
fn finishes(released: &str, scenario: impl FnOnce() + Send + 'static) {
  finishes_within(dilated(Duration::from_secs(20)), released, scenario);
}

type CauseSlot = LockCell<Option<Box<dyn Any + Send>>>;

/// The kernel locks a probe takes, each once: the executor's tables, its
/// actor tree and its dispatcher's tasks, the gate and the queue of each
/// mailbox, and the slot of a failure's cause.
#[derive(Default)]
struct Locks {
  tables: Mutex<Weak<SharedTables>>,
  mailboxes: Mutex<Vec<Weak<Mailbox<ActorCell>>>>,
  cause: Mutex<Weak<CauseSlot>>,
}

impl Locks {
  fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  fn of_executor(&self, executor: &Executor) {
    *self.tables.lock() = executor.self_shared();
  }

  fn of_mailbox(&self, actor: &ActorRef) {
    if actor.mailbox_endpoint().is_some() {
      self.mailboxes.lock().push(actor.mailbox_weak());
    }
  }

  fn of_dead_letter_listener(&self, executor: &Executor) {
    let listener = executor.inner.with(|s| s.dead_letter_listener.clone()).expect("the system starts its listener");
    self.of_mailbox(&listener);
  }

  fn of_cause(&self, cause: &ErrorCause) {
    if let ErrorCause::Captured { slot, .. } = cause {
      *self.cause.lock() = Arc::downgrade(slot);
    }
  }

  fn tables(&self) -> Option<Arc<SharedTables>> {
    self.tables.lock().upgrade()
  }

  /// Takes every lock that is still alive, and returns the number of actors
  /// the tables held, or `None` once the executor is gone.
  fn enter(&self) -> Option<usize> {
    for mailbox in self.mailboxes.lock().iter().filter_map(Weak::upgrade) {
      mailbox.has_cell();
      mailbox.number_of_messages();
    }
    if let Some(slot) = self.cause.lock().upgrade() {
      slot.with(|_| ());
    }
    let tables = self.tables()?;
    tables.user_guardian().child_by_name("lock-release-probe");
    tables.manual.is_empty();
    Some(tables.actor_count())
  }
}

fn executor() -> Executor {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "LockRelease")));
  Executor::new(root, Arc::new(ChannelBoundary::new()))
}

fn bounded_watcher(executor: &Executor) -> ActorRef {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher("bounded-one", MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO));
  executor.set_dispatch_settings(settings);
  executor.try_spawn_user(Props::new(|| Guardian).with_dispatcher("bounded-one"), None).unwrap()
}

/// A watch value that takes the kernel locks and drives the system when it is
/// dropped.
struct WatchValue {
  locks: Arc<Locks>,
  system: WeakActorSystem,
}

impl PartialEq for WatchValue {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.locks, &other.locks)
  }
}

impl Drop for WatchValue {
  fn drop(&mut self) {
    self.locks.enter();
    self.system.run_one();
  }
}

#[test]
fn unwatching_releases_a_refused_watch_value_outside_the_watchers_mailbox_lock() {
  finishes("dropping the watch value", || {
    let system =
      ActorSystem::with_failure_catcher("LockReleaseWatch", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
    let weak = system.downgrade();
    let locks = Locks::new();
    let value = Arc::new(WatchValue { locks: Arc::clone(&locks), system: weak.clone() });
    let retained = Arc::downgrade(&value);
    Executor::lend(system.executor_for_test(), |executor| {
      locks.of_executor(executor);
      locks.of_dead_letter_listener(executor);
      let refused = bounded_watcher(executor);
      let accepted = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
      let watchee = executor.try_spawn_user(Props::new(|| Guardian), None).unwrap();
      for actor in [&refused, &accepted, &watchee] {
        locks.of_mailbox(actor);
      }
      executor.run_until_idle();
      executor.watch_with(&refused, &watchee, value);
      executor.run_until_idle();
      executor.stop(&watchee);
      refused.tell("filler", refused.clone());
      executor.run_until_idle();

      assert!(executor.mailbox_of(&accepted).unwrap().suspend());
      executor.watch(&accepted, &watchee);
      executor.run_until_idle();

      assert!(retained.upgrade().is_some());
      weak.unwatch(&refused, &watchee);
      executor.run_until_idle();
      assert!(retained.upgrade().is_none());
      assert_eq!(executor.queued_notices.load(Ordering::Relaxed), 1);
    });
  });
}

/// A decider's capture that takes the kernel locks when it is dropped.
struct DeciderCapture {
  locks: Arc<Locks>,
  reentered: Arc<AtomicBool>,
}

impl Drop for DeciderCapture {
  fn drop(&mut self) {
    let read_actor_table = self.locks.enter().is_some_and(|actors| actors > 0);
    self.reentered.store(read_actor_table, Ordering::SeqCst);
  }
}

#[test]
fn aborting_an_external_child_releases_its_decider_outside_the_executor_locks() {
  finishes("dropping the decider's capture", || {
    let executor = executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    let watchee = executor.try_spawn_user(Props::empty(), Some("watchee")).unwrap();
    executor.run_until_idle();

    let reentered = Arc::new(AtomicBool::new(false));
    let locks = Locks::new();
    locks.of_executor(&executor);
    locks.of_mailbox(&parent);
    locks.of_mailbox(&watchee);
    let capture = Arc::new(DeciderCapture { locks: Arc::clone(&locks), reentered: Arc::clone(&reentered) });
    let weak_capture = Arc::downgrade(&capture);
    let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, _| {
      assert!(capture.locks.tables().is_some());
      Directive::Stop
    });
    executor.stop(&parent);
    let child = executor.try_spawn_child_from_weak(&parent, Props::empty(), Some("child"), strategy).unwrap();
    locks.of_mailbox(&child);
    let weak_child = child.mailbox_weak();
    executor.watch(&child, &watchee);
    executor.run_until_idle();
    assert!(executor.is_actor_terminated(&child));
    drop(child);

    assert!(weak_child.upgrade().is_none());
    assert!(weak_capture.upgrade().is_none());
    assert!(reentered.load(Ordering::SeqCst));
  });
}

#[test]
fn an_explicit_decider_runs_and_releases_its_capture_outside_the_executor_locks() {
  finishes("the decider or the drop of its capture", || {
    let executor = catching_executor("LockRelease");
    let top = executor.try_spawn_user(Props::empty(), Some("top")).unwrap();
    let parent = executor.spawn_child(&top, Props::empty(), Some("parent"), SupervisorStrategy::default_strategy());
    executor.run_until_idle();

    // A guardian asks the strategy given at the spawn for every failure only
    // when it is all-for-one.
    let guardian = executor.system_guardian.clone();
    let all_for_one = SupervisorStrategy::all_for_one(10, RestartWindow::Unbounded);
    for (parent, strategy) in [(parent, SupervisorStrategy::default_strategy()), (guardian, all_for_one)] {
      let reentered = Arc::new(AtomicBool::new(false));
      let locks = Locks::new();
      locks.of_executor(&executor);
      locks.of_mailbox(&top);
      locks.of_mailbox(&parent);
      let capture = Arc::new(DeciderCapture { locks: Arc::clone(&locks), reentered: Arc::clone(&reentered) });
      let weak_capture = Arc::downgrade(&capture);
      let calls = Arc::new(AtomicUsize::new(0));
      let called = Arc::clone(&calls);
      let strategy = strategy.with_decider(move |child, cause| {
        assert!(capture.locks.enter().is_some());
        assert_eq!(cause.kind(), FailureKind::Killed);
        assert!(capture.locks.tables().unwrap().has_entry(child));
        called.fetch_add(1, Ordering::SeqCst);
        Directive::Stop
      });
      let child = executor.spawn_child(&parent, Props::empty(), Some("child"), strategy);
      locks.of_mailbox(&child);
      executor.run_until_idle();
      child.tell(Kill, executor.dead_letters());
      executor.run_until_idle();

      assert_eq!(calls.load(Ordering::SeqCst), 1);
      assert!(executor.is_actor_terminated(&child));
      assert!(weak_capture.upgrade().is_none());
      assert!(reentered.load(Ordering::SeqCst));
    }
  });
}

/// A failure payload that takes the kernel locks when it is dropped.
struct WaitPayload {
  locks: Arc<Locks>,
  dropped: Arc<AtomicUsize>,
}

impl Drop for WaitPayload {
  fn drop(&mut self) {
    self.locks.enter();
    self.dropped.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn stopping_a_parent_drops_its_replaced_restart_wait_reason_outside_the_executor_lock() {
  finishes("dropping the replaced wait reason", || {
    let executor = executor();
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    executor.run_until_idle();

    let dropped = Arc::new(AtomicUsize::new(0));
    let locks = Locks::new();
    locks.of_executor(&executor);
    locks.of_mailbox(&parent);
    let payload = WaitPayload { locks: Arc::clone(&locks), dropped: Arc::clone(&dropped) };
    let cause = ErrorCause::from_payload(Box::new(payload));
    locks.of_cause(&cause);
    let failure = Failure {
      child: parent.clone(),
      kind: FailureKind::MessageHandling,
      cause_name: "RuntimeException",
      message: Some(String::from("boom")),
      cause_type: any::type_name::<Box<dyn any::Any + Send>>(),
      cause_payload: Some(cause),
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    let cause = RestartCause::of(&failure);
    drop(failure);
    executor.register_parent_strategy(parent.clone(), SupervisorStrategy::one_for_one(3));
    parent.children_hub().expect("parent hub").set_waiting_for_test(Some(WaitReason::Recreation(cause)));

    let stopped = executor.stop_children_and_wait(&parent, WaitReason::Termination);
    assert!(!stopped, "a parent without children does not wait for them");
    assert_eq!(dropped.load(Ordering::SeqCst), 1, "the replaced wait reason's payload was dropped once");
  });
}

#[test]
fn zero_receive_timeout_and_gather_runs_drop_handles_outside_executor_lock() {
  finishes("zero receive timeout and gather_runs handle drop", || {
    struct ZeroTimeoutActor {
      got_timeout: Arc<AtomicBool>,
    }
    impl Actor for ZeroTimeoutActor {
      fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
        context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::ZERO));
        Ok(())
      }

      fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        if message.is::<ReceiveTimeout>() {
          self.got_timeout.store(true, Ordering::SeqCst);
          context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
        }
        Ok(())
      }
    }

    let executor = executor();
    let got_timeout = Arc::new(AtomicBool::new(false));
    let actor = executor
      .try_spawn_user(
        Props::new({
          let got_timeout = Arc::clone(&got_timeout);
          move || ZeroTimeoutActor { got_timeout: Arc::clone(&got_timeout) }
        }),
        Some("timeout-actor"),
      )
      .unwrap();
    let orphan = executor.try_spawn_user(Props::empty(), Some("orphan-actor")).unwrap();
    executor.run_until_idle();

    let locks = Locks::new();
    locks.of_executor(&executor);
    locks.of_mailbox(&actor);
    locks.of_mailbox(&orphan);

    assert!(got_timeout.load(Ordering::SeqCst), "zero receive timeout must fire through real path");
    assert!(locks.enter().is_some());

    // Record `orphan` in `orphaned_stopping` and verify `drain_tree_for_stop_all`
    // collects both active and orphaned stopping actors outside `SharedTables::inner`.
    let orphaned = executor.inner.with(|s| {
      s.orphaned_stopping.insert(orphan.key(), orphan.downgrade());
      executor.has_orphaned_stopping.store(true, Ordering::Release);
      mem::take(&mut s.orphaned_stopping)
    });
    let (actors, fn_refs, deferred_strategies, deferred_waits) = executor.drain_tree_for_stop_all(orphaned);
    assert!(actors.contains(&actor), "active tree actor handle must be collected");
    assert!(actors.contains(&orphan), "orphaned stopping actor handle must be collected");
    drop(actors);
    drop(fn_refs);
    drop(deferred_strategies);
    drop(deferred_waits);
    assert!(locks.enter().is_some());
  });
}
