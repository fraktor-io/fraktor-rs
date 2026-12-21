// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the extension registry and for named top-level actors.
//!
//! The registry's re-entrancy and panic behaviour, and the name rules of
//! `ActorSystem::actor_of_named`, are not cases of a ported Pekko spec;
//! they are recorded here, outside the ledger, as the design of issue #193
//! requires.

use alloc::string::ToString;
use alloc::sync::Arc;
use core::any::TypeId;
use core::sync::atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::error::ConfigurationException;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::error::InvalidActorNameException;
use crate::kernel::actor::extension::{Extension, ExtensionEntry, ExtensionError, ExtensionId};
use crate::kernel::actor::Props;
use crate::kernel::tests::ChannelBoundary;

use std::{panic, sync::mpsc, thread};
fn new_system() -> ActorSystem {
  ActorSystem::new("extension-unit", Arc::new(ChannelBoundary::new()))
}

/// An id whose creation requests its own id again.
#[derive(Clone)]
struct ReentrantId {
  creations: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct ReentrantExtension;

impl Extension for ReentrantExtension {}

impl ExtensionId for ReentrantId {
  type Ext = ReentrantExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<ReentrantExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    // The inner request finds this id marked as being created and fails;
    // the creation returns that failure unchanged.
    system.register_extension(self)?;
    Ok(ReentrantExtension)
  }
}

#[test]
fn reentrant_creation_fails_with_in_progress_and_is_not_retried() {
  let mut system = new_system();
  let id = ReentrantId { creations: Arc::new(AtomicUsize::new(0)) };

  let error = system.register_extension(&id).expect_err("re-entrant creation fails");
  assert_eq!(error.cause_name(), "ExtensionInProgress");
  assert_eq!(id.creations.load(Ordering::SeqCst), 1);

  // The failure is kept: a later request returns it without creating again.
  let again = system.register_extension(&id).expect_err("the kept failure is returned");
  assert_eq!(again, error);
  assert_eq!(id.creations.load(Ordering::SeqCst), 1);
}

struct LookupOnDrop {
  system: WeakActorSystem,
  id: ReentrantId,
  calls: Arc<AtomicUsize>,
}

impl Drop for LookupOnDrop {
  fn drop(&mut self) {
    self
      .system
      .register_extension_with(&self.id, |_| panic!("the extension is already registered"))
      .expect("a discarded factory may reenter the registry from Drop");
    self.calls.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn weak_extension_registration_releases_factories_and_does_not_retain_the_system() {
  let system = new_system();
  let weak_system = system.downgrade();
  let calls = Arc::new(AtomicUsize::new(0));
  let id = ReentrantId { creations: Arc::clone(&calls) };
  let installed = weak_system.register_extension_with(&id, |_| Ok(ReentrantExtension)).unwrap();
  let lookup = LookupOnDrop { system: system.downgrade(), id: id.clone(), calls: Arc::clone(&calls) };

  let returned = weak_system
    .register_extension_with(&id, move |_| {
      drop(lookup);
      panic!("the cached extension takes precedence")
    })
    .unwrap();

  assert!(Arc::ptr_eq(&installed, &returned));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  let retained = Arc::downgrade(&installed);
  drop(installed);
  drop(returned);
  drop(system);
  assert!(retained.upgrade().is_none());
}

/// An id whose creation always panics, counting its attempts.
#[derive(Default)]
struct PanickingId {
  calls: AtomicUsize,
}

#[derive(Debug)]
struct PanickingExtension;

impl Extension for PanickingExtension {}

impl ExtensionId for PanickingId {
  type Ext = PanickingExtension;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<PanickingExtension, ExtensionError> {
    self.calls.fetch_add(1, Ordering::SeqCst);
    panic!("creation panics");
  }
}

#[test]
fn panicked_creation_propagates_and_later_requests_get_the_kept_failure() {
  let mut system = new_system();
  let id = PanickingId::default();

  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.register_extension(&id)));
  assert!(outcome.is_err(), "the panic propagates out of register_extension");

  let error = system.register_extension(&id).expect_err("the creation failure is kept");
  assert_eq!(error.cause_name(), "ExtensionCreationPanicked");
  let looked_up = system.extension(&id).expect_err("the lookup returns the kept failure");
  assert_eq!(looked_up, error);
  assert!(!system.has_extension(&id));
  assert_eq!(id.calls.load(Ordering::SeqCst), 1, "a kept failure is not retried");
}

/// An id whose creation re-enters its own registration, keeps the re-entry
/// failure, and then panics.
struct ReenteringPanicId;

impl ExtensionId for ReenteringPanicId {
  type Ext = PanickingExtension;

  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    Some(ExtensionError::new("RecursiveRegistration", "the creation reached its own id"))
  }

  fn create_extension(&self, system: &mut ActorSystem) -> Result<PanickingExtension, ExtensionError> {
    let nested = system.register_extension(self).expect_err("the re-entry fails");
    assert_eq!(nested.cause_name(), "RecursiveRegistration");
    panic!("creation panics after the re-entry");
  }
}

#[test]
fn panicked_creation_keeps_the_reentry_failure_it_recorded() {
  let mut system = new_system();

  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| system.register_extension(&ReenteringPanicId)));
  assert!(outcome.is_err(), "the panic propagates out of register_extension");

  let error = system.register_extension(&ReenteringPanicId).expect_err("the re-entry failure is kept");
  assert_eq!(error.cause_name(), "RecursiveRegistration");
}

/// An id whose creation re-enters via weak, typed, lookup, and membership calls
/// on the same thread, then completes normally.
struct SameThreadReentryProbeId;

#[derive(Debug)]
struct SameThreadReentryProbeExtension;

impl Extension for SameThreadReentryProbeExtension {}

impl ExtensionId for SameThreadReentryProbeId {
  type Ext = SameThreadReentryProbeExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<SameThreadReentryProbeExtension, ExtensionError> {
    let weak = system.downgrade();
    let weak_err = weak.register_extension_with(self, |_| panic!("re-entrant weak factory must not run")).unwrap_err();
    assert_eq!(weak_err.cause_name(), "ExtensionInProgress");

    let typed_err =
      weak.register_typed_extension_with(self, |_| panic!("re-entrant typed factory must not run")).unwrap_err();
    assert_eq!(typed_err.cause_name(), "ExtensionInProgress");

    let lookup_err = system.extension(self).unwrap_err();
    assert_eq!(lookup_err.cause_name(), "ExtensionInProgress");
    assert!(!system.has_extension(self));

    Ok(SameThreadReentryProbeExtension)
  }
}

#[test]
fn same_thread_reentry_via_weak_typed_and_lookup_fails_immediately_without_deadlock() {
  let mut system = new_system();
  let created = system.register_extension(&SameThreadReentryProbeId).expect("creation finishes after re-entry checks");
  assert!(system.has_extension(&SameThreadReentryProbeId));
  let looked_up = system.extension(&SameThreadReentryProbeId).expect("lookup returns created extension");
  assert!(Arc::ptr_eq(&created, &looked_up));
}

#[test]
fn duplicate_top_level_name_is_refused() {
  let mut system = new_system();
  let first = system.actor_of_named(Props::empty(), "uniqueName").expect("the first actor starts");
  assert_eq!(first.path().elements(), alloc::vec!["user".to_string(), "uniqueName".to_string()]);

  let error = system.actor_of_named(Props::empty(), "uniqueName").expect_err("the name is taken");
  assert_eq!(error.to_string(), "actor name [uniqueName] is not unique!");

  system.terminate();
}

#[test]
fn top_level_name_is_reusable_after_the_actor_stops() {
  let mut system = new_system();
  let first = system.actor_of_named(Props::empty(), "recycled").expect("the first actor starts");
  system.stop(&first);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&first));

  let second = system.actor_of_named(Props::empty(), "recycled").expect("the name is free again");
  assert_ne!(first, second);
  assert_eq!(second.path().name(), "recycled");

  system.terminate();
}

#[test]
fn invalid_top_level_names_are_refused_with_the_validation_message() {
  let mut system = new_system();
  for (name, expected) in [
    ("", "actor name must not be empty"),
    ("$hallo", "Invalid actor path element [$hallo]"),
    ("üß", "Invalid actor path element [üß]"),
    ("a/b", "Invalid actor path element [a/b]"),
  ] {
    let error = system.actor_of_named(Props::empty(), name).expect_err("the name is refused");
    assert!(error.to_string().starts_with(expected), "name {name:?}: got {error}");
  }

  system.terminate();
}

#[test]
fn named_actor_on_a_terminated_system_returns_terminating() {
  let mut system = new_system();
  system.terminate();

  for error in [
    system.actor_of_named(Props::empty(), "late").expect_err("the system is terminated"),
    system.try_actor_of(Props::empty(), Some("late")).expect_err("the system is terminated"),
    system.try_actor_of(Props::empty(), None).expect_err("the system is terminated"),
  ] {
    assert_eq!(error, ActorCreationError::IllegalState(IllegalStateException::terminating()));
    assert!(error.is::<IllegalStateException>());
    assert!(!error.is::<InvalidActorNameException>());
    assert!(!error.is::<ConfigurationException>());
    assert_eq!(error.to_string(), "cannot create children while terminating or terminated");
  }
}

#[test]
fn register_extension_then_returns_immediately_when_vacant_or_created() {
  let system = new_system();
  let weak = system.downgrade();
  let id = ReentrantId { creations: Arc::new(AtomicUsize::new(0)) };
  let immediate = |_, _| panic!("immediate paths must not run on_complete");

  let first = weak.register_extension_then(&id, 11_u32, |_| Ok(ReentrantExtension), immediate);
  let (state, created) = first.expect("vacant registration resolves immediately");
  assert_eq!(state, 11);
  let second = weak.register_extension_then(&id, 22_u32, |_| panic!("already created"), immediate);
  let (state, found) = second.expect("created extension resolves immediately");
  assert_eq!(state, 22);
  assert!(Arc::ptr_eq(&created.expect("creation succeeded"), &found.expect("lookup succeeded")));
}

/// Starts a weak creation of `id` on another thread, blocked in its factory
/// until the returned sender releases it, to fail when `fails`.
fn blocked_creator(
  system: &ActorSystem,
  id: &ReentrantId,
  fails: bool,
) -> (thread::JoinHandle<bool>, mpsc::Sender<()>) {
  let (weak, id) = (system.downgrade(), id.clone());
  let ((entered_tx, entered_rx), (release_tx, release_rx)) = (mpsc::channel(), mpsc::channel());
  let creator = thread::spawn(move || {
    let creating = |_: &WeakActorSystem| {
      entered_tx.send(()).unwrap();
      release_rx.recv().unwrap();
      assert!(!fails, "factory boom");
      Ok(ReentrantExtension)
    };
    let created =
      panic::catch_unwind(panic::AssertUnwindSafe(|| weak.register_extension_then(&id, (), creating, |_, _| {})));
    created.is_ok()
  });
  entered_rx.recv().unwrap();
  (creator, release_tx)
}

#[test]
fn register_extension_then_defers_without_blocking_and_notifies_on_completion_and_panic() {
  for should_panic in [false, true] {
    let system = new_system();
    let id = ReentrantId { creations: Arc::new(AtomicUsize::new(0)) };
    let (creator, release_tx) = blocked_creator(&system, &id, should_panic);

    let (notified_tx, notified) = mpsc::channel();
    let notify = move |state, result: Result<_, _>| notified_tx.send((state, result.is_ok())).unwrap();
    let deferred = system.downgrade().register_extension_then(&id, 42_u32, |_| panic!("factory must not run"), notify);
    assert!(deferred.is_none(), "in-progress creation must defer without blocking");
    assert!(notified.try_recv().is_err(), "callback must wait for completion");

    release_tx.send(()).unwrap();
    assert_eq!(creator.join().unwrap(), !should_panic);
    assert_eq!(notified.try_recv(), Ok((42, !should_panic)));
  }
}

#[test]
fn register_extension_then_isolates_a_callback_whose_creation_finished_before_it_subscribed() {
  let system = new_system();
  let id = ReentrantId { creations: Arc::new(AtomicUsize::new(0)) };
  let (creator, release_tx) = blocked_creator(&system, &id, false);
  // Publication closes the latch after `reserve` hands it to the waiter and
  // before the waiter subscribes, so the waiter runs its callback itself.
  let registry = system.executor_for_test().extension_registry().unwrap();
  let Some(ExtensionEntry::Creating { pending, .. }) = registry.get(TypeId::of::<ReentrantId>()) else {
    panic!("the creator holds the reservation");
  };
  pending.notify_waiters(&ExtensionEntry::Failed(ExtensionError::not_registered()));

  let waiter = system.downgrade();
  let deferred = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    waiter.register_extension_then(&id, (), |_| panic!("factory must not run"), |_, _| panic!("callback boom"))
  }));
  assert!(matches!(deferred, Ok(None)), "the late callback's panic escaped to the waiter");
  release_tx.send(()).unwrap();
  assert!(creator.join().unwrap());
}
