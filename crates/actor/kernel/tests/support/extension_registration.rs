// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_kernel::kernel::actor::extension::Extension;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionCreationTimeout;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionId;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;

use super::extension_registry_host::{
  dilated, observe_next_wait, panic_text, receive, spawn, Boundary, HostMode, WaitEvent, FACTORY_PANIC,
};

struct Pause {
  entered: Sender<()>,
  release: Receiver<()>,
}

impl Pause {
  fn hold(self) {
    self.entered.send(()).unwrap();
    receive(&self.release, "release factory");
  }
}

fn pause() -> (Pause, Receiver<()>, Sender<()>) {
  let (entered, wait_for_entry) = mpsc::channel();
  let (release, wait_for_release) = mpsc::channel();
  (Pause { entered, release: wait_for_release }, wait_for_entry, release)
}

fn classic_system(names_context: bool) -> ActorSystem {
  ActorSystem::new("extension-registration", Arc::new(Boundary::with_contexts(names_context)))
}

#[derive(Debug)]
struct Marker;

impl Extension for Marker {}

#[derive(Default)]
struct Id {
  before_reserve: Option<Sender<()>>,
  classic_factory: Mutex<Option<Pause>>,
  fail_reentry: bool,
}

impl ExtensionId for Id {
  type Ext = Marker;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Marker, ExtensionError> {
    let pause = self.classic_factory.lock().unwrap().take().expect("only the first factory runs");
    pause.hold();
    Ok(Marker)
  }

  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    if let Some(before_reserve) = &self.before_reserve {
      before_reserve.send(()).unwrap();
    }
    self.fail_reentry.then(reentry_error)
  }
}

pub(super) fn reentry_error() -> ExtensionError {
  ExtensionError::new("RecursiveRegistration", "factory requested its own id")
}

fn factory_error() -> ExtensionError {
  ExtensionError::new("FactoryFailed", "factory returned its error")
}

type Registration = Result<Arc<Marker>, ExtensionError>;
type Reply = Result<Registration, String>;

#[test]
fn weak_registration_rejects_a_coordinator_from_another_system() {
  let mut target = classic_system(false);
  let mut foreign = classic_system(false);
  let coordinator = CoordinatedShutdownId.create_extension(&mut foreign).expect("coordinator for the foreign system");
  let result = target.downgrade().register_extension_with(&CoordinatedShutdownId, |_| Ok(coordinator));

  let termination = target.terminate();
  foreign.run_until_idle();
  target.run_until_idle();
  assert!(
    termination.is_completed() && !foreign.is_terminated(),
    "terminating the registration system must complete its own termination and leave the foreign system running \
     (target completed: {}, foreign terminated: {})",
    termination.is_completed(),
    foreign.is_terminated(),
  );

  let error = result.err().expect("registration must reject a coordinator owned by a different system");
  assert_eq!(error.cause_name(), "ExtensionSystemMismatch");
  assert!(!target.has_extension(&CoordinatedShutdownId));
  assert_eq!(target.extension(&CoordinatedShutdownId).err(), Some(error.clone()));
  let retry = target.downgrade().register_extension_with(&CoordinatedShutdownId, |_| panic!("the failure is retained"));
  assert_eq!(retry.err(), Some(error));
}

#[test]
fn extension_prereview_waiting_context_can_unblock_creator() {
  let setup = ActorSystemSetup::empty().with_setup(ExtensionCreationTimeout::new(dilated(Duration::from_millis(250))));
  let system = ActorSystem::with_setup("extension-timeout", Arc::new(Boundary::default()), setup);
  let (pause, factory_entered, release) = pause();
  let owner = system.downgrade();
  let owner_done = spawn(HostMode::NamedCatchable, move || {
    owner.register_extension_with(&Id::default(), |_| {
      pause.hold();
      Ok(Marker)
    })
  });
  receive(&factory_entered, "owner reserved its id");

  let waiter = system.downgrade();
  let waiter_done = spawn(HostMode::NamedCatchable, move || {
    let result = waiter.register_extension_with(&Id::default(), |_| panic!("only the owner can create"));
    release.send(()).unwrap();
    result
  });
  let error = receive(&waiter_done, "the factory's dependency timed out").unwrap().unwrap_err();
  assert_eq!(error.cause_name(), "ExtensionCreationTimedOut");
  let installed = receive(&owner_done, "factory released by its dependency").unwrap().unwrap();
  assert!(Arc::ptr_eq(&installed, &system.extension(&Id::default()).unwrap()));
}

#[test]
fn typed_registration_waits_past_classic_deadline() {
  for failure in [None, Some(factory_error())] {
    assert_typed_wait_shares_result(failure);
  }
}

fn assert_typed_wait_shares_result(failure: Option<ExtensionError>) {
  let setup = ActorSystemSetup::empty().with_setup(ExtensionCreationTimeout::new(dilated(Duration::from_millis(40))));
  let system = ActorSystem::with_setup("typed-extension-wait", Arc::new(Boundary::default()), setup);
  let (pause, entered, release) = pause();
  let owner = system.downgrade();
  let outcome = failure.clone();
  let owner_done = spawn(HostMode::NamedCatchable, move || {
    owner.register_typed_extension_with(&Id::default(), |system| {
      pause.hold();
      system.system_actor_of(Props::empty(), "extension-service").expect("the factory starts one system actor");
      outcome.map_or(Ok(Marker), Err)
    })
  });
  receive(&entered, "the factory reserved the extension");

  let typed = system.downgrade();
  let (report, events) = mpsc::channel();
  let typed_done = spawn(HostMode::NamedCatchable, move || {
    observe_next_wait(report);
    typed.register_typed_extension_with(&Id::default(), |_| panic!("only the owner may create"))
  });
  let typed_wait = receive(&events, "typed caller joined the factory");

  let classic = system.downgrade();
  let classic_done = spawn(HostMode::NamedCatchable, move || {
    classic.register_extension_with(&Id::default(), |_| panic!("only the owner may create"))
  });
  let classic_result = receive(&classic_done, "classic caller timed out before the factory returned").unwrap();
  release.send(()).unwrap();
  assert_eq!(classic_result.unwrap_err().cause_name(), "ExtensionCreationTimedOut");
  assert_eq!(typed_wait, WaitEvent::WaitingForCompletion);
  assert_eq!(receive(&events, "typed caller was notified"), WaitEvent::Notified);
  let owner = receive(&owner_done, "factory finished").unwrap();
  let typed = receive(&typed_done, "typed caller returned").unwrap();
  let cached = system.extension(&Id::default());
  match failure {
    | Some(expected) => {
      assert_eq!(owner.unwrap_err(), expected);
      assert_eq!(typed.unwrap_err(), expected);
      assert_eq!(cached.unwrap_err(), expected);
    },
    | None => {
      let owner = owner.unwrap();
      assert!(Arc::ptr_eq(&owner, &typed.unwrap()));
      assert!(Arc::ptr_eq(&owner, &cached.unwrap()));
    },
  }
}

struct FailedFactory {
  owner: Reply,
  waiter: Registration,
  cached: Registration,
}

fn fail_factory(mode: HostMode, names_context: bool, unwind: bool) -> FailedFactory {
  let system = classic_system(names_context);
  let (pause, factory_entered, release) = pause();
  let owner = system.downgrade();
  let owner_done = spawn(mode, move || {
    owner.register_extension_with(&Id::default(), |_| {
      pause.hold();
      if unwind {
        panic::resume_unwind(Box::new(FACTORY_PANIC));
      }
      Err(factory_error())
    })
  });
  receive(&factory_entered, "factory entered");

  let waiters = [system.downgrade(), system.downgrade()].map(|waiter| {
    let (report, events) = mpsc::channel();
    let waiter_done = spawn(mode, move || {
      observe_next_wait(report);
      waiter.register_extension_with(&Id::default(), |_| panic!("only the owner can create"))
    });
    assert_eq!(receive(&events, "waiter joined the factory"), WaitEvent::Waiting);
    (events, waiter_done)
  });
  release.send(()).unwrap();
  let owner = receive(&owner_done, "factory exited");
  let [waiter, second] = waiters.map(|(events, waiter)| {
    assert_eq!(receive(&events, "waiter was notified"), WaitEvent::Notified);
    receive(&waiter, "waiter returned").unwrap()
  });
  assert_eq!(waiter.as_ref().unwrap_err(), second.as_ref().unwrap_err());
  let cached = system.extension(&Id::default());
  FailedFactory { owner, waiter, cached }
}

#[test]
fn extension_prereview_err_reaches_identified_waiters() {
  for (mode, names_context) in [(HostMode::NamedCatchable, false), (HostMode::AnonymousPassThrough, true)] {
    let failed = fail_factory(mode, names_context, false);
    assert_eq!(failed.owner.unwrap().unwrap_err(), factory_error());
    assert_eq!(failed.waiter.unwrap_err(), factory_error());
    assert_eq!(failed.cached.unwrap_err(), factory_error());
  }
}

fn assert_panicked_factory(mode: HostMode, names_context: bool) {
  let failed = fail_factory(mode, names_context, true);
  assert_eq!(failed.owner.unwrap_err(), FACTORY_PANIC);
  let error = failed.waiter.unwrap_err();
  assert_eq!(error.cause_name(), "ExtensionCreationPanicked");
  assert_eq!(failed.cached.unwrap_err(), error);
}

#[test]
fn extension_prereview_caught_panic_reaches_identified_waiter() {
  assert_panicked_factory(HostMode::NamedCatchable, false);
}

#[test]
fn extension_prereview_uncaught_panic_releases_identified_waiter() {
  assert_panicked_factory(HostMode::AnonymousPassThrough, true);
}

#[test]
fn extension_prereview_anonymous_err_is_returned_on_retry() {
  for mode in [HostMode::AnonymousCatchable, HostMode::AnonymousPassThrough] {
    let failed = fail_factory(mode, false, false);
    assert_eq!(failed.owner.unwrap().unwrap_err(), factory_error());
    assert_eq!(failed.waiter.unwrap_err(), factory_error());
    assert_eq!(failed.cached.unwrap_err(), factory_error());
  }
}

#[test]
fn extension_prereview_anonymous_panic_is_not_left_in_progress() {
  for mode in [HostMode::AnonymousCatchable, HostMode::AnonymousPassThrough] {
    assert_panicked_factory(mode, false);
  }
}

struct ActorExtension(ActorRef);

impl Extension for ActorExtension {}

struct ActorExtensionId;

impl ExtensionId for ActorExtensionId {
  type Ext = ActorExtension;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<ActorExtension, ExtensionError> {
    panic!("the factory uses a weak actor system")
  }
}

#[test]
fn extension_prereview_two_anonymous_registrations_share_the_system_actor() {
  let system = classic_system(false);
  let (pause, factory_entered, release) = pause();
  let weak = system.downgrade();
  let first = spawn(HostMode::AnonymousPassThrough, move || {
    weak.register_extension_with(&ActorExtensionId, |system| {
      pause.hold();
      Ok(ActorExtension(system.system_actor_of(Props::empty(), "registeredExtensionActor").unwrap()))
    })
  });
  receive(&factory_entered, "first actor extension entered");

  let weak = system.downgrade();
  let (report, events) = mpsc::channel();
  let second = spawn(HostMode::AnonymousPassThrough, move || {
    observe_next_wait(report);
    weak.register_extension_with(&ActorExtensionId, |_| panic!("only the owner creates the actor"))
  });
  assert_eq!(receive(&events, "second registration is waiting"), WaitEvent::Waiting);
  release.send(()).unwrap();
  let first = receive(&first, "first registration").unwrap().unwrap();
  let second = receive(&second, "second registration").unwrap().unwrap();
  assert!(Arc::ptr_eq(&first, &second));
  assert_eq!(first.0, system.extension(&ActorExtensionId).unwrap().0);
}

#[test]
fn extension_prereview_same_context_reentry_returns_without_waiting() {
  for (mode, names_context) in [(HostMode::NamedCatchable, false), (HostMode::AnonymousPassThrough, true)] {
    for fail_reentry in [false, true] {
      let system = classic_system(names_context);
      let (pause, entered, release) = pause();
      let weak = system.downgrade();
      let done = spawn(mode, move || {
        let id = Id { fail_reentry, ..Id::default() };
        weak.register_extension_with(&id, |system| {
          pause.hold();
          let nested = system.register_extension_with(&id, |_| panic!("only the outer factory can create"));
          let reason = if fail_reentry { "RecursiveRegistration" } else { "ExtensionInProgress" };
          assert_eq!(nested.unwrap_err().cause_name(), reason);
          Ok(Marker)
        })
      });
      receive(&entered, "factory entered before re-entry");
      let (report, events) = mpsc::channel();
      let weak = system.downgrade();
      let waiter = spawn(mode, move || {
        observe_next_wait(report);
        weak.register_extension_with(&Id::default(), |_| panic!("only the outer factory can create"))
      });
      assert_eq!(receive(&events, "another context is waiting"), WaitEvent::Waiting);
      release.send(()).unwrap();
      let created = receive(&done, "same-context reentry returned").unwrap();
      assert_eq!(receive(&events, "waiter was notified"), WaitEvent::Notified);
      let waited = receive(&waiter, "waiter returned").unwrap();
      let cached = system.extension(&Id::default());
      if fail_reentry {
        assert_eq!(created.unwrap_err(), reentry_error());
        assert_eq!(waited.unwrap_err(), reentry_error());
        assert_eq!(cached.unwrap_err(), reentry_error());
      } else {
        let created = created.unwrap();
        assert!(Arc::ptr_eq(&created, &waited.unwrap()));
        assert!(Arc::ptr_eq(&created, &cached.unwrap()));
      }
    }
  }
}

fn overlap_classic_and_weak(classic_creates: bool, fail_reentry: bool) -> (Registration, Registration, Registration) {
  let mut system = classic_system(false);
  let weak = system.downgrade();
  let (pause, factory_entered, release) = pause();
  let (before_reserve, contender_entered) = mpsc::channel();
  let (report, events) = mpsc::channel();
  let (classic_pause, weak_pause) = if classic_creates { (Some(pause), None) } else { (None, Some(pause)) };
  let classic_id = Id {
    before_reserve: (!classic_creates).then(|| before_reserve.clone()),
    classic_factory: Mutex::new(classic_pause),
    fail_reentry,
  };
  let weak_id = Id { before_reserve: classic_creates.then_some(before_reserve), fail_reentry, ..Id::default() };
  let classic_report = (!classic_creates).then(|| report.clone());
  let weak_report = classic_creates.then_some(report);
  let classic = move || {
    if let Some(report) = classic_report {
      observe_next_wait(report);
    }
    let result = system.register_extension(&classic_id);
    (system, result)
  };
  let shared = move || {
    if let Some(report) = weak_report {
      observe_next_wait(report);
    }
    weak.register_extension_with(&weak_id, |_| {
      weak_pause.expect("only the first factory runs").hold();
      Ok(Marker)
    })
  };
  let mode = HostMode::NamedCatchable;
  let (classic_done, shared_done) = if classic_creates {
    let classic_done = spawn(mode, classic);
    receive(&factory_entered, "classic factory entered");
    (classic_done, spawn(mode, shared))
  } else {
    let shared_done = spawn(mode, shared);
    receive(&factory_entered, "weak-handle factory entered");
    (spawn(mode, classic), shared_done)
  };
  receive(&contender_entered, "the other registration API reached the registry");
  assert_eq!(receive(&events, "contender waits for the running factory"), WaitEvent::Waiting);
  release.send(()).unwrap();
  assert_eq!(receive(&events, "contender was notified"), WaitEvent::Notified);
  let (system, classic) = receive(&classic_done, "classic registration").unwrap();
  let shared = receive(&shared_done, "weak registration").unwrap();
  let cached = system.extension(&Id::default());
  if classic_creates {
    (classic, shared, cached)
  } else {
    (shared, classic, cached)
  }
}

#[test]
fn extension_prereview_mixed_registration_runs_only_one_factory_without_reentry_policy() {
  for classic_creates in [true, false] {
    let (owner, contender, cached) = overlap_classic_and_weak(classic_creates, false);
    let owner = owner.unwrap();
    assert!(Arc::ptr_eq(&owner, &contender.unwrap()));
    assert!(Arc::ptr_eq(&owner, &cached.unwrap()));
  }
}

#[test]
fn extension_prereview_mixed_registration_does_not_discard_successful_factory() {
  for classic_creates in [true, false] {
    let (owner, contender, cached) = overlap_classic_and_weak(classic_creates, true);
    let owner = owner.unwrap();
    assert!(Arc::ptr_eq(&owner, &contender.unwrap()));
    assert!(Arc::ptr_eq(&owner, &cached.unwrap()));
  }
}

struct SystemLink(WeakActorSystem);

impl Extension for SystemLink {}

struct SystemLinkId;

impl ExtensionId for SystemLinkId {
  type Ext = SystemLink;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<SystemLink, ExtensionError> {
    Ok(SystemLink(system.downgrade()))
  }
}

#[test]
fn extension_prereview_inflight_registration_releases_the_executor_and_registry_on_shutdown() {
  let boundary = Arc::new(Boundary::default());
  let system = ActorSystem::new("shutdown-prereview", boundary.clone());
  let dropping = system.downgrade();
  let (on_drop, boundary_dropped) = mpsc::channel();
  *boundary.on_drop.lock().unwrap() = Some(Box::new(move || {
    let result =
      panic::catch_unwind(AssertUnwindSafe(|| dropping.register_extension_with(&Id::default(), |_| Ok(Marker))));
    drop(on_drop.send(result.map_err(panic_text)));
  }));
  drop(boundary);

  let stopping = system.downgrade();
  let (on_stop, system_stopping) = mpsc::channel();
  system
    .register_on_termination(move || {
      let result = stopping.register_extension_with(&Id::default(), |system| {
        let refusal = system.system_actor_of(Props::empty(), "lateExtensionActor").unwrap_err();
        assert_eq!(refusal, ActorCreationError::IllegalState(IllegalStateException::terminating()));
        Err(factory_error())
      });
      drop(on_stop.send(result));
    })
    .unwrap();
  let (pause, factory_entered, release) = pause();
  let weak = system.downgrade();
  let owner_done = spawn(HostMode::NamedCatchable, move || {
    weak.register_extension_with(&SystemLinkId, |system| {
      pause.hold();
      Ok(SystemLink(system.clone()))
    })
  });
  receive(&factory_entered, "factory active during termination");
  let shutdown_done = spawn(HostMode::NamedCatchable, move || drop(system));
  assert_eq!(receive(&system_stopping, "termination callback").unwrap_err(), factory_error());
  receive(&shutdown_done, "system dropped while the factory is running").unwrap();

  release.send(()).unwrap();
  let installed = receive(&owner_done, "in-flight factory after owner drop").unwrap().unwrap();
  let drop_result = receive(&boundary_dropped, "boundary released with the executor");
  assert!(drop_result.unwrap_err().contains("is gone"));
  let after = panic::catch_unwind(AssertUnwindSafe(|| {
    installed.0.register_extension_with(&SystemLinkId, |_| panic!("the executor is gone"))
  }));
  assert!(matches!(after.map_err(panic_text), Err(message) if message.contains("is gone")));
  let retained = Arc::downgrade(&installed);
  drop(installed);
  assert!(retained.upgrade().is_none(), "the registry still owns an extension after shutdown");
}
