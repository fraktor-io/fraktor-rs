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
  cell::{Cell, RefCell},
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::{
  kernel::{
    actor::{
      actor_ref::ActorRef,
      actor_system::{ActorSystem, WeakActorSystem},
      extension::{Extension, ExtensionError, ExtensionId, ExtensionPreparation},
      logging::{
        filter::{DefaultLoggingFilter, LoggingFilterSetup},
        InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup,
      },
      setup::ActorSystemSetup,
      supervision::ActorError,
      Actor, ActorContext, Props,
    },
    message::Message,
  },
  library_extension,
};

use super::extension_registry_host::{panic_text, receive, spawn, Boundary, HostMode};

const PREPARATION_PANIC: &str = "the prepared factory panicked";

thread_local! {
  static TERMINATED: Cell<bool> = const { Cell::new(false) };
  static STARTUP_ORDER: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

fn observe(event: &'static str) {
  STARTUP_ORDER.with(|order| order.borrow_mut().push(event));
}

struct PreparedActor(ActorRef);

impl Extension for PreparedActor {}

struct PreparedId;

impl ExtensionId for PreparedId {
  type Ext = PreparedActor;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<PreparedActor, ExtensionError> {
    create(system.downgrade(), Props::empty())
  }
}

fn create(system: WeakActorSystem, props: Props) -> Result<PreparedActor, ExtensionError> {
  observe("factory");
  system
    .system_actor_of(props, "preparedActor")
    .map(PreparedActor)
    .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))
}

fn prepare_actor(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("prepare");
  system.downgrade().register_typed_extension_with(&PreparedId, |system| create(system.clone(), Props::empty()))?;
  Ok(())
}

fn prepare_actor_another_way(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("prepare another way");
  system.downgrade().register_typed_extension_with(&PreparedId, |system| create(system.clone(), Props::empty()))?;
  Ok(())
}

fn prepare_invalid_actor(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("prepare");
  system.register_on_termination(|| TERMINATED.set(true)).expect("startup has not started termination");
  system.downgrade().register_typed_extension_with(&PreparedId, |system| {
    create(system.clone(), Props::empty().with_dispatcher("missing-preparation-dispatcher"))
  })?;
  Ok(())
}

fn prepare_panicking_actor(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("prepare");
  system.register_on_termination(|| TERMINATED.set(true)).expect("startup has not started termination");
  system.downgrade().register_typed_extension_with(&PreparedId, |_| {
    observe("factory");
    panic!("{PREPARATION_PANIC}")
  })?;
  Ok(())
}

fn assert_prepared(system: &WeakActorSystem, reader: &'static str) {
  let installed = system
    .register_typed_extension_with(&PreparedId, |_| panic!("{reader} finds the prepared extension"))
    .unwrap_or_else(|error| panic!("{reader} can get the prepared extension: {error}"));
  assert_eq!(installed.0.path().name(), "preparedActor");
}

struct OtherExtension;

impl Extension for OtherExtension {}

struct OtherId;

impl ExtensionId for OtherId {
  type Ext = OtherExtension;

  fn create_extension(&self, _: &mut ActorSystem) -> Result<OtherExtension, ExtensionError> {
    Ok(OtherExtension)
  }
}

fn prepare_other(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("other");
  system.downgrade().register_typed_extension_with(&OtherId, |_| Ok(OtherExtension))?;
  Ok(())
}

struct FailingId;

impl ExtensionId for FailingId {
  type Ext = OtherExtension;

  fn create_extension(&self, _: &mut ActorSystem) -> Result<OtherExtension, ExtensionError> {
    Ok(OtherExtension)
  }
}

fn prepare_failing(system: &ActorSystem) -> Result<(), ExtensionError> {
  observe("failing");
  system.register_on_termination(|| TERMINATED.set(true)).expect("startup has not started termination");
  Err(ExtensionError::new("PreparationFailed", "the third extension cannot be prepared"))
}

/// The preparation the model numbers `event`: 6 and 8 prepare the extension
/// of `PreparedId` in two ways, 7 prepares `OtherId` and 9 fails for
/// `FailingId`.
fn preparation(event: u8) -> ExtensionPreparation {
  match event {
    | 6 => ExtensionPreparation::new::<PreparedId>(prepare_actor),
    | 7 => ExtensionPreparation::new::<OtherId>(prepare_other),
    | 8 => ExtensionPreparation::new::<PreparedId>(prepare_actor_another_way),
    | 9 => ExtensionPreparation::new::<FailingId>(prepare_failing),
    | other => panic!("unknown preparation {other}"),
  }
}

fn joined(events: &[u8]) -> ExtensionPreparation {
  let (first, rest) = events.split_first().expect("at least one preparation");
  rest.iter().fold(preparation(*first), |order, event| order.then(preparation(*event)))
}

struct StartupLibrary;

impl Extension for StartupLibrary {}

struct StartupLibraryId;

impl ExtensionId for StartupLibraryId {
  type Ext = StartupLibrary;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<StartupLibrary, ExtensionError> {
    if system.name().starts_with("extension-preparation-") {
      observe("library");
      if system.setup().get::<ExtensionPreparation>().is_some() {
        let installed = system.extension(&PreparedId)?;
        assert_eq!(installed.0.path().name(), "preparedActor");
      } else {
        assert!(!system.has_extension(&PreparedId));
      }
    }
    Ok(StartupLibrary)
  }
}

library_extension!(StartupLibraryId);

/// Tells the guardian of a typed system that the system has started
/// (`GuardianStartupBehavior.Start`, `typed/ActorSystem.scala:321-323`).
struct GuardianStart;

/// The guardian that a typed system gives to the kernel. Its cell waits, and
/// the behavior of the user begins with [`GuardianStart`]
/// (`GuardianStartupBehavior.scala:37-54`).
struct TypedGuardian;

impl Actor for TypedGuardian {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<GuardianStart>() {
      assert_prepared(&context.system(), "the guardian");
      observe("guardian");
    }
    Ok(())
  }
}

/// A guardian that does not wait for the start of its system.
struct GivenGuardian {
  prepared: bool,
}

impl Actor for GivenGuardian {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.prepared {
      assert_prepared(&context.system(), "a given guardian");
    }
    observe("guardian");
    Ok(())
  }
}

struct ObservedLogger {
  prepared: bool,
}

impl Actor for ObservedLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      observe("logger");
      if self.prepared {
        assert_prepared(&context.system(), "a configured logger");
      }
      context.tell(&context.sender(), LoggerInitialized);
    }
    Ok(())
  }
}

fn observed_setup(prepared: bool) -> ActorSystemSetup {
  let logger = LoggerSpec::new("observed", Props::new(move || ObservedLogger { prepared }));
  ActorSystemSetup::empty()
    .with_setup(LoggingFilterSetup::new(|stream| {
      observe("filter");
      Arc::new(DefaultLoggingFilter::new(stream))
    }))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![logger]))
}

/// How the preparation of a system whose typed use is fixed at creation ends.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PreparationOutcome {
  Prepared,
  Failed,
  Panicked,
}

const HOSTS: [(HostMode, bool); 2] = [(HostMode::NamedCatchable, true), (HostMode::NoWaitSignal, false)];

pub(crate) fn host(waitable: bool) -> HostMode {
  HOSTS.iter().find(|(_, can_wait)| *can_wait == waitable).map(|(mode, _)| *mode).expect("host of the model")
}

#[test]
fn selected_system_prepares_after_filter_before_loggers_library_and_guardian_on_every_host() {
  for (mode, waitable) in HOSTS {
    let (order, terminated, reported) = prepared_startup(PreparationOutcome::Prepared, mode);
    assert_eq!((order, terminated, reported), (vec![2, 6, 1, 5, 3, 4], false, "ok"), "host {mode:?} ({waitable})");
  }
}

#[test]
fn preparation_failure_reaches_creator_before_loggers_or_library_on_every_host() {
  for (mode, _) in HOSTS {
    let (order, terminated, reported) = prepared_startup(PreparationOutcome::Failed, mode);
    assert_eq!((order, terminated, reported), (vec![2, 6, 1], true, "error"), "host {mode:?}");
  }
}

#[test]
fn panicking_preparation_unwinds_out_of_the_constructor_and_terminates_the_system() {
  for (mode, _) in HOSTS {
    let (order, terminated, reported) = prepared_startup(PreparationOutcome::Panicked, mode);
    assert_eq!((order, terminated, reported), (vec![2, 6, 1], true, "panic"), "host {mode:?}");
  }
}

/// Starts a system that selects the preparation on `mode`'s host and returns
/// the startup order, whether the system ended, and what its creator saw.
pub(crate) fn prepared_startup(outcome: PreparationOutcome, mode: HostMode) -> (Vec<u8>, bool, &'static str) {
  let startup_done = spawn(mode, move || match outcome {
    | PreparationOutcome::Prepared => successful_startup(mode),
    | PreparationOutcome::Failed => failed_startup(),
    | PreparationOutcome::Panicked => panicked_startup(),
  });
  receive(&startup_done, "startup and typed accesses").unwrap()
}

fn successful_startup(mode: HostMode) -> (Vec<u8>, bool, &'static str) {
  let setup = observed_setup(true).with_setup(ExtensionPreparation::new::<PreparedId>(prepare_actor));
  let mut system = ActorSystem::with_guardian(
    "extension-preparation-typed",
    Arc::new(Boundary::default()),
    setup,
    Props::new(|| TypedGuardian),
  );
  system.guardian().tell(GuardianStart, system.dead_letters());
  system.run_until_idle();
  let installed = system.extension(&PreparedId).expect("the extension exists before outside access");
  let accesses = [system.downgrade(), system.downgrade()].map(|system| {
    spawn(mode, move || {
      system.register_typed_extension_with(&PreparedId, |_| panic!("outside access finds the prepared extension"))
    })
  });
  for access in accesses {
    assert!(Arc::ptr_eq(&receive(&access, "outside typed access").unwrap().unwrap(), &installed));
  }
  (startup_order(), system.is_terminated(), "ok")
}

fn failed_startup() -> (Vec<u8>, bool, &'static str) {
  let setup = observed_setup(true).with_setup(ExtensionPreparation::new::<PreparedId>(prepare_invalid_actor));
  let result = ActorSystem::try_with_setup("extension-preparation-broken", Arc::new(Boundary::default()), setup);
  let Err(error) = result else { panic!("startup succeeded with an invalid extension") };
  let cause = error.with_cause_ref::<ExtensionError, _>(Clone::clone).unwrap().expect("kept factory error");
  assert_eq!(cause.cause_name(), "ActorCreationError");
  assert!(cause.message().contains("missing-preparation-dispatcher"));
  (startup_order(), TERMINATED.get(), "error")
}

fn panicked_startup() -> (Vec<u8>, bool, &'static str) {
  let setup = observed_setup(true).with_setup(ExtensionPreparation::new::<PreparedId>(prepare_panicking_actor));
  let started = panic::catch_unwind(AssertUnwindSafe(|| {
    ActorSystem::try_with_setup("extension-preparation-panicking", Arc::new(Boundary::default()), setup)
  }));
  let Err(payload) = started else { panic!("the factory's panic must not become the creator's result") };
  assert!(panic_text(payload).contains(PREPARATION_PANIC), "the creator sees the factory's own panic");
  (startup_order(), TERMINATED.get(), "panic")
}

#[test]
fn classic_system_with_linked_typed_registration_keeps_its_startup_order_on_every_host() {
  for (mode, _) in HOSTS {
    assert_eq!(classic_startup(mode), (vec![2, 5, 3], false), "host {mode:?}");
  }
}

pub(crate) fn classic_startup(mode: HostMode) -> (Vec<u8>, bool) {
  let startup_done = spawn(mode, || {
    let system =
      ActorSystem::with_setup("extension-preparation-classic", Arc::new(Boundary::default()), observed_setup(false));
    assert!(!system.has_extension(&PreparedId));
    (startup_order(), system.is_terminated())
  });
  receive(&startup_done, "classic startup").unwrap()
}

/// The cell of a given `/user` starts with `/` and `/system`, before the
/// loggers (`ActorRefProvider.scala:620-628`) and before the library extensions
/// (`ActorSystem.scala:1095-1104`). The thread of the start runs these systems,
/// so the cell has its first turn only when the start waits for the logger,
/// after a preparation.
#[test]
fn a_given_guardian_starts_before_the_loggers_and_the_library_on_every_host() {
  for (mode, _) in HOSTS {
    assert_eq!(given_guardian_startup(mode, false), [2, 4, 5, 3], "host {mode:?}");
    assert_eq!(given_guardian_startup(mode, true), [2, 6, 1, 4, 5, 3], "host {mode:?} with a preparation");
  }
}

fn given_guardian_startup(mode: HostMode, prepared: bool) -> Vec<u8> {
  let startup_done = spawn(mode, move || {
    let mut setup = observed_setup(prepared);
    if prepared {
      setup = setup.with_setup(ExtensionPreparation::new::<PreparedId>(prepare_actor));
    }
    let guardian = Props::new(move || GivenGuardian { prepared });
    let _system =
      ActorSystem::with_guardian("extension-preparation-given", Arc::new(Boundary::default()), setup, guardian);
    startup_order()
  });
  receive(&startup_done, "startup with a given guardian").unwrap()
}

fn startup_order() -> Vec<u8> {
  STARTUP_ORDER.with(|order| {
    order
      .borrow()
      .iter()
      .map(|event| match *event {
        | "factory" => 1,
        | "filter" => 2,
        | "library" => 3,
        | "guardian" => 4,
        | "logger" => 5,
        | "prepare" => 6,
        | "other" => 7,
        | "prepare another way" => 8,
        | "failing" => 9,
        | other => panic!("unknown startup event {other}"),
      })
      .collect()
  })
}

/// A typed constructor adds its preparation ahead of one the caller already
/// selected: the caller's preparation of another extension is kept and runs
/// after it, and the caller's preparation of the same extension runs once.
#[test]
fn a_prepended_preparation_keeps_the_callers_other_extension_and_runs_each_extension_once() {
  for (mode, _) in HOSTS {
    assert_eq!(joined_startup(mode, &[6], &[7, 6, 7]), (vec![2, 6, 1, 7, 5, 3], false, "ok"), "host {mode:?}");
  }
}

/// The caller prepares the same extension in another way after a second
/// extension: the typed constructor's preparation runs, the caller's other
/// way never does, and the second extension keeps its place.
#[test]
fn the_first_preparation_of_an_extension_runs_and_a_later_one_for_it_never_does() {
  for (mode, _) in HOSTS {
    assert_eq!(joined_startup(mode, &[6], &[7, 8]), (vec![2, 6, 1, 7, 5, 3], false, "ok"), "host {mode:?}");
  }
}

/// The order follows the selection, not the extensions: the prepended second
/// extension runs first, and within the caller's preparations joined with
/// `then` the first of the two ways to prepare the same extension wins.
#[test]
fn preparations_run_in_the_order_they_were_selected() {
  for (mode, _) in HOSTS {
    assert_eq!(joined_startup(mode, &[7], &[8, 6]), (vec![2, 7, 8, 1, 5, 3], false, "ok"), "host {mode:?}");
  }
}

/// A failing preparation in the middle stops the ones after it and fails the
/// system's creation.
#[test]
fn a_failing_preparation_stops_the_later_ones_and_fails_the_creation() {
  for (mode, _) in HOSTS {
    assert_eq!(joined_startup(mode, &[6], &[9, 7]), (vec![2, 6, 1, 9], true, "error"), "host {mode:?}");
  }
}

/// Starts a system whose typed constructor prepends the preparations `typed`
/// to the `callers` ones the caller selected, and returns the startup order,
/// whether the system ended, and what its creator saw.
pub(crate) fn joined_startup(mode: HostMode, typed: &[u8], callers: &[u8]) -> (Vec<u8>, bool, &'static str) {
  let (typed, callers) = (typed.to_vec(), callers.to_vec());
  let startup_done = spawn(mode, move || {
    let setup = joined(&typed).prepend_to(observed_setup(true).with_setup(joined(&callers)));
    match ActorSystem::try_with_setup("extension-preparation-joined", Arc::new(Boundary::default()), setup) {
      | Ok(system) => {
        let order = startup_order();
        assert_eq!(system.has_extension(&OtherId), order.contains(&7), "the second extension ran when selected");
        (order, system.is_terminated(), "ok")
      },
      | Err(error) => {
        let cause = error.with_cause_ref::<ExtensionError, _>(Clone::clone).unwrap().expect("kept preparation error");
        assert_eq!(cause.cause_name(), "PreparationFailed");
        (startup_order(), TERMINATED.get(), "error")
      },
    }
  });
  receive(&startup_done, "startup with joined preparations").unwrap()
}
