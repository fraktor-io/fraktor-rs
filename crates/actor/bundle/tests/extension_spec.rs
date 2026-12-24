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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala
//
// Six of the original's eight cases are kept as one test each, named after
// the case, with the original name as a comment. The remaining two are not
// in this file:
//
// - "log an error if an extension listed in pekko.extensions cannot be
//   loaded" and "fail the actor system if a library-extension cannot be
//   loaded" are proposed as not built: the original loads extensions by
//   class name from a config string, and a name that cannot be loaded is a
//   state the port's typed input cannot express. That proposal is awaiting
//   the owner's decision (marshal's item 441, question 1); nothing here
//   records it as approved. The alternative example is the `compile_fail`
//   doctest on `ExtensionStartup`.
//
// The original API and its Rust counterpart:
//
// - `pekko.extensions = ["org.apache.pekko.actor.TestExtension"]` (a config
//   string of class names) is the typed `ExtensionStartup` value handed to
//   `ActorSystem::with_extensions`: `extension(id)` is the listed column and
//   `library_extension(id)` is the `pekko.library-extensions` column. The
//   library column is processed first, as Pekko starts it first. The port
//   does not read the columns back from a config; the creation counts are
//   the property under test, so the original's `listedExtensions.count(...)`
//   readbacks are not ported.
// - `TestExtension(system)` (the id's `apply`, which creates) is
//   `register_extension`, and `system.extension(id)` (lookup only) is
//   `extension`. The original's `TestExtension` holds the system itself;
//   the port holds the system's name, because `ActorSystem` is not `Clone`,
//   and the test compares the names.
// - The original's `FailingTestExtension` creates an actor named
//   "uniqueName" as a side effect and then throws `TestException`. The port
//   returns `Err(ExtensionError)` with the cause name `TestException`
//   instead, and the test checks that a second request returns the same
//   error and that creation ran only once. The original does not count
//   creations; the port does, because "a failed creation is not retried" is
//   the property of the case and the count is its direct observation.
// - The original's `reference.conf` adds `InstanceCountingExtension` to
//   `pekko.library-extensions`, so every system of the test run creates it.
//   The port registers it at link time with `library_extension!`, which a
//   system collects when it starts (#277, docs/goals/issue-277-library-
//   extensions.md). The registration is global to this test binary, as the
//   original's `reference.conf` is global to its run.
// - `InstanceCountingExtension.createCount` is a global `AtomicInteger` in
//   the original, which assumes its tests do not run in parallel. The
//   link-time registration cannot carry a counter in the id value, so the
//   port counts creations per system name, and the two counting tests use a
//   system name no other test uses.
// - `shutdownActorSystem(system)` is `terminate`, and the system's `Drop`
//   terminates it on a failed assertion.
// - The port does not use the testkit (`FraktorSpec`, `EventFilter`) that
//   the ledger's `needs` lists for this node; the error-log case those
//   entries belong to is the not-built proposal above.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId, ExtensionStartup};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

/// The original's `TestExtension`: an extension that keeps the system it was
/// created for. The port keeps the system's name.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::library_extension;
#[derive(Debug)]
struct TestExtension {
  system_name: String,
}

impl Extension for TestExtension {}

/// The id of [`TestExtension`]. A unit value: ids of one type are the same id
/// unless they are named.
#[derive(Clone)]
struct TestExtensionId;

impl ExtensionId for TestExtensionId {
  type Ext = TestExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<TestExtension, ExtensionError> {
    Ok(TestExtension { system_name: system.name().to_string() })
  }
}

/// The original's `FailingTestExtension`: creating it starts an actor named
/// "uniqueName" as a side effect and then fails with `TestException`.
#[derive(Debug)]
struct FailingTestExtension;

impl Extension for FailingTestExtension {}

/// The id of [`FailingTestExtension`]. The creation count travels in the id
/// value, as the counting id below does.
#[derive(Clone)]
struct FailingTestExtensionId {
  creations: Arc<AtomicUsize>,
}

impl FailingTestExtensionId {
  fn new() -> Self {
    Self { creations: Arc::new(AtomicUsize::new(0)) }
  }

  fn creations(&self) -> usize {
    self.creations.load(Ordering::SeqCst)
  }
}

impl ExtensionId for FailingTestExtensionId {
  type Ext = FailingTestExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<FailingTestExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    // The side effect comes first, as in the original: the named actor is
    // created before the failure.
    let _actor =
      system.actor_of_named(Props::empty(), "uniqueName").expect("the name uniqueName is free on a fresh system");
    Err(ExtensionError::new("TestException", "ERR"))
  }
}

/// The original's `InstanceCountingExtension`: an extension whose creation
/// is counted.
#[derive(Debug)]
struct InstanceCountingExtension;

impl Extension for InstanceCountingExtension {}

/// The creations of [`InstanceCountingExtension`], per system name.
static INSTANCE_COUNTING_CREATIONS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

/// The id of [`InstanceCountingExtension`]. A unit value, so the link-time
/// registration below can hold it.
#[derive(Clone)]
struct InstanceCountingExtensionId;

impl InstanceCountingExtensionId {
  fn creations_in(system_name: &str) -> usize {
    INSTANCE_COUNTING_CREATIONS.lock().expect("the creations").get(system_name).copied().unwrap_or(0)
  }
}

impl ExtensionId for InstanceCountingExtensionId {
  type Ext = InstanceCountingExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<InstanceCountingExtension, ExtensionError> {
    *INSTANCE_COUNTING_CREATIONS.lock().expect("the creations").entry(system.name().to_string()).or_insert(0) += 1;
    Ok(InstanceCountingExtension)
  }
}

// The original's `reference.conf` entry
// `pekko.library-extensions += "org.apache.pekko.actor.InstanceCountingExtension"`.
library_extension!(InstanceCountingExtensionId);
// The original's case 6 lists the extension three times; the second offer
// is a second link-time registration of the same id.
library_extension!(InstanceCountingExtensionId);

/// The start and the stop of the actor [`StartingExtensionId`] starts, in
/// order.
type Lifecycle = Arc<Mutex<Vec<&'static str>>>;

struct RecordsLifecycle(Lifecycle);

impl Actor for RecordsLifecycle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.lock().expect("the lifecycle").push("pre_start");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.lock().expect("the lifecycle").push("post_stop");
    Ok(())
  }
}

#[derive(Debug)]
struct StartingExtension;

impl Extension for StartingExtension {}

/// The id of an extension that starts an actor and sees it running before the
/// next extension is created. It is not in the original: it observes that a
/// failed startup stops that actor (#271,
/// docs/design/issue-271-terminate-hooks.md, section 5, row 2).
#[derive(Clone)]
struct StartingExtensionId {
  lifecycle: Lifecycle,
}

impl ExtensionId for StartingExtensionId {
  type Ext = StartingExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<StartingExtension, ExtensionError> {
    let lifecycle = self.lifecycle.clone();
    system.actor_of(Props::new(move || RecordsLifecycle(lifecycle.clone())));
    system.run_until_idle();
    assert_eq!(*self.lifecycle.lock().expect("the lifecycle"), ["pre_start"]);
    Ok(StartingExtension)
  }
}

fn boundary() -> Arc<ChannelBoundary> {
  Arc::new(ChannelBoundary::new())
}

// "support extensions"
#[test]
fn supports_extensions() {
  let startup = ExtensionStartup::new().extension(TestExtensionId);
  let mut system = ActorSystem::with_extensions("extensions", boundary(), startup).expect("startup succeeds");

  // The configured extension is loaded at startup.
  assert!(system.has_extension(&TestExtensionId));
  let looked_up = system.extension(&TestExtensionId).expect("the extension is registered");
  assert_eq!(looked_up.system_name, system.name());
  // The creating path returns the same instance as the lookup path.
  let registered = system.register_extension(&TestExtensionId).expect("the extension is registered");
  assert!(Arc::ptr_eq(&looked_up, &registered));

  system.terminate();
}

// "handle extensions that fail to initialize"
#[test]
fn handles_extensions_that_fail_to_initialize() {
  let mut system = ActorSystem::new("extensions", boundary());
  let id = FailingTestExtensionId::new();

  // First attempt: an actor is created as a side effect, then the creation
  // fails.
  let first = system.register_extension(&id).expect_err("creation fails");
  assert_eq!(first.cause_name(), "TestException");
  assert_eq!(first.message(), "ERR");

  // Second attempt: the same (kept) error, and creation is not retried.
  let second = system.register_extension(&id).expect_err("the kept failure is returned");
  assert_eq!(second, first);
  assert_eq!(id.creations(), 1);
  assert!(!system.has_extension(&id));
  assert!(system.extension(&id).is_err());

  system.terminate();
}

// "fail the actor system if an extension listed in pekko.extensions fails to start"
#[test]
fn fails_the_actor_system_if_a_listed_extension_fails_to_start() {
  let lifecycle = Lifecycle::default();
  let startup = ExtensionStartup::new()
    .extension(StartingExtensionId { lifecycle: lifecycle.clone() })
    .extension(FailingTestExtensionId::new());
  let error = ActorSystem::with_extensions("failing", boundary(), startup).expect_err("the system fails to start");
  assert_eq!(error.cause_name(), "TestException");
  // The half-started system has been terminated, so the actor of the first
  // extension has stopped once.
  assert_eq!(*lifecycle.lock().expect("the lifecycle"), ["pre_start", "post_stop"]);
}

// "allow for auto-loading of library-extensions from reference.conf"
#[test]
fn allows_auto_loading_of_library_extensions() {
  // The user hands the system nothing: the extension a library registered
  // is created when the system starts.
  let system = ActorSystem::new("auto-loading", boundary());

  assert_eq!(InstanceCountingExtensionId::creations_in("auto-loading"), 1);
  assert!(system.has_extension(&InstanceCountingExtensionId));

  system.terminate();
}

// "not create duplicate instances when auto-loading of library-extensions"
#[test]
fn does_not_create_duplicate_instances_when_auto_loading_library_extensions() {
  // Three offers of one extension, as the original lists it three times
  // (once with a `$` suffix): two link-time registrations and the library
  // column of the startup value, plus the listed column on top.
  let startup =
    ExtensionStartup::new().library_extension(InstanceCountingExtensionId).extension(InstanceCountingExtensionId);
  let system = ActorSystem::with_extensions("auto-loading-duplicates", boundary(), startup).expect("startup succeeds");

  assert_eq!(InstanceCountingExtensionId::creations_in("auto-loading-duplicates"), 1);
  assert!(system.has_extension(&InstanceCountingExtensionId));

  system.terminate();
}

// "fail the actor system if a library-extension fails to start"
#[test]
fn fails_the_actor_system_if_a_library_extension_fails_to_start() {
  let lifecycle = Lifecycle::default();
  let startup = ExtensionStartup::new()
    .library_extension(StartingExtensionId { lifecycle: lifecycle.clone() })
    .library_extension(FailingTestExtensionId::new());
  let error = ActorSystem::with_extensions("failing", boundary(), startup).expect_err("the system fails to start");
  assert_eq!(error.cause_name(), "TestException");
  assert_eq!(*lifecycle.lock().expect("the lifecycle"), ["pre_start", "post_stop"]);
}
