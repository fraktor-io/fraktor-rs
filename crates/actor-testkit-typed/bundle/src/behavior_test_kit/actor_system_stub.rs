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

//! Stubbed typed actor system used by `BehaviorTestKit`.

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_system::configuration::Settings as ClassicSettings,
    scheduler::TaskExecutor,
    setup::{ActorProtocol, ActorSystemSetup},
  },
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::{ActorSystemView, Settings},
  eventstream::EventStreamCommand,
  receptionist::ReceptionistCommand,
};

use crate::behavior_test_kit::{
  controlled_executor::ControlledExecutor,
  test_inbox::{next_uid, TestInbox},
};

/// Default name used by [`StubbedActorContext`](crate::behavior_test_kit::stubbed::StubbedActorContext)
/// for its stubbed system.
pub(crate) const DEFAULT_STUB_SYSTEM_NAME: &str = "StubbedActorContext";

/// Stubbed actor system with no classic runtime behind it.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.internal.ActorSystemStub`.
/// Its root address defaults to `fraktor://<name>` (local scope, no host or
/// port; overridable via [`with_protocol`](Self::with_protocol)), its guardian
/// path is `<root>/user`, and termination is tracked idempotently without
/// invalidating its address or identity.
pub struct ActorSystemStub {
  name: String,
  setup: ActorSystemSetup,
  root_path: RootActorPath,
  path: ActorPath,
  terminated: AtomicBool,
  receptionist_inbox: TestInbox<ReceptionistCommand>,
  controlled_executor: Arc<ControlledExecutor>,
}

impl ActorSystemStub {
  /// Creates a stubbed actor system named `name` with root address
  /// `Address::new("fraktor", name)`.
  pub fn new(name: &str) -> Self {
    Self::with_protocol(name, ActorProtocol::Fraktor)
  }

  /// Creates a stubbed actor system named `name` with root address
  /// `Address::new(protocol.as_str(), name)`.
  pub fn with_protocol(name: &str, protocol: ActorProtocol) -> Self {
    Self::create(name, protocol, ActorSystemSetup::empty())
  }

  /// Creates a stubbed actor system as [`new`](Self::new) does, whose
  /// [`settings`](Self::settings) hold `setup`.
  ///
  /// Mirrors `new ActorSystemStub(name, config)` (`ActorSystemStub.scala:50-52`).
  /// The port has no HOCON configuration: the typed setups of `setup` stand for
  /// the configuration. As in Pekko, the configuration does not change the
  /// address of the stub; [`with_protocol`](Self::with_protocol) does.
  pub fn with_setup(name: &str, setup: ActorSystemSetup) -> Self {
    Self::create(name, ActorProtocol::Fraktor, setup)
  }

  fn create(name: &str, protocol: ActorProtocol, setup: ActorSystemSetup) -> Self {
    let root_path = RootActorPath::new(Address::new(protocol.as_str(), name));
    let path = root_path.with_child("user");
    let receptionist_inbox = TestInbox::at(root_path.with_child("receptionist"), next_uid());
    Self {
      name: name.to_owned(),
      setup,
      root_path,
      path,
      terminated: AtomicBool::new(false),
      receptionist_inbox,
      controlled_executor: Arc::default(),
    }
  }

  /// Returns the name of this stubbed actor system.
  ///
  /// Mirrors `ActorSystemStub.name`.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the settings of this stubbed actor system: its name and the setup
  /// it was created with. Their text shows `<username>` in place of the name of
  /// the user who runs the process.
  ///
  /// Mirrors `ActorSystemStub.settings` (`ActorSystemStub.scala:62-69`).
  pub fn settings(&self) -> Settings {
    let user_name = ChannelBoundary::default().user_name();
    Settings::new(ClassicSettings::new(self.name.clone(), self.setup.clone(), user_name))
  }

  /// Returns the root path of this stubbed actor system.
  pub fn root_path(&self) -> &RootActorPath {
    &self.root_path
  }

  /// Returns the root address of this stubbed actor system (`fraktor://<name>` by default).
  ///
  /// Mirrors `ActorSystemStub.address`.
  pub fn address(&self) -> &Address {
    self.root_path.address()
  }

  /// Returns the path of the user guardian (`<root>/user`).
  ///
  /// Mirrors `ActorSystemStub.path`.
  pub fn path(&self) -> &ActorPath {
    &self.path
  }

  /// Marks this stubbed system as terminated.
  ///
  /// Mirrors `ActorSystemStub.terminate`; idempotent across repeated calls.
  pub fn terminate(&self) {
    self.terminated.store(true, Ordering::Release);
  }

  /// Terminates this stubbed system.
  ///
  /// Mirrors `ActorSystemStub.close`.
  pub fn close(&self) {
    self.terminate();
  }

  /// Returns whether this stubbed system has been terminated.
  ///
  /// Mirrors `ActorSystemStub.isTerminated`.
  pub fn is_terminated(&self) -> bool {
    self.terminated.load(Ordering::Acquire)
  }

  /// Returns the inbox collecting commands sent to this system's receptionist.
  pub fn receptionist_inbox(&self) -> &TestInbox<ReceptionistCommand> {
    &self.receptionist_inbox
  }

  /// Returns the receptionist reference that delivers to the stub's inbox.
  pub fn receptionist(&self) -> ActorRef<ReceptionistCommand> {
    self.receptionist_inbox().actor_ref().clone()
  }

  /// Returns the execution context that all actors of this system share.
  ///
  /// Mirrors `ActorSystemStub.executionContext`.
  pub(crate) fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.controlled_executor.clone()
  }

  /// Runs the tasks that the actors of this system have handed to their
  /// execution context.
  ///
  /// Mirrors `BehaviorTestKitImpl.runAllTasks` (`BehaviorTestKitImpl.scala:163-168`).
  ///
  /// # Panics
  ///
  /// Panics with the panic of a task, and keeps the tasks behind it.
  pub(crate) fn run_all_tasks(&self) {
    self.controlled_executor.run_all();
  }

  /// Returns an actor reference that ignores all incoming messages.
  ///
  /// Mirrors `ActorSystemStub.ignoreRef`.
  #[must_use]
  pub fn ignore_ref<U: 'static>(&self) -> ActorRef<U> {
    ActorRef::ignore()
  }

  /// Returns the tree description of this stubbed system.
  ///
  /// Mirrors `ActorSystemStub.printTree`.
  pub fn print_tree(&self) -> &'static str {
    "no tree for ActorSystemStub"
  }
}

impl Default for ActorSystemStub {
  fn default() -> Self {
    Self::new(DEFAULT_STUB_SYSTEM_NAME)
  }
}

impl Drop for ActorSystemStub {
  fn drop(&mut self) {
    self.controlled_executor.discard_all();
  }
}

impl ActorSystemView for ActorSystemStub {
  fn name(&self) -> &str {
    self.name()
  }

  fn settings(&self) -> Settings {
    self.settings()
  }

  fn address(&self) -> &Address {
    self.address()
  }

  fn path(&self) -> &ActorPath {
    self.path()
  }

  fn is_terminated(&self) -> bool {
    self.is_terminated()
  }

  fn receptionist(&self) -> ActorRef<ReceptionistCommand> {
    self.receptionist()
  }

  /// Panics, as `ActorSystemStub` throws `UnsupportedOperationException`
  /// for every extension, the event stream's included.
  fn event_stream(&self) -> ActorRef<EventStreamCommand> {
    panic!("ActorSystemStub cannot register extensions")
  }
}
