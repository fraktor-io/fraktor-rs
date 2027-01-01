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

//! The setup of the default dispatcher, the protocol and the provider of a system.

use core::fmt;

use crate::kernel::actor::actor_ref_provider::ActorRefProviderFactory;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::{ActorProtocol, Setup};
use crate::kernel::actor::ProviderSelection;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;

/// Where a system runs the mailboxes of its default dispatcher, which URI
/// protocol scheme its addresses carry, and what provides its actor references.
///
/// Mirrors the `defaultExecutionContext` of Pekko's `BootstrapSetup`
/// (`ActorSystem.scala:154-163`): when it is given, the default dispatcher
/// runs its mailboxes on it (`DefaultExecutorServiceConfigurator`,
/// `AbstractDispatcher.scala:597-622`) and never refuses one. Without it the
/// default dispatcher keeps what `Dispatchers` registers for it, and a
/// system without either is driven by hand. A system given one needs
/// `DispatcherPrerequisites` in its setup.
///
/// The context stands for the `default-executor` alone
/// (`AbstractDispatcher.scala:441-446`). The settings of a dispatcher decide
/// whether it takes the context, whatever the default dispatcher runs on, also
/// when that one is pinned or an alias. One that names no executor takes the
/// setting of the default dispatcher (`Dispatchers.scala:218-232`).
///
/// A dispatcher whose settings name another executor in
/// [`ExecutorSettings::executor`](fraktor_actor_port::executor::ExecutorSettings::executor)
/// runs on the factory that `Dispatchers` registers for the default dispatcher,
/// or else on the one of the platform. Where neither exists, the dispatcher
/// cannot be configured and never falls back to the context
/// (`AbstractDispatcher.scala:426-438`). Its lookups and its actors fail, and
/// for the default and the internal dispatcher the system does not start
/// (`Dispatchers.scala:129, 136`).
///
/// The internal dispatcher names the `fork-join-executor`
/// (`reference.conf:641-651`). On a platform without executors, make it an alias
/// of the default dispatcher, so that it runs on the context too.
///
/// When the default dispatcher is an alias of another dispatcher in the
/// system's `DispatchSettings`, the context runs the dispatcher the alias
/// leads to, unless `Dispatchers` registers an executor of its own for that
/// dispatcher: it keeps that executor, as a Pekko dispatcher configured with
/// an executor other than the `default-executor` does.
///
/// An explicit [`ActorProtocol`] may also be attached with
/// [`with_protocol`](Self::with_protocol) to override the default `fraktor://`
/// scheme (for example to [`ActorProtocol::Pekko`] for Apache Pekko v2.0.0
/// compatibility).
///
/// [`with_actor_ref_provider`](Self::with_actor_ref_provider) selects the
/// provider of the actor references, as Pekko's `actorRefProvider` does
/// (`ActorSystem.scala:157-176`).
///
/// The last owner of the setup drops the context and the factory. Each goes by itself, also when another
/// one takes its place, and a panic of its `Drop` stays inside. Pekko leaves them to the garbage
/// collector, which fails nobody (`ActorSystem.scala:154-176`).
#[derive(Clone, Default)]
pub struct BootstrapSetup {
  default_execution_context: DropOneByOne<Option<Arc<dyn TaskExecutor>>>,
  protocol: Option<ActorProtocol>,
  actor_ref_provider: Option<ProviderSelection>,
  actor_ref_provider_factory: DropOneByOne<Option<Arc<dyn ActorRefProviderFactory>>>,
}

impl BootstrapSetup {
  /// A setup that gives no execution context and uses the default protocol.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Runs the default dispatcher's mailboxes on `context`.
  ///
  /// The scheduler hands its tasks and the receive timeouts of the actors to
  /// the dispatcher too. A `context` that runs a task on the thread that calls
  /// `execute` therefore runs them, and the actors they reach, on the
  /// scheduler's own thread, as in Pekko. A task that waits there, as a send to
  /// a full bounded mailbox does, holds up every other task of the scheduler.
  #[must_use]
  pub fn with_default_execution_context(mut self, context: Arc<dyn TaskExecutor>) -> Self {
    self.default_execution_context = DropOneByOne(Some(context));
    self
  }

  /// Overrides the actor system's URI protocol scheme (`fraktor://` by default).
  #[must_use]
  pub const fn with_protocol(mut self, protocol: ActorProtocol) -> Self {
    self.protocol = Some(protocol);
    self
  }

  /// Selects the provider of the actor references. Without a selection it is
  /// [`ProviderSelection::Local`].
  ///
  /// Mirrors `BootstrapSetup.withActorRefProvider`. Every selection but `Local`
  /// needs a factory, which
  /// [`with_actor_ref_provider_factory`](Self::with_actor_ref_provider_factory)
  /// gives it. A system does not start without it. A factory given for the same
  /// selection before stays, and one given for another selection goes.
  #[must_use]
  pub fn with_actor_ref_provider(mut self, selection: ProviderSelection) -> Self {
    if self.actor_ref_provider.as_ref() != Some(&selection) {
      self.actor_ref_provider_factory.clear();
    }
    self.actor_ref_provider = Some(selection);
    self
  }

  /// Selects `selection` as the provider of the actor references, which
  /// `factory` makes.
  ///
  /// The factory stands for the class that Pekko loads by the name in the
  /// selection (`ActorSystem.scala:998-1006`).
  #[must_use]
  pub fn with_actor_ref_provider_factory(
    mut self,
    selection: ProviderSelection,
    factory: Arc<dyn ActorRefProviderFactory>,
  ) -> Self {
    self.actor_ref_provider = Some(selection);
    self.actor_ref_provider_factory = DropOneByOne(Some(factory));
    self
  }

  /// Returns the execution context of the default dispatcher, if given.
  pub fn default_execution_context(&self) -> Option<&Arc<dyn TaskExecutor>> {
    self.default_execution_context.as_ref()
  }

  /// Returns the overridden URI protocol scheme, if given.
  #[must_use]
  pub const fn protocol(&self) -> Option<ActorProtocol> {
    self.protocol
  }

  /// Returns the selected provider of the actor references, if given.
  #[must_use]
  pub const fn actor_ref_provider(&self) -> Option<&ProviderSelection> {
    self.actor_ref_provider.as_ref()
  }

  /// Returns the factory of the selected provider, if given.
  #[must_use]
  pub const fn actor_ref_provider_factory(&self) -> Option<&Arc<dyn ActorRefProviderFactory>> {
    self.actor_ref_provider_factory.0.as_ref()
  }
}

impl fmt::Debug for BootstrapSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BootstrapSetup")
      .field("default_execution_context", &self.default_execution_context.is_some())
      .field("protocol", &self.protocol)
      .field("actor_ref_provider", &self.actor_ref_provider)
      .field("actor_ref_provider_factory", &self.actor_ref_provider_factory.is_some())
      .finish()
  }
}

impl Setup for BootstrapSetup {}
