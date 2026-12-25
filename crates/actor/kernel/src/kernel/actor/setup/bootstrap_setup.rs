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

//! The setup of where a system runs its default dispatcher.

use core::fmt;

use fraktor_config_kernel::Config;

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::{ActorProtocol, Setup};
use crate::kernel::sync::Arc;

/// Where a system runs the mailboxes of its default dispatcher and which URI
/// protocol scheme its addresses carry.
///
/// Mirrors the `defaultExecutionContext` of Pekko's `BootstrapSetup`
/// (`ActorSystem.scala:154-163`): when it is given, the default dispatcher
/// runs its mailboxes on it (`DefaultExecutorServiceConfigurator`,
/// `AbstractDispatcher.scala:597-622`) and never refuses one. Without it the
/// default dispatcher keeps what `Dispatchers` registers for it, and a
/// system without either is driven by hand. A system given one needs
/// `DispatcherPrerequisites` in its setup.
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
#[derive(Clone, Default)]
pub struct BootstrapSetup {
  default_execution_context: Option<Arc<dyn TaskExecutor>>,
  protocol: Option<ActorProtocol>,
  config: Option<Config>,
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
    self.default_execution_context = Some(context);
    self
  }

  /// Overrides the actor system's URI protocol scheme (`fraktor://` by default).
  #[must_use]
  pub const fn with_protocol(mut self, protocol: ActorProtocol) -> Self {
    self.protocol = Some(protocol);
    self
  }

  /// Attaches a parsed HOCON/JSON [`Config`] to the actor system (`BootstrapSetup.config`,
  /// `ActorSystem.scala:154-163`).
  #[must_use]
  pub fn with_config(mut self, config: Config) -> Self {
    self.config = Some(config);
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

  /// Returns the attached system [`Config`], if given.
  #[must_use]
  pub const fn config(&self) -> Option<&Config> {
    self.config.as_ref()
  }
}

impl fmt::Debug for BootstrapSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BootstrapSetup")
      .field("default_execution_context", &self.default_execution_context.is_some())
      .field("protocol", &self.protocol)
      .field("config", &self.config.is_some())
      .finish()
  }
}

impl Setup for BootstrapSetup {}
