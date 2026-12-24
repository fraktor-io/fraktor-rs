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

//! Dispatcher attribute (`ActorAttributes.Dispatcher`, `Attributes.scala:829`).

use alloc::string::String;
use core::any::Any;

use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;

/// Mandatory attribute naming the execution dispatcher for an island.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatcherAttribute {
  dispatcher: String,
}

impl DispatcherAttribute {
  /// Default dispatcher identifier (`pekko.actor.default-dispatcher`, `reference.conf:22`).
  pub const DEFAULT_DISPATCHER: &'static str = DEFAULT_DISPATCHER_ID;

  /// Default mailbox configuration name for stream supervisor and interpreter actors
  /// (`PhasedFusingActorMaterializer.scala:62`, `reference.conf:28-30`).
  pub const STREAM_MAILBOX_CONFIG_NAME: &'static str = "pekko.stream.materializer.mailbox";

  /// Creates a dispatcher attribute for `dispatcher`.
  #[must_use]
  pub fn new(dispatcher: impl Into<String>) -> Self {
    Self { dispatcher: dispatcher.into() }
  }

  /// Returns the dispatcher identifier.
  #[must_use]
  pub fn dispatcher(&self) -> &str {
    &self.dispatcher
  }
}

impl Attribute for DispatcherAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::Dispatcher
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
