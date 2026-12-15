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

//! Subscription timeout attribute (`ActorAttributes.StreamSubscriptionTimeout`, `Attributes.scala:913`).

use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::{Attribute, SubscriptionTimeoutMode};

/// Mandatory attribute configuring fanout publisher subscription timeout behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionTimeoutAttribute {
  mode: SubscriptionTimeoutMode,
  timeout_millis: u64,
}

impl SubscriptionTimeoutAttribute {
  /// Default timeout duration in milliseconds (5 seconds).
  pub const DEFAULT_TIMEOUT_MILLIS: u64 = 5_000;

  /// Creates a `SubscriptionTimeoutAttribute`.
  #[must_use]
  pub const fn new(mode: SubscriptionTimeoutMode, timeout_millis: u64) -> Self {
    Self { mode, timeout_millis }
  }

  /// Returns the timeout termination mode.
  #[must_use]
  pub const fn mode(&self) -> SubscriptionTimeoutMode {
    self.mode
  }

  /// Returns the timeout duration in milliseconds.
  #[must_use]
  pub const fn timeout_millis(&self) -> u64 {
    self.timeout_millis
  }
}

impl Attribute for SubscriptionTimeoutAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::SubscriptionTimeout
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
