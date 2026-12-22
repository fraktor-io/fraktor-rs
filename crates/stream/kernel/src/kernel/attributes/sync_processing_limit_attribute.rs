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

//! Synchronous processing limit attribute (`ActorAttributes.SyncProcessingLimit`, `Attributes.scala:978`).

use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;

/// Mandatory attribute bounding synchronous event processing before yielding via `Resume`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncProcessingLimitAttribute {
  limit: u32,
}

impl SyncProcessingLimitAttribute {
  /// Default synchronous processing limit.
  pub const DEFAULT_LIMIT: u32 = 1000;

  /// Creates a `SyncProcessingLimitAttribute`.
  #[must_use]
  pub const fn new(limit: u32) -> Self {
    Self { limit }
  }

  /// Returns the configured limit.
  #[must_use]
  pub const fn limit(&self) -> u32 {
    self.limit
  }
}

impl Attribute for SyncProcessingLimitAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::SyncProcessingLimit
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
