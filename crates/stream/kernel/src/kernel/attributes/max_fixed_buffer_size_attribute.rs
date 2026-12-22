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

//! Maximum fixed buffer size attribute (`ActorAttributes.MaxFixedBufferSize`, `Attributes.scala:963`).

use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;

/// Mandatory attribute controlling the threshold between `FixedSizeBuffer` and `BoundedBuffer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaxFixedBufferSizeAttribute {
  size: u32,
}

impl MaxFixedBufferSizeAttribute {
  /// Default maximum fixed buffer size (`1_000_000_000`).
  pub const DEFAULT_SIZE: u32 = 1_000_000_000;

  /// Creates a `MaxFixedBufferSizeAttribute`.
  #[must_use]
  pub const fn new(size: u32) -> Self {
    Self { size }
  }

  /// Returns the configured threshold.
  #[must_use]
  pub const fn size(&self) -> u32 {
    self.size
  }
}

impl Attribute for MaxFixedBufferSizeAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::MaxFixedBufferSize
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
