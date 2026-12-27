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

//! Input buffer attribute (`Attributes.InputBuffer`, `Attributes.scala:445`).

use core::any::Any;

use fraktor_stream_kernel_domain::{
  attributes::AttributeKind,
  boundary::{InputBufferConfig, InputBufferError},
};

use super::Attribute;

/// Mandatory attribute specifying `(initial, max)` input buffer sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputBufferAttribute {
  config: InputBufferConfig,
}

impl InputBufferAttribute {
  /// Creates a validated input buffer attribute.
  ///
  /// # Errors
  /// Returns an error if the initial size is zero or exceeds the maximum, or the maximum is not a power of two.
  pub fn new(initial: u32, max: u32) -> Result<Self, InputBufferError> {
    Ok(Self { config: InputBufferConfig::validate(initial, max)? })
  }

  /// Returns the validated [`InputBufferConfig`].
  #[must_use]
  pub const fn config(&self) -> InputBufferConfig {
    self.config
  }

  /// Returns the initial buffer size.
  #[must_use]
  pub const fn initial(&self) -> u32 {
    self.config.initial()
  }

  /// Returns the maximum buffer size.
  #[must_use]
  pub const fn max(&self) -> u32 {
    self.config.max()
  }
}

impl Attribute for InputBufferAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::InputBuffer
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}
