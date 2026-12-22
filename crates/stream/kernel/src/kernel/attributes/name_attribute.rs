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

//! Stage/section name attribute (`Attributes.Name`, `Attributes.scala:407`).

use alloc::string::String;
use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;

/// Named attribute identifying a stage or enclosing graph section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameAttribute {
  name: String,
}

impl NameAttribute {
  /// Creates a new name attribute.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self { name: name.into() }
  }

  /// Returns the name string.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }
}

impl Attribute for NameAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::Name
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }
}
