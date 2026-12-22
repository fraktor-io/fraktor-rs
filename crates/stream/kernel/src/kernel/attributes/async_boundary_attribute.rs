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

//! Asynchronous boundary marker attribute (`Attributes.AsyncBoundary`, `Attributes.scala:449`).

use core::any::Any;

use fraktor_stream_kernel_domain::attributes::AttributeKind;

use super::Attribute;

/// Marker attribute requesting an asynchronous island boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsyncBoundaryAttribute;

impl Attribute for AsyncBoundaryAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn kind() -> AttributeKind {
    AttributeKind::AsyncBoundary
  }

  fn attribute_kind(&self) -> AttributeKind {
    Self::kind()
  }
}
