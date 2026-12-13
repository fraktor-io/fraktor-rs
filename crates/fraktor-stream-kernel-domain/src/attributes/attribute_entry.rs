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

//! Single entry in an ordered attribute list (`Attributes.scala:55`).

use super::AttributeKind;

/// Tagged attribute entry ordered most-specific first in an attribute slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttributeEntry {
  /// Kind of this attribute entry.
  pub kind: AttributeKind,
  /// Opaque value identifier or index into the caller's attribute storage.
  pub value_id: u32,
}

impl AttributeEntry {
  /// Constructs an attribute entry with the given kind and value identifier.
  #[must_use]
  pub const fn new(kind: AttributeKind, value_id: u32) -> Self {
    Self { kind, value_id }
  }
}
