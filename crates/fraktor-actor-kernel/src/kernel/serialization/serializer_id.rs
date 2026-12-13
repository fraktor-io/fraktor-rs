// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A serializer's identifier on the wire.

/// The signed wire identifier of a serializer.
///
/// Pekko reserves 0 through 40 for built-in serializers. Registration checks
/// for conflicting instances at the same identifier.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SerializerId(i32);

impl SerializerId {
  /// The built-in null serializer.
  pub const NULL: Self = Self(0);
  /// The Java serialization identifier.
  pub const JAVA: Self = Self(1);
  /// The built-in byte-array serializer.
  pub const BYTES: Self = Self(4);
  /// The Long primitive serializer identifier.
  pub const PRIMITIVE_LONG: Self = Self(18);
  /// The Int primitive serializer identifier.
  pub const PRIMITIVE_INT: Self = Self(19);
  /// The String primitive serializer identifier.
  pub const PRIMITIVE_STRING: Self = Self(20);
  /// The ByteString primitive serializer identifier.
  pub const PRIMITIVE_BYTESTRING: Self = Self(21);
  /// The Boolean primitive serializer identifier.
  pub const PRIMITIVE_BOOLEAN: Self = Self(35);

  /// Wraps a signed wire identifier.
  pub const fn new(value: i32) -> Self {
    Self(value)
  }

  /// Returns the signed wire identifier.
  pub const fn value(self) -> i32 {
    self.0
  }
}
