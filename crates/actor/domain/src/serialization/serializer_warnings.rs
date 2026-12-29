// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which serializers the log warns of.

#[cfg(test)]
#[path = "serializer_warnings_test.rs"]
mod tests;

/// The settings of the warning about the Java serializer.
///
/// Corresponds to `isJavaSerializationWarningEnabled` and `isWarningOnNoVerificationEnabled` of
/// `Serialization` in Apache Pekko v2.0.0 (`Serialization.scala:575-578`).
#[derive(Clone, Copy)]
pub struct SerializerWarnings {
  java_usage: bool,
  no_verification: bool,
}

impl SerializerWarnings {
  /// Takes `warn-about-java-serializer-usage` and `warn-on-no-serialization-verification`.
  #[must_use]
  pub const fn new(java_usage: bool, no_verification: bool) -> Self {
    Self { java_usage, no_verification }
  }

  /// Whether a class that a Java serializer takes is warned about, as `shouldWarnAboutJavaSerializer`
  /// says (`Serialization.scala:587-600`).
  ///
  /// `exempt_name` is a class of Pekko or of `java.lang`, and `no_verification_needed` a subtype of
  /// `NoSerializationVerificationNeeded`.
  #[must_use]
  pub const fn is_java_due(self, java_serializer: bool, exempt_name: bool, no_verification_needed: bool) -> bool {
    self.java_usage && java_serializer && !exempt_name && (self.no_verification || !no_verification_needed)
  }

  /// Whether a serializer from outside Pekko is warned about, which takes a class of Pekko, as
  /// `warnUnexpectedNonPekkoSerializer` says (`Serialization.scala:484-495`).
  #[must_use]
  pub const fn is_foreign_due(pekko_class: bool, pekko_serializer: bool) -> bool {
    pekko_class && !pekko_serializer
  }
}
