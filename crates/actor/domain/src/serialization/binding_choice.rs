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

//! Which of the bindings that cover a class gives it its serializer.

#[cfg(test)]
#[path = "binding_choice_test.rs"]
mod tests;

use super::BindingCandidates;

/// The binding that a lookup takes.
///
/// Corresponds to the search in `Serialization.serializerFor` of Apache Pekko v2.0.0
/// (`Serialization.scala:317-348`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum BindingChoice {
  /// No binding covers the class.
  NoBinding,
  /// The first binding.
  First,
  /// Several bindings cover the class, and all are of Java serializers.
  OnlyJava,
  /// The first binding that is not of a Java serializer.
  FirstNotJava,
  /// The same, and the log says that there are several.
  FirstNotJavaOfSeveral,
}

impl BindingChoice {
  /// Chooses among `all` bindings, of which `not_java` are left without the Java serializers.
  #[must_use]
  pub const fn decide(all: BindingCandidates, not_java: BindingCandidates) -> Self {
    match all {
      | BindingCandidates::Nothing => Self::NoBinding,
      | BindingCandidates::Unique => Self::First,
      | BindingCandidates::Ambiguous => match not_java {
        | BindingCandidates::Nothing => Self::OnlyJava,
        | BindingCandidates::Unique => Self::FirstNotJava,
        | BindingCandidates::Ambiguous => Self::FirstNotJavaOfSeveral,
      },
    }
  }
}
