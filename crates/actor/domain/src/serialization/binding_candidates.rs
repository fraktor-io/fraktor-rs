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

//! What the bindings that cover a class have in common.

/// The bindings that a lookup found, in the order of the bindings.
///
/// `Unique` is Pekko's `unique(possibilities)` (`Serialization.scala:309-314`): the first binding
/// stands for all of them.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum BindingCandidates {
  /// No binding is left.
  Nothing,
  /// The first binding decides.
  Unique,
  /// The bindings are of unrelated classes and name different serializers.
  Ambiguous,
}

impl BindingCandidates {
  /// Judges `count` bindings.
  ///
  /// `first_is_most_specific` says that the class of every one is a supertype of the class of the
  /// first, and `same_serializer` that all have the serializer of the first.
  #[must_use]
  pub const fn of(count: usize, first_is_most_specific: bool, same_serializer: bool) -> Self {
    if count == 0 {
      Self::Nothing
    } else if count == 1 || first_is_most_specific || same_serializer {
      Self::Unique
    } else {
      Self::Ambiguous
    }
  }
}
