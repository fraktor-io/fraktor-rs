// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure actor-ownership decision for a mutable typed behavior instance.

#[cfg(test)]
#[path = "actor_ownership_verdict_test.rs"]
mod tests;

/// Whether an incoming actor may access a mutable behavior instance.
///
/// Mirrors the context identity check in `AbstractBehavior.scala:82-88,92,98`.
/// The first delivery establishes the owner. Subsequent deliveries must match
/// both the actor path and its incarnation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActorOwnershipVerdict {
  /// No actor owns the behavior yet. Bind the incoming actor and allow access.
  BindOwner,
  /// The incoming actor matches the bound path and incarnation. Allow access.
  AllowSameOwner,
  /// The incoming actor differs in path or incarnation from the bound owner. Reject access.
  RejectForeignOwner,
}

impl ActorOwnershipVerdict {
  /// Decides whether an incoming actor may access a mutable behavior instance.
  #[must_use]
  pub const fn decide(bound_incarnation: Option<i32>, same_path: bool, incoming_incarnation: i32) -> Self {
    match bound_incarnation {
      | None => Self::BindOwner,
      | Some(owner_incarnation) => {
        if owner_incarnation == incoming_incarnation && same_path {
          Self::AllowSameOwner
        } else {
          Self::RejectForeignOwner
        }
      },
    }
  }
}
