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

//! Pure routee-set selection for a typed group router.

#[cfg(test)]
#[path = "group_routee_source_test.rs"]
mod tests;

/// Which subset of a receptionist listing a typed group router forwards to.
///
/// Mirrors `GroupRouterHelper.routeesToUpdate` and the unreachable fallback of
/// `GroupRouterImpl`
/// (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/GroupRouterImpl.
/// scala:80-128`):
///
/// - When reachable routees exist and `prefer_local_routees` is enabled with at least one local
///   routee, only local reachable routees are used.
/// - Otherwise, when reachable routees exist, all reachable routees are used.
/// - When no reachable routees exist and fallback is enabled (an active group router receiving a
///   listing update), all registered instances—including unreachable ones—are used instead of
///   dropping messages.
/// - When no reachable routees exist during initial startup, the empty reachable set is kept.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum GroupRouteeSource {
  /// Only the reachable routees whose address has local scope.
  LocalReachable,
  /// All reachable routees in the listing.
  AllReachable,
  /// All registered routees in the listing, including unreachable ones.
  AllInstances,
}

impl GroupRouteeSource {
  /// Selects which routee subset a group router should install for a listing.
  #[must_use]
  pub const fn select(
    prefer_local_routees: bool,
    has_local_reachable: bool,
    has_any_reachable: bool,
    allow_unreachable_fallback: bool,
  ) -> Self {
    if has_any_reachable {
      if prefer_local_routees && has_local_reachable {
        Self::LocalReachable
      } else {
        Self::AllReachable
      }
    } else if allow_unreachable_fallback {
      Self::AllInstances
    } else {
      Self::AllReachable
    }
  }
}
