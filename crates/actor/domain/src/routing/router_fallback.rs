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

//! What a router configuration keeps when it is layered over another.

#[cfg(test)]
#[path = "router_fallback_test.rs"]
mod tests;

use super::RouterFamily;

/// The result of `preferred.withFallback(fallback)` for two router
/// configurations, by kind.
///
/// Pekko layers a deployment's router over the router of the props with
/// `withFallback`, both when `Props.withDeploy` is called
/// (`Deployer.scala:113`) and when a deployment section is applied at the
/// spawn (`ActorRefProvider.scala:729-731`).
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum RouterFallback {
  /// The fallback, whole: `NoRouter.withFallback`.
  TakeFallback,
  /// The preferred configuration, whole.
  KeepPreferred,
  /// The preferred pool, with the supervisor strategy it leaves unset taken
  /// from the fallback pool, and the resizer it leaves unset when `resizer`
  /// holds. When `hash_mapping` holds, the hash mapping is the fallback's
  /// whether or not the preferred pool has one.
  FillUnset {
    /// Whether an unset resizer is taken from the fallback.
    resizer: bool,
    /// Whether the hash mapping is replaced by the fallback's.
    hash_mapping: bool,
  },
  /// The preferred group, with the fallback's hash mapping.
  TakeHashMapping,
  /// `withFallback` throws `IllegalArgumentException`: a consistent-hashing
  /// router over a router of another kind.
  Refuse,
}

impl RouterFallback {
  /// Decides what `preferred.withFallback(fallback)` keeps.
  ///
  /// - `NoRouter` gives the fallback (`RouterConfig.scala:373`).
  /// - A pool keeps itself over `NoRouter`, and over another `Pool` takes
  ///   the strategy and the resizer it leaves unset
  ///   (`RouterConfig.scala:116-133`). `BalancingPool` takes only the
  ///   strategy (`Balancing.scala:151-165`).
  /// - `ConsistentHashingPool` takes the unset values from `FromConfig`,
  ///   additionally the hash mapping from another `ConsistentHashingPool`,
  ///   and refuses any other router (`ConsistentHashing.scala:357-361`).
  /// - `ConsistentHashingGroup` keeps itself over `FromConfig` and
  ///   `NoRouter`, takes the hash mapping of another
  ///   `ConsistentHashingGroup`, and refuses any other router
  ///   (`ConsistentHashing.scala:427-431`).
  /// - `FromConfig`, the other groups and a user's router keep themselves
  ///   (`RouterConfig.scala:94`).
  #[must_use]
  pub const fn decide(preferred: RouterFamily, fallback: RouterFamily) -> Self {
    match preferred {
      | RouterFamily::NoRouter => Self::TakeFallback,
      | RouterFamily::Pool => Self::over_pool(fallback, true),
      | RouterFamily::BalancingPool => Self::over_pool(fallback, false),
      | RouterFamily::ConsistentHashingPool => match fallback {
        | RouterFamily::NoRouter => Self::KeepPreferred,
        | RouterFamily::FromConfig => Self::FillUnset { resizer: true, hash_mapping: false },
        | RouterFamily::ConsistentHashingPool => Self::FillUnset { resizer: true, hash_mapping: true },
        | _ => Self::Refuse,
      },
      | RouterFamily::ConsistentHashingGroup => match fallback {
        | RouterFamily::NoRouter | RouterFamily::FromConfig => Self::KeepPreferred,
        | RouterFamily::ConsistentHashingGroup => Self::TakeHashMapping,
        | _ => Self::Refuse,
      },
      | RouterFamily::FromConfig | RouterFamily::Group | RouterFamily::Custom => Self::KeepPreferred,
    }
  }

  /// Decides what `preferred.withFallback(fallback)` keeps when a provider
  /// may place the routees of either pool, as Pekko's `RemoteRouterConfig`
  /// does. The kind of a placed pool is the kind of its local pool.
  ///
  /// - A placed pool layers its local pool, over the local pool of a placed
  ///   fallback and over any other fallback itself
  ///   (`RemoteRouterConfig.scala:87-93`).
  /// - Every other router sees a placed fallback as a `Pool` of no special
  ///   kind (`RemoteRouterConfig.scala:47`): a consistent-hashing pool
  ///   refuses it even when its local pool is a consistent-hashing one.
  ///
  /// Whether two placed pools nest too deep to layer is not decided here.
  #[must_use]
  pub const fn decide_placed(
    preferred: RouterFamily,
    is_preferred_placed: bool,
    fallback: RouterFamily,
    is_fallback_placed: bool,
  ) -> Self {
    if is_fallback_placed && !is_preferred_placed {
      Self::decide(preferred, RouterFamily::Pool)
    } else {
      Self::decide(preferred, fallback)
    }
  }

  const fn over_pool(fallback: RouterFamily, resizer: bool) -> Self {
    if fallback.is_pool() {
      Self::FillUnset { resizer, hash_mapping: false }
    } else {
      Self::KeepPreferred
    }
  }
}
