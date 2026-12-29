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

//! The router a deployment names, as read from a section or built in code.

use alloc::{borrow::Cow, format, string::String, vec::Vec};

use fraktor_actor_domain::routing::{RouterFallback, RouterFamily};

use super::{deployed_resizer::DeployedResizer, group_kind::GroupKind};
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::Props;
use crate::kernel::routing::router_config::CustomRouterConfig;
use crate::kernel::routing::router_config::FromConfig;
use crate::kernel::routing::router_config::GroupRouterConfig;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::PoolRouteePlacement;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "deployed_router_test.rs"]
mod tests;

/// The router a [`Deploy`](super::Deploy) names: the `routerConfig` of
/// Pekko's `Deploy`.
///
/// A section read by the [`Deployer`](super::Deployer) yields
/// [`NoRouter`](Self::NoRouter), [`Pool`](Self::Pool),
/// [`Group`](Self::Group) or [`Custom`](Self::Custom), the shapes
/// `Deployer.createRouterConfig` builds. A deployment built in code names
/// any router a recipe can carry: [`PoolConfig`](Self::PoolConfig),
/// [`GroupConfig`](Self::GroupConfig), [`FromConfig`](Self::FromConfig),
/// [`Custom`](Self::Custom) or [`NoRouter`](Self::NoRouter). The two shapes
/// of a pool or a group compare equal when the original's routers do, and
/// are layered over a recipe's router by one rule,
/// [`RouterFallback`].
///
/// A `match` written before the code shapes were added needs an arm for
/// each of them, for example
/// `DeployedRouter::PoolConfig(_) | DeployedRouter::GroupConfig(_) | DeployedRouter::FromConfig(_) => {}`.
#[derive(Clone, Debug)]
pub enum DeployedRouter {
  /// `router = from-code`, or no router. Mirrors `NoRouter`.
  NoRouter,
  /// A pool read from a section. Mirrors the `Pool` implementations.
  Pool {
    /// The kind of pool.
    kind: PoolKind,
    /// The number of routees, in the original's `Int` range: a
    /// negative value is held as written.
    nr_of_instances: i32,
    /// The resizer, for the kinds that read one.
    resizer: Option<DeployedResizer>,
    /// Whether the pool uses the pool dispatcher. Balancing pools
    /// never do: the original's constructor does not read it.
    use_pool_dispatcher: bool,
    /// Where the routees are deployed, when a provider decides that. A
    /// deployer of the provider sets it; the section itself has none.
    routee_placement: Option<Arc<dyn PoolRouteePlacement>>,
  },
  /// A group read from a section. Mirrors the `Group` implementations.
  Group {
    /// The kind of group.
    kind: GroupKind,
    /// The routee paths, from the section's `routees.paths`.
    paths: Vec<String>,
  },
  /// A router the user writes, created by the function registered
  /// under the section's name, or given in code. Mirrors a
  /// `CustomRouterConfig`.
  Custom(Arc<dyn CustomRouterConfig>),
  /// A pool built in code, with its strategy, head dispatcher and hash
  /// mapping.
  PoolConfig(RouterConfig),
  /// A group built in code, with its head dispatcher and hash mapping.
  GroupConfig(GroupRouterConfig),
  /// `FromConfig` built in code.
  FromConfig(FromConfig),
}

impl DeployedRouter {
  /// The kind of this router, as `withFallback` treats it.
  pub(crate) fn family(&self) -> RouterFamily {
    match self {
      | Self::NoRouter => RouterFamily::NoRouter,
      | Self::Pool { kind, .. } => pool_family(kind),
      | Self::PoolConfig(pool) => pool_family(&pool.pool),
      | Self::Group { kind, .. } => group_family(*kind),
      | Self::GroupConfig(group) => group_family(group.kind),
      | Self::FromConfig(_) => RouterFamily::FromConfig,
      | Self::Custom(_) => RouterFamily::Custom,
    }
  }

  /// Returns this router in the code shape. A pool read from a section
  /// takes a fresh copy of an optimal-size-exploring resizer, so each
  /// router it heads explores on its own.
  #[must_use]
  pub fn in_code(&self) -> DeployedRouter {
    match self {
      | Self::Pool { kind, nr_of_instances, resizer, use_pool_dispatcher, routee_placement } => {
        let pool =
          section_pool(kind, *nr_of_instances, *use_pool_dispatcher).with_routee_placement(routee_placement.clone());
        Self::PoolConfig(match resizer {
          | None => pool,
          | Some(DeployedResizer::Default(resizer)) => pool.with_resizer(resizer.clone()),
          | Some(DeployedResizer::OptimalSizeExploring(resizer)) => pool.with_resizer(resizer.fresh_copy()),
        })
      },
      | Self::Group { kind, paths } => Self::GroupConfig(GroupRouterConfig::new(*kind, paths.clone())),
      | other => other.clone(),
    }
  }

  /// Returns this router with its routees deployed as `placement` says. A pool read from a section stays in
  /// that shape, so that [`in_code`](Self::in_code) still takes a fresh exploring resizer. A router that is no pool
  /// has no placement and stays as it is.
  #[must_use]
  pub fn with_routee_placement(self, placement: Option<Arc<dyn PoolRouteePlacement>>) -> DeployedRouter {
    match self {
      | Self::Pool { kind, nr_of_instances, resizer, use_pool_dispatcher, .. } => {
        Self::Pool { kind, nr_of_instances, resizer, use_pool_dispatcher, routee_placement: placement }
      },
      | Self::PoolConfig(pool) => Self::PoolConfig(pool.with_routee_placement(placement)),
      | other => other,
    }
  }

  /// Returns `props` with this router layered over their router, as
  /// `routerConfig.withFallback(props.routerConfig)` does: for
  /// `Props.withDeploy` (`Deployer.scala:113`) and for the section of the
  /// path at the spawn (`ActorRefProvider.scala:729-731`).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when this router is a consistent-hashing one and the router of
  /// `props` is neither `NoRouter`, `FromConfig` nor the same
  /// consistent-hashing kind, as `ConsistentHashingPool.withFallback` and
  /// `ConsistentHashingGroup.withFallback` throw `IllegalArgumentException`
  /// (`ConsistentHashing.scala:357-361, 427-431`), and when the placement of
  /// this pool does not layer
  /// ([`PoolRouteePlacement::with_fallback`](crate::kernel::routing::router_config::PoolRouteePlacement::with_fallback)).
  pub(crate) fn layered_over(&self, props: Props) -> Result<Props, ConfigurationError> {
    let code = self.in_code().placed_over(props.deployed_router())?;
    let fallback = code.fallback_family(props.deployed_router());
    let layered = match (RouterFallback::decide(code.family(), fallback), code) {
      | (RouterFallback::TakeFallback, _) => return Ok(props),
      | (RouterFallback::Refuse, code) => {
        let expected =
          if matches!(code, Self::PoolConfig(_)) { "ConsistentHashingPool" } else { "ConsistentHashingGroup" };
        let actual = props.deployed_router().described();
        return Err(ConfigurationError::new(format!("Expected {expected}, got [{actual}]")));
      },
      | (RouterFallback::FillUnset { resizer, hash_mapping }, Self::PoolConfig(pool)) => {
        Self::PoolConfig(fill_unset(pool, props.deployed_router(), resizer, hash_mapping))
      },
      | (RouterFallback::TakeHashMapping, Self::GroupConfig(group)) => Self::GroupConfig(match props.group_router() {
        | Some(other) => group.with_hash_mapping_of(other),
        | None => group,
      }),
      | (_, code) => code,
    };
    Ok(props.with_deployed_router(layered))
  }

  /// Layers the placement of the routees of this pool over the one of `fallback`, before the pools themselves
  /// (`RemoteRouterConfig.scala:85-91`).
  fn placed_over(self, fallback: &DeployedRouter) -> Result<Self, ConfigurationError> {
    match self {
      | Self::PoolConfig(pool) => {
        let placement =
          pool.routee_placement().map(|own| own.with_fallback(fallback.routee_placement())).transpose()?;
        Ok(Self::PoolConfig(pool.with_routee_placement(placement)))
      },
      | other => Ok(other),
    }
  }

  /// The kind of `fallback` as the pool or group in this router sees it. A pool with a placement is layered over
  /// the local pool of another one, and every other router over a pool that is none of the special kinds.
  fn fallback_family(&self, fallback: &DeployedRouter) -> RouterFamily {
    if fallback.routee_placement().is_some() && self.routee_placement().is_none() {
      RouterFamily::Pool
    } else {
      fallback.family()
    }
  }

  fn routee_placement(&self) -> Option<&Arc<dyn PoolRouteePlacement>> {
    match self {
      | Self::Pool { routee_placement, .. } => routee_placement.as_ref(),
      | Self::PoolConfig(pool) => pool.routee_placement(),
      | _ => None,
    }
  }

  fn described(&self) -> String {
    match self {
      | Self::Custom(_) => String::from("a custom router"),
      | Self::PoolConfig(pool) => format!("{pool:?}"),
      | Self::GroupConfig(group) => format!("{group:?}"),
      | other => format!("{other:?}"),
    }
  }

  /// This pool in the code shape, for comparing the two shapes.
  fn pool_view(&self) -> Option<Cow<'_, RouterConfig>> {
    match self {
      | Self::Pool { kind, nr_of_instances, resizer, use_pool_dispatcher, routee_placement } => {
        let pool =
          section_pool(kind, *nr_of_instances, *use_pool_dispatcher).with_routee_placement(routee_placement.clone());
        Some(Cow::Owned(match resizer {
          | None => pool,
          | Some(DeployedResizer::Default(resizer)) => pool.with_resizer(resizer.clone()),
          | Some(DeployedResizer::OptimalSizeExploring(resizer)) => pool.with_resizer(resizer.clone()),
        }))
      },
      | Self::PoolConfig(pool) => Some(Cow::Borrowed(pool)),
      | _ => None,
    }
  }

  /// This group in the code shape, for comparing the two shapes.
  fn group_view(&self) -> Option<Cow<'_, GroupRouterConfig>> {
    match self {
      | Self::Group { kind, paths } => Some(Cow::Owned(GroupRouterConfig::new(*kind, paths.clone()))),
      | Self::GroupConfig(group) => Some(Cow::Borrowed(group)),
      | _ => None,
    }
  }
}

impl PartialEq for DeployedRouter {
  /// Compares as the original's router configurations do. A pool or group
  /// read from a section equals the one built in code that the original's
  /// `Deployer.createRouterConfig` would have built: the section's pool has
  /// `Pool.defaultSupervisorStrategy`, the default head dispatcher and no
  /// hash mapping. `FromConfig` compares as [`FromConfig`] does and a user's
  /// router by identity.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::NoRouter, Self::NoRouter) => true,
      | (Self::Custom(mine), Self::Custom(theirs)) => **mine == **theirs,
      | (Self::FromConfig(mine), Self::FromConfig(theirs)) => mine == theirs,
      | _ => match (self.pool_view(), other.pool_view()) {
        | (Some(mine), Some(theirs)) => mine == theirs,
        | (None, None) => {
          matches!((self.group_view(), other.group_view()), (Some(mine), Some(theirs)) if mine == theirs)
        },
        | _ => false,
      },
    }
  }
}

fn section_pool(kind: &PoolKind, nr_of_instances: i32, use_pool_dispatcher: bool) -> RouterConfig {
  RouterConfig::with_written_size(kind.clone(), nr_of_instances).with_pool_dispatcher(use_pool_dispatcher)
}

const fn pool_family(kind: &PoolKind) -> RouterFamily {
  match kind {
    | PoolKind::Balancing => RouterFamily::BalancingPool,
    | PoolKind::ConsistentHashing { .. } => RouterFamily::ConsistentHashingPool,
    | _ => RouterFamily::Pool,
  }
}

const fn group_family(kind: GroupKind) -> RouterFamily {
  match kind {
    | GroupKind::ConsistentHashing { .. } => RouterFamily::ConsistentHashingGroup,
    | _ => RouterFamily::Group,
  }
}

/// Takes what `pool` leaves unset from the pool or `FromConfig` of the
/// fallback, as `overrideUnsetConfig` does (`RouterConfig.scala:116-133`):
/// the strategy, the resizer when `resizer` holds, and, when
/// `hash_mapping` holds, the hash mapping of a consistent-hashing pool.
fn fill_unset(pool: RouterConfig, fallback: &DeployedRouter, resizer: bool, hash_mapping: bool) -> RouterConfig {
  match fallback {
    | DeployedRouter::PoolConfig(other) => {
      let filled = pool.override_unset(other.supervisor_strategy(), other.shared_resizer().filter(|_| resizer));
      if hash_mapping {
        filled.with_hash_mapping_of(other)
      } else {
        filled
      }
    },
    | DeployedRouter::FromConfig(other) => {
      pool.override_unset(other.supervisor_strategy(), other.shared_resizer().filter(|_| resizer))
    },
    | _ => pool,
  }
}
