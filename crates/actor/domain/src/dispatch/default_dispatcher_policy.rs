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

//! Pure policy for default-dispatcher registration, kind lookup, bootstrap
//! override, and actor placement when `default-dispatcher` is `Pinned`
//! (`Dispatchers.scala:270`, #1566), and for the settings that a dispatcher
//! takes from the default one.

use core::time::Duration;

use super::{ActorExecutorPlacement, DispatcherKindTag, ExecutionContextTarget, UnavailableExecutor};

#[cfg(test)]
#[path = "default_dispatcher_policy_test.rs"]
mod tests;

/// Pure decision rules for default-dispatcher `Pinned` support.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct DefaultDispatcherPolicy;

impl DefaultDispatcherPolicy {
  /// The shortest `throughput-deadline-time` that counts as a deadline, in
  /// nanoseconds: one millisecond (`AbstractDispatcher.scala:372`).
  const MIN_THROUGHPUT_DEADLINE_NANOS: u128 = 1_000_000;

  /// Returns the resulting [`DispatcherKindTag`] after registering an executor
  /// (`pinned = true` for `with_pinned`, `pinned = false` for `with_executor`).
  ///
  /// Matches Pekko's `Dispatchers.configuratorFrom` (`Dispatchers.scala:270`),
  /// which selects `PinnedDispatcherConfigurator` regardless of whether `id`
  /// is `default-dispatcher`.
  #[must_use]
  pub const fn kind_after_registration(
    is_default_id: bool,
    existing: Option<DispatcherKindTag>,
    pinned: bool,
  ) -> DispatcherKindTag {
    if pinned {
      return DispatcherKindTag::Pinned;
    }
    match existing {
      | Some(DispatcherKindTag::Pinned) | None => {
        if is_default_id {
          DispatcherKindTag::Default
        } else {
          DispatcherKindTag::ForkJoin
        }
      },
      | Some(other) => other,
    }
  }

  /// Resolves the [`DispatcherKindTag`] reported by `Dispatchers::kind_of`.
  ///
  /// An explicit configuration (including `Pinned` on `default-dispatcher`)
  /// takes precedence over the implicit `Default` fallback for `default_id`.
  #[must_use]
  pub const fn resolve_kind(
    is_default_id: bool,
    is_builtin_non_default: bool,
    configured: Option<DispatcherKindTag>,
  ) -> Option<DispatcherKindTag> {
    match configured {
      | Some(kind) => Some(kind),
      | None => {
        if is_default_id {
          Some(DispatcherKindTag::Default)
        } else if is_builtin_non_default {
          Some(DispatcherKindTag::ForkJoin)
        } else {
          None
        }
      },
    }
  }

  /// Returns whether `BootstrapSetup::default_execution_context` runs the
  /// dispatcher that `default-dispatcher` leads to, in place of the executor that
  /// the setup may register for it.
  ///
  /// Pekko gives the context to the `default-executor` alone
  /// (`AbstractDispatcher.scala:441-446, 602-624`). So a dispatcher whose section
  /// names another executor (`names_executor`) never takes it, and neither does a
  /// pinned one, which has a thread for each of its actors. The answer is about
  /// this one dispatcher. [`fallback_factory`](Self::fallback_factory) decides for
  /// every dispatcher without a registration, whatever the default one runs on.
  #[must_use]
  pub const fn allows_bootstrap_override(
    is_default_id: bool,
    has_shared_executor: bool,
    has_pinned_executor: bool,
    names_executor: bool,
  ) -> bool {
    if has_pinned_executor || names_executor {
      false
    } else if is_default_id {
      true
    } else {
      !has_shared_executor
    }
  }

  /// Selects how an actor (including internal actors such as the dead letter
  /// listener) is placed on an executor for a resolved dispatcher.
  #[must_use]
  pub const fn actor_placement(has_shared_executor: bool, has_pinned_executor: bool) -> ActorExecutorPlacement {
    if has_shared_executor {
      ActorExecutorPlacement::SharedPoolSlot
    } else if has_pinned_executor {
      ActorExecutorPlacement::DedicatedPinnedExecutor
    } else {
      ActorExecutorPlacement::Manual
    }
  }

  /// Selects where tasks submitted to a resolved dispatcher's execution
  /// context run (#1750).
  ///
  /// `CallingThread` always wins, even when the dispatcher is the default or
  /// also has a pool slot registered. Otherwise, the default dispatcher uses
  /// the system's default context, an explicit pool slot takes precedence over
  /// lazy fallbacks, and a boundary's built-in factory takes precedence over
  /// the default executor factory.
  #[must_use]
  pub const fn execution_context_target(
    kind: Option<DispatcherKindTag>,
    is_default: bool,
    has_slot: bool,
    has_builtin_factory: bool,
    has_default_factory: bool,
    has_pool: bool,
  ) -> ExecutionContextTarget {
    if matches!(kind, Some(DispatcherKindTag::CallingThread)) {
      return ExecutionContextTarget::CallingThread;
    }
    if is_default {
      return ExecutionContextTarget::DefaultContext;
    }
    if has_slot {
      return ExecutionContextTarget::ExistingSlot;
    }
    if matches!(kind, Some(DispatcherKindTag::Pinned)) {
      return ExecutionContextTarget::PinnedDedicated;
    }
    let inherits = !matches!(kind, Some(DispatcherKindTag::Manual));
    if inherits && has_pool {
      if has_builtin_factory {
        return ExecutionContextTarget::BuiltinFallbackSlot;
      }
      if has_default_factory {
        return ExecutionContextTarget::DefaultFallbackSlot;
      }
    }
    ExecutionContextTarget::NoExecutor
  }

  /// Resolves the throughput of a non-pinned dispatcher that has no explicit
  /// pool slot yet (`Dispatchers.scala:218-232`, `appConfig.withFallback(defaultDispatcherConfig)`).
  ///
  /// Precedence:
  /// 1. The dispatcher's own configured `throughput` (`own`)
  /// 2. Built-in default throughput (`builtin`, e.g., `1` for `default-blocking-io-dispatcher`)
  /// 3. The default dispatcher's own configured `throughput` (`default_own`)
  /// 4. The default dispatcher's registered executor throughput (`default_registered`)
  /// 5. The manual fallback throughput (`manual_default`)
  #[must_use]
  pub const fn resolve_fallback_throughput(
    own: Option<u32>,
    builtin: Option<u32>,
    default_own: Option<u32>,
    default_registered: Option<u32>,
    manual_default: u32,
  ) -> u32 {
    if let Some(value) = own {
      value
    } else if let Some(value) = builtin {
      value
    } else if let Some(value) = default_own {
      value
    } else if let Some(value) = default_registered {
      value
    } else {
      manual_default
    }
  }

  /// Resolves the `throughput-deadline-time` of a dispatcher that shares its
  /// executor, or none when its runs have no deadline.
  ///
  /// The time of the dispatcher itself (`own`) goes ahead of the one of the
  /// default dispatcher (`default_own`, `Dispatchers.scala:218-232`). Only the
  /// chosen time is judged: one under a millisecond is no deadline
  /// (`AbstractDispatcher.scala:372`), so an `own` of zero turns the deadline of
  /// the default dispatcher off.
  #[must_use]
  pub const fn resolve_throughput_deadline(own: Option<Duration>, default_own: Option<Duration>) -> Option<Duration> {
    let chosen = if own.is_some() { own } else { default_own };
    match chosen {
      | Some(time) if time.as_nanos() >= Self::MIN_THROUGHPUT_DEADLINE_NANOS => Some(time),
      | _ => None,
    }
  }

  /// Selects what makes the executor of a dispatcher without a registration, from
  /// its own section alone.
  ///
  /// The `default-executor` is the given execution context, or else its fallback,
  /// which is a factory of the platform or the setup (`own`). Every other executor
  /// comes from such a factory only (`AbstractDispatcher.scala:441-447, 602-625`).
  ///
  /// # Errors
  ///
  /// Returns [`UnavailableExecutor`] when nothing makes the executor. Pekko throws
  /// there and never takes the context instead (`AbstractDispatcher.scala:426-438`).
  pub fn fallback_factory<T>(
    names_executor: bool,
    own: Option<T>,
    bootstrap: Option<T>,
  ) -> Result<T, UnavailableExecutor> {
    match (names_executor, bootstrap, own) {
      | (false, Some(context), _) => Ok(context),
      | (_, _, Some(factory)) => Ok(factory),
      | _ => Err(UnavailableExecutor),
    }
  }
}
