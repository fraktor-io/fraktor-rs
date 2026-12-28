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

//! Pure verdict for built-in dispatcher registration, default throughput,
//! and resolved dispatcher lookup.

use super::{DispatcherRef, DispatcherSelection};

#[cfg(test)]
#[path = "dispatcher_lookup_verdict_test.rs"]
mod tests;

/// Built-in default throughput for `default-dispatcher` and `internal-dispatcher`
/// (`reference.conf:623, 646`).
pub const DEFAULT_AND_INTERNAL_THROUGHPUT: u32 = 5;

/// Built-in default throughput for `default-blocking-io-dispatcher`
/// (`reference.conf:658`).
pub const BLOCKING_IO_THROUGHPUT: u32 = 1;

/// Pure verdict of checking whether a resolved dispatcher reference is
/// configured and what default throughput applies (`Dispatchers.scala:65-77`,
/// `reference.conf:638-676`, `ActorRefProvider.scala:711-712`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum DispatcherLookupVerdict {
  /// The dispatcher is configured; carries its built-in default throughput.
  Configured(u32),
  /// The dispatcher is not configured (`ConfigurationException`).
  NotConfigured,
}

impl DispatcherLookupVerdict {
  /// Returns whether `dispatcher` is one of the built-in dispatchers that
  /// Pekko provides without user configuration.
  #[must_use]
  pub const fn is_builtin(dispatcher: DispatcherRef) -> bool {
    matches!(
      dispatcher,
      DispatcherRef::NotGiven | DispatcherRef::Default | DispatcherRef::Internal | DispatcherRef::BlockingIo
    )
  }

  /// Resolves the effective [`DispatcherRef`] from a [`DispatcherSelection`]
  /// and the candidate sources.
  #[must_use]
  pub const fn resolve_inherited_ref(
    selection: DispatcherSelection,
    deploy: DispatcherRef,
    props: DispatcherRef,
    parent: DispatcherRef,
  ) -> DispatcherRef {
    match selection {
      | DispatcherSelection::FromDeploy => deploy,
      | DispatcherSelection::FromParent => resolve_inherited_parent(parent),
      | DispatcherSelection::FromProps => resolve_inherited_props(props),
      | DispatcherSelection::UseDefault => DispatcherRef::Default,
    }
  }

  /// Returns whether a lookup follows the built-in alias of
  /// `pekko.stream.materializer.blocking-io-dispatcher` to
  /// `pekko.actor.default-blocking-io-dispatcher` (stream `reference.conf:35`).
  ///
  /// The caller has already found no dispatcher definition for the name. The
  /// built-in alias is a `reference.conf` value, so an alias of the user
  /// (`has_configured_alias`) replaces it, and a dispatcher registered under
  /// the name (`is_registered`) is used instead of the configuration
  /// (`Dispatchers.scala:159-182`). Without a known target there is nothing to
  /// follow, and the name stays not configured.
  #[must_use]
  pub const fn follows_builtin_blocking_io_alias(
    is_stream_blocking_io: bool,
    has_configured_alias: bool,
    is_registered: bool,
    is_target_known: bool,
  ) -> bool {
    is_stream_blocking_io && !has_configured_alias && !is_registered && is_target_known
  }

  /// Verifies whether `dispatcher` is configured given `is_registered_custom`
  /// for custom IDs, and returns its built-in default throughput when accepted.
  #[must_use]
  pub const fn verify(dispatcher: DispatcherRef, is_registered_custom: bool) -> Self {
    match dispatcher {
      | DispatcherRef::NotGiven | DispatcherRef::Default | DispatcherRef::Internal => {
        Self::Configured(DEFAULT_AND_INTERNAL_THROUGHPUT)
      },
      | DispatcherRef::BlockingIo => Self::Configured(BLOCKING_IO_THROUGHPUT),
      | DispatcherRef::SameAsParent => Self::NotConfigured,
      | DispatcherRef::Custom => {
        if is_registered_custom {
          Self::Configured(DEFAULT_AND_INTERNAL_THROUGHPUT)
        } else {
          Self::NotConfigured
        }
      },
    }
  }
}

const fn resolve_inherited_parent(parent: DispatcherRef) -> DispatcherRef {
  match parent {
    | DispatcherRef::NotGiven | DispatcherRef::SameAsParent => DispatcherRef::Default,
    | other => other,
  }
}

const fn resolve_inherited_props(props: DispatcherRef) -> DispatcherRef {
  match props {
    | DispatcherRef::NotGiven => DispatcherRef::Default,
    | other => other,
  }
}
