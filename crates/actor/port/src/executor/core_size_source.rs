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

//! Where the number of core threads of a `thread-pool-executor` comes from.

use super::{ExecutorKind, FixedPoolSize};

/// Where the number of core threads of a pool comes from (#2399).
///
/// Mirrors `coreOf` in `crates/actor/adaptor-std/specs/interface/std_thread_pool_factory_contract.qnt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CoreSizeSource {
  /// The settings do not ask for a thread pool of another size, so the factory keeps
  /// its own number.
  Factory,
  /// `fixed-pool-size` is a number.
  Fixed(usize),
  /// The `core-pool-size` keys, with the default of each one that is not set.
  Bounds,
}

impl CoreSizeSource {
  /// Reads the keys as `ThreadPoolExecutorConfigurator` does
  /// (`AbstractDispatcher.scala:582-593`). `kind` is the executor that the settings
  /// name, and `has_bounds` says whether one of the `core-pool-size` keys is set.
  pub(super) const fn select(kind: Option<ExecutorKind>, fixed: Option<FixedPoolSize>, has_bounds: bool) -> Self {
    let named = match kind {
      | Some(ExecutorKind::Default | ExecutorKind::ForkJoin | ExecutorKind::AffinityPool) => return Self::Factory,
      | Some(ExecutorKind::ThreadPool) => true,
      | None => false,
    };
    match fixed {
      | Some(FixedPoolSize::Threads(threads)) => Self::Fixed(threads),
      | Some(FixedPoolSize::Off) => Self::Bounds,
      | None if named || has_bounds => Self::Bounds,
      | None => Self::Factory,
    }
  }
}
