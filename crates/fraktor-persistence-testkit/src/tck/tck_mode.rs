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

//! Execution route matrix for Plugin TCK conformance suites.

/// Selects how a Plugin TCK suite dispatches and drives `#941` port futures.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TckMode {
  /// Direct GAT future call driven through `fraktor_persistence_kernel::drive`.
  DirectSync,
  /// Direct GAT future call awaited inside an `async` consumer.
  DirectAsync,
  /// `PersistencePluginRegistry` erased view driven through `fraktor_persistence_kernel::drive`.
  RegistrySync,
  /// `PersistencePluginRegistry` erased view awaited inside an `async` consumer.
  RegistryAsync,
}

impl TckMode {
  /// Returns all four execution modes covering direct/registry and sync/async paths.
  #[must_use]
  pub const fn all() -> [Self; 4] {
    [Self::DirectSync, Self::DirectAsync, Self::RegistrySync, Self::RegistryAsync]
  }

  /// Returns `true` when this mode resolves the plugin via `PersistencePluginRegistry`.
  #[must_use]
  pub const fn uses_registry(self) -> bool {
    matches!(self, Self::RegistrySync | Self::RegistryAsync)
  }

  /// Returns `true` when this mode awaits the port future inside an `async` block.
  #[must_use]
  pub const fn uses_async_await(self) -> bool {
    matches!(self, Self::DirectAsync | Self::RegistryAsync)
  }
}
