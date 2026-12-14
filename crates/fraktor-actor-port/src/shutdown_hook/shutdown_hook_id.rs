// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Identifier of a registered process shutdown hook.

/// Opaque identifier returned by [`ShutdownHooks::add_hook`](super::ShutdownHooks::add_hook)
/// and passed to [`ShutdownHooks::remove_hook`](super::ShutdownHooks::remove_hook).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShutdownHookId(u64);

impl ShutdownHookId {
  /// Creates a shutdown hook identifier from a raw registry value.
  pub const fn new(value: u64) -> Self {
    Self(value)
  }

  /// Returns the underlying registry value.
  pub const fn as_u64(self) -> u64 {
    self.0
  }
}
