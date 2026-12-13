// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Main and observer output policies of WireTap.

/// A branch of WireTap (`Graph.scala:784-835`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireTapBranch {
  /// The branch that drives upstream demand and lifetime.
  Main,
  /// The observer branch, which can stop independently.
  Tap,
}

impl WireTapBranch {
  /// Whether demand or cancellation on this branch propagates to upstream.
  #[must_use]
  pub const fn controls_upstream(self) -> bool {
    matches!(self, Self::Main)
  }
}
