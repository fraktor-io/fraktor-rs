// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a restart recovered (`DurableStateBehaviorTestKit.scala:162-171`).

/// The result of [`restart`](super::DurableStateBehaviorTestKit::restart).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartResult<S> {
  pub(super) state: S,
}

impl<S> RestartResult<S> {
  /// Returns the state after the recovery.
  #[must_use]
  pub const fn state(&self) -> &S {
    &self.state
  }
}
