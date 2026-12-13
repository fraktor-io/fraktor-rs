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

//! Completion check at the end of `tryPush` (`ActorRefSource.scala:185-194`,
//! `ActorRefBackpressureSource.scala:86-97`).

/// Whether a draining source completes after a push attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainingCompletion;

impl DrainingCompletion {
  /// Returns `true` when the stage is completing and nothing is left to push.
  #[must_use]
  pub const fn completes(completing: bool, remaining: u32) -> bool {
    completing && remaining == 0
  }
}
