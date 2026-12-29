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

//! What the drop of an actor system goes by (#3601).

use super::SystemRunner;

/// Snapshot consulted by [`SystemDropDecision`](super::SystemDropDecision).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SystemDropInput {
  /// What runs the work of the system.
  pub runner: SystemRunner,
  /// Whether the thread that drops the system may wait, by
  /// [`CallerContext::may_block`](super::CallerContext::may_block).
  pub caller_may_block: bool,
  /// Whether the drop happens inside work of the system, such as a run of one
  /// of its actors, which cannot end before the drop returns.
  pub inside_own_work: bool,
}
