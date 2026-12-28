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

//! Result of a port state transition.

use super::PortState;

/// Next `PortState` paired with whether the connection should be enqueued for event processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortTransition {
  /// Updated port state.
  pub state: PortState,
  /// Whether the interpreter should enqueue/chase the connection.
  pub enqueue: bool,
  /// Whether this transition newly closed a port that decrements a stage's shutdown counter.
  pub closed_port: bool,
}
