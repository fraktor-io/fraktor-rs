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

//! Result of a port transition that also tracks chasing slot ownership (#1886).

use super::PortChaseState;

/// Outcome of a port-and-chase state transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortChaseTransition {
  /// Next combined port and chase state.
  pub state: PortChaseState,
  /// Whether the connection must be placed into the ordinary FIFO event queue.
  pub enqueue: bool,
  /// Whether this transition closed a previously open port side.
  pub closed_port: bool,
}
