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

//! Connection snapshot state (`GraphInterpreter.scala:961-971`).

/// Observable snapshot state of one connection in
/// [`RunningInterpreterSnapshot`](super::RunningInterpreterSnapshot).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionSnapshotState {
  /// Downstream is expected to pull (`InReady | Pushing`).
  ShouldPull,
  /// Upstream is expected to push (`OutReady | Pulling`).
  ShouldPush,
  /// At least one side of the connection is closed.
  Closed,
}
