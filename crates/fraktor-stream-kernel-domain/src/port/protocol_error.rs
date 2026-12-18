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

//! Protocol violations raised on invalid port operations (`GraphStage.scala:745-746,888-891`).

/// Errors returned when a stage violates the pull/push port protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortProtocolError {
  /// Attempted to pull a closed inlet.
  CannotPullClosedPort,
  /// Attempted to pull an inlet that has already been pulled.
  CannotPullTwice,
  /// Attempted to push a closed outlet.
  CannotPushClosedPort,
  /// Attempted to push an outlet that is not in `OutReady` (not pulled or already pushed).
  CannotPushWithoutPull,
}
