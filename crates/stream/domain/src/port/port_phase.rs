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

//! Exclusive active phase of a single `GraphInterpreter` connection.

/// The mutually exclusive active phase of a connection (`GraphInterpreter.scala:46-50`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortPhase {
  /// Downstream may pull.
  InReady,
  /// A pull is in flight toward upstream.
  Pulling,
  /// Upstream may push.
  OutReady,
  /// A push is in flight toward downstream.
  Pushing,
}
