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

//! How a listener goes on after it accepted a connection.

/// How a listener goes on after it accepted a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptStep {
  /// Takes one more connection in this turn, if one is there.
  Try,
  /// Waits for the next connection.
  Wait,
}
