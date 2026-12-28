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

//! Why a declared frame length is out of range (`TcpFraming.scala:115-125`).

/// A declared frame length the connection rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameLengthError {
  /// The little-endian `Int` is below zero.
  Negative,
  /// The length exceeds the maximum frame size of the connection's stream.
  TooLarge,
}
