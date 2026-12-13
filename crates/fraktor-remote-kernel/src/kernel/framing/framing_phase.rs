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

//! The parse steps of the framing stage (`TcpFraming.scala:88-131`).

/// Where the framing stage stands on its connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FramingPhase {
  /// `ReadMagic`: reading the 4-byte magic.
  Magic,
  /// `ReadStreamId`: reading the stream byte.
  StreamId,
  /// `ReadFrame`: reading the 4-byte length of the next frame.
  Length,
  /// Reading the body of the current frame.
  Body,
  /// A complete frame waits for downstream demand.
  Ready,
  /// Downstream holds the current frame; input is deferred until it is consumed.
  Emitting,
  /// The connection ended cleanly or was cancelled.
  Closed,
  /// The connection failed with a [`super::FramingError`].
  Failed,
}
