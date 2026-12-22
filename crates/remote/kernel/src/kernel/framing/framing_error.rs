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

//! Why the framing stage failed its connection (`FramingException`, `TcpFraming.scala:94-125`).

use fraktor_remote_kernel_domain::framing::FrameLengthError;

/// A framing failure; it tears down the connection only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FramingError {
  /// The connection did not start with an accepted magic.
  InvalidMagic,
  /// The stream byte names no Artery stream (`Unexpected streamId`).
  UnknownStream(u8),
  /// The frame length is negative or above the stream's maximum frame size.
  FrameLength(FrameLengthError),
  /// The input ended inside the magic, a frame header, or a frame body.
  Truncated,
}
