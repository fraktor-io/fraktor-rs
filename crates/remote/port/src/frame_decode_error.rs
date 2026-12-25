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

//! Framing error reported across the port boundary (`TcpFraming.scala:94-125`).

/// Framing failure produced by [`super::FrameDecoderPort`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameDecodeError {
  /// Connection header magic did not match any accepted `tcp-magic`.
  InvalidMagic,
  /// Frame length prefix decoded as negative.
  InvalidFrameLength,
  /// Frame length exceeded the configured stream maximum.
  FrameTooLarge,
  /// Complete frame belonged to an unassigned Artery stream identifier.
  UnknownStream(u8),
  /// Input ended inside the connection header, length prefix, or frame body.
  Truncated,
}
