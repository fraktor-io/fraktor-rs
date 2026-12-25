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

//! Sans-IO TCP frame decoder port driven by transport adaptors (`TcpFraming.scala:73-131`).

use super::{FrameDecodeError, FrameSinkPort};

/// Decodes raw inbound TCP byte chunks into Artery frames delivered to a [`FrameSinkPort`].
///
/// Transport adaptors (`fraktor-remote-adaptor-std`, `fraktor-remote-adaptor-tokio`) drive this
/// port instead of re-implementing Artery TCP framing locally.
pub trait FrameDecoderPort {
  /// Offers a raw byte `chunk` from the socket and drains all complete frames into `sink`,
  /// returning the number of frames delivered.
  ///
  /// # Errors
  /// Returns [`FrameDecodeError`] on invalid magic, frame length violation, unknown stream ID,
  /// or truncation.
  fn offer_and_drain(&mut self, chunk: &[u8], sink: &mut dyn FrameSinkPort) -> Result<usize, FrameDecodeError>;

  /// Signals EOF on the inbound byte stream.
  ///
  /// # Errors
  /// Returns [`FrameDecodeError::Truncated`] if EOF occurred mid-header or mid-frame.
  fn end_of_input(&mut self) -> Result<(), FrameDecodeError>;

  /// Cancels decoding and releases any buffered partial frame.
  fn cancel(&mut self);
}
