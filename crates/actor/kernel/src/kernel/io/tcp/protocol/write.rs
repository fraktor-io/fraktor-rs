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

//! Bytes to send to the peer.

use super::WriteAck;
use crate::kernel::bytes::byte_string::ByteString;

/// Bytes to send to the peer. Mirrors `Tcp.Write`.
#[derive(Clone, Debug)]
pub struct Write {
  data: ByteString,
  ack: WriteAck,
}

impl Write {
  /// Sends `data` without an acknowledgement.
  #[must_use]
  pub const fn new(data: ByteString) -> Self {
    Self { data, ack: WriteAck::NoAck(None) }
  }

  /// Sets what the writer hears once the bytes are written, or at once when there are none.
  #[must_use]
  pub fn with_ack(mut self, ack: WriteAck) -> Self {
    self.ack = ack;
    self
  }

  /// The bytes.
  #[must_use]
  pub const fn data(&self) -> &ByteString {
    &self.data
  }

  /// What the writer hears.
  #[must_use]
  pub const fn ack(&self) -> &WriteAck {
    &self.ack
  }
}
