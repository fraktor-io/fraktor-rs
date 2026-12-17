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

//! Deterministic in-memory byte transport implementing [`RemoteTransportPort`].

use std::mem::take;

use fraktor_remote_port::RemoteTransportPort;

/// Deterministic in-memory transport recording written chunks and dropping writes once closed.
#[derive(Debug, Clone, Default)]
pub struct FakeTransport {
  chunks: Vec<Vec<u8>>,
  bytes: Vec<u8>,
  closed: bool,
}

impl FakeTransport {
  /// Constructs an open `FakeTransport` with empty buffers.
  #[must_use]
  pub const fn new() -> Self {
    Self { chunks: Vec::new(), bytes: Vec::new(), closed: false }
  }

  /// Returns `true` if [`RemoteTransportPort::close`] has been called.
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }

  /// Returns all bytes written while the transport was open, in order.
  #[must_use]
  pub fn written_bytes(&self) -> &[u8] {
    &self.bytes
  }

  /// Returns the individual write chunks recorded while the transport was open.
  #[must_use]
  pub fn written_chunks(&self) -> &[Vec<u8>] {
    &self.chunks
  }

  /// Drains and returns all buffered written bytes, clearing the chunk history as well.
  pub fn take_written_bytes(&mut self) -> Vec<u8> {
    self.chunks.clear();
    take(&mut self.bytes)
  }
}

impl RemoteTransportPort for FakeTransport {
  fn write(&mut self, bytes: &[u8]) {
    if self.closed {
      return;
    }
    self.chunks.push(bytes.to_vec());
    self.bytes.extend_from_slice(bytes);
  }

  fn close(&mut self) {
    self.closed = true;
  }
}
