// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `FlushAck(expectedAcks)` control message (`ArteryControlFormats.proto:98-100`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter},
  envelope::EnvelopeError,
};

/// Acknowledgement of [`super::Flush`] carrying the expected acknowledgement count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushAck {
  expected_acks: i32,
}

impl FlushAck {
  /// Creates a flush acknowledgement expecting `expected_acks` responses.
  #[must_use]
  pub const fn new(expected_acks: i32) -> Self {
    Self { expected_acks }
  }

  /// The number of acknowledgements expected by the peer.
  #[must_use]
  pub const fn expected_acks(self) -> i32 {
    self.expected_acks
  }

  /// Encodes `FlushAck` (manifest `"p"`).
  #[must_use]
  pub fn encode(self) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(i64::from(self.expected_acks) as u64);
    writer.finish()
  }

  /// Decodes `FlushAck`, defaulting `expected_acks` to `1` for empty or legacy payloads.
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when the Protobuf payload is malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    if message.is_empty() {
      return Ok(Self { expected_acks: 1 });
    }
    let payload = ControlPayload::Message(message);
    let expected_acks = match payload.varint(1)? {
      | Some(raw) => raw as u32 as i32,
      | None => 1,
    };
    Ok(Self { expected_acks })
  }
}
