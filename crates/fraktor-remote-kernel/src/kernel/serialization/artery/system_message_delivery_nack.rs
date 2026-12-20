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

//! `SystemMessageDelivery.Nack` (`ArteryControlFormats.proto:70-73`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

/// Negative acknowledgement requesting retransmission after `seq_no` (`manifest = "l"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemMessageDeliveryNack {
  seq_no: u64,
  from: UniqueAddress,
}

impl SystemMessageDeliveryNack {
  /// Creates a negative acknowledgement for `seq_no` from `from`.
  #[must_use]
  pub const fn new(seq_no: u64, from: UniqueAddress) -> Self {
    Self { seq_no, from }
  }

  /// The last contiguous sequence number received.
  #[must_use]
  pub const fn seq_no(&self) -> u64 {
    self.seq_no
  }

  /// The system reporting the gap.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// Encodes `SystemMessageDeliveryAck` wire format for `Nack` (manifest `"l"`).
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(self.seq_no);
    writer.bytes::<2>(&self.from.encode()?);
    Ok(writer.finish())
  }

  /// Decodes `SystemMessageDeliveryNack`.
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when a required field is missing or
  /// malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let payload = ControlPayload::Message(message);
    let seq_no = payload.varint(1)?.ok_or(EnvelopeError::InvalidControlPayload)?;
    let from = UniqueAddress::decode(payload.bytes(2)?.ok_or(EnvelopeError::InvalidControlPayload)?)?;
    Ok(Self { seq_no, from })
  }
}
