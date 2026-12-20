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

//! `SystemMessageDelivery.Ack` (`ArteryControlFormats.proto:70-73`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

/// Cumulative acknowledgement of system messages up to `seq_no` (`manifest = "k"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemMessageDeliveryAck {
  seq_no: u64,
  from: UniqueAddress,
}

impl SystemMessageDeliveryAck {
  /// Creates a cumulative acknowledgement for `seq_no` from `from`.
  #[must_use]
  pub const fn new(seq_no: u64, from: UniqueAddress) -> Self {
    Self { seq_no, from }
  }

  /// The acknowledged sequence number.
  #[must_use]
  pub const fn seq_no(&self) -> u64 {
    self.seq_no
  }

  /// The acknowledging system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// Encodes `SystemMessageDeliveryAck` (manifest `"k"`).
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

  /// Decodes `SystemMessageDeliveryAck`.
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
