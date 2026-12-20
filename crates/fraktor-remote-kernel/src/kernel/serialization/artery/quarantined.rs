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

//! `Quarantined(from, to)` control message (`ArteryControlFormats.proto:18-21`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

/// Notice that a remote system has quarantined the recipient incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quarantined {
  from: UniqueAddress,
  to: UniqueAddress,
}

impl Quarantined {
  /// Creates a quarantine notice from `from` to `to`.
  #[must_use]
  pub const fn new(from: UniqueAddress, to: UniqueAddress) -> Self {
    Self { from, to }
  }

  /// The system reporting the quarantine.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// The quarantined system incarnation.
  #[must_use]
  pub const fn to(&self) -> &UniqueAddress {
    &self.to
  }

  /// Encodes the Protobuf message (manifest `"a"`).
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when either address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.from.encode()?);
    writer.bytes::<2>(&self.to.encode()?);
    Ok(writer.finish())
  }

  /// Decodes the Protobuf message.
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when a required field is missing or
  /// malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let payload = ControlPayload::Message(message);
    let from = UniqueAddress::decode(payload.bytes(1)?.ok_or(EnvelopeError::InvalidControlPayload)?)?;
    let to = UniqueAddress::decode(payload.bytes(2)?.ok_or(EnvelopeError::InvalidControlPayload)?)?;
    Ok(Self { from, to })
  }
}
