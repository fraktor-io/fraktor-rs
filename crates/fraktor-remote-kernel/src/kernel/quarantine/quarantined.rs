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

//! Artery `Quarantined` control message (`ArteryTransport.scala:591-599`,
//! `InboundQuarantineCheck.scala:47-83`, `ArteryControlFormats.proto:18-21`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

/// Control message sent to notify a remote system incarnation that it has been quarantined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quarantined {
  from: UniqueAddress,
  to: UniqueAddress,
}

impl Quarantined {
  /// Creates a `Quarantined` control message from the quarantining system `from` to `to`.
  #[must_use]
  pub const fn new(from: UniqueAddress, to: UniqueAddress) -> Self {
    Self { from, to }
  }

  /// Unique address of the system that issued the quarantine notice.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// Unique address of the quarantined target system incarnation.
  #[must_use]
  pub const fn to(&self) -> &UniqueAddress {
    &self.to
  }

  /// Encodes the Protobuf payload (manifest `"a"`, `ArteryControlFormats.proto:18-21`).
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when either address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.from.encode()?);
    writer.bytes::<2>(&self.to.encode()?);
    Ok(writer.finish())
  }

  /// Decodes the Protobuf payload of a `Quarantined` control message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing or malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let message = ControlPayload::Message(message);
    Ok(Self {
      from: UniqueAddress::decode_message(&message.nested(1))?,
      to: UniqueAddress::decode_message(&message.nested(2))?,
    })
  }
}
