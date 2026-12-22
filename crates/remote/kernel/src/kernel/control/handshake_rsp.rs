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

//! `HandshakeRsp(from)` (`Handshake.scala:45`, `ArteryControlFormats.proto:29-31`).

use alloc::vec::Vec;

use super::{ControlPayload, ProtoWriter, UniqueAddress};
use crate::kernel::envelope::EnvelopeError;

/// The reply that completes a handshake: the responding system.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeRsp {
  from: UniqueAddress,
}

impl HandshakeRsp {
  /// A reply from `from`.
  #[must_use]
  pub const fn new(from: UniqueAddress) -> Self {
    Self { from }
  }

  /// The responding system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// The Protobuf message (`MessageWithAddress`, manifest `"e"`).
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.from.encode()?);
    Ok(writer.finish())
  }

  /// Reads the Protobuf message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let message = ControlPayload::Message(message);
    Ok(Self { from: UniqueAddress::decode_message(&message.nested(1))? })
  }
}
