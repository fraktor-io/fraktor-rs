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

//! `HandshakeReq(from, to)` (`Handshake.scala:43`, `ArteryControlFormats.proto:33-36`).

use alloc::vec::Vec;

use fraktor_actor_kernel_domain::actor::Address;

use super::{ControlPayload, ProtoWriter, UniqueAddress};
use crate::kernel::envelope::EnvelopeError;

/// The request that opens a handshake: the sender and the address it means to reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeReq {
  from: UniqueAddress,
  to: Address,
}

impl HandshakeReq {
  /// A request from `from` to `to`.
  #[must_use]
  pub const fn new(from: UniqueAddress, to: Address) -> Self {
    Self { from, to }
  }

  /// The requesting system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// The address the requester contacted.
  #[must_use]
  pub const fn to(&self) -> &Address {
    &self.to
  }

  /// The Protobuf message (manifest `"d"`).
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when either address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.from.encode()?);
    writer.bytes::<2>(&UniqueAddress::encode_address(&self.to)?);
    Ok(writer.finish())
  }

  /// Reads the Protobuf message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let message = ControlPayload::Message(message);
    Ok(Self {
      from: UniqueAddress::decode_message(&message.nested(1))?,
      to: UniqueAddress::decode_address_message(&message.nested(2))?,
    })
  }
}
