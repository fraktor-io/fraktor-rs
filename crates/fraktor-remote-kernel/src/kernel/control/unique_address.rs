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

//! An address with the UID of the system behind it (`UniqueAddress.scala`).

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel_domain::actor::Address;

use super::{ControlPayload, ProtoWriter};
use crate::kernel::envelope::EnvelopeError;

/// The address of a remote system and its incarnation UID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueAddress {
  address: Address,
  uid: u64,
}

impl UniqueAddress {
  /// The system at `address` with incarnation `uid`.
  #[must_use]
  pub const fn new(address: Address, uid: u64) -> Self {
    Self { address, uid }
  }

  /// The address.
  #[must_use]
  pub const fn address(&self) -> &Address {
    &self.address
  }

  /// The UID.
  #[must_use]
  pub const fn uid(&self) -> u64 {
    self.uid
  }

  /// The `UniqueAddress` message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&Self::encode_address(&self.address)?);
    writer.varint::<2>(self.uid);
    Ok(writer.finish())
  }

  /// Reads a `UniqueAddress` message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    Self::decode_message(&ControlPayload::Message(message))
  }

  /// The `Address` message of `address`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port.
  pub fn encode_address(address: &Address) -> Result<Vec<u8>, EnvelopeError> {
    let (host, port) = address.host().zip(address.port()).ok_or(EnvelopeError::InvalidControlPayload)?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(address.protocol().as_bytes());
    writer.bytes::<2>(address.system().as_bytes());
    writer.bytes::<3>(host.as_bytes());
    writer.varint::<4>(u64::from(port));
    Ok(writer.finish())
  }

  /// Reads an `Address` message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing or not UTF-8.
  pub fn decode_address(message: &[u8]) -> Result<Address, EnvelopeError> {
    Self::decode_address_message(&ControlPayload::Message(message))
  }

  pub(super) fn decode_message(message: &ControlPayload<'_>) -> Result<Self, EnvelopeError> {
    let uid = message.varint(2)?.ok_or(EnvelopeError::InvalidControlPayload)?;
    Ok(Self { address: Self::decode_address_message(&message.nested(1))?, uid })
  }

  pub(super) fn decode_address_message(message: &ControlPayload<'_>) -> Result<Address, EnvelopeError> {
    // The generated protobuf code reads the strings with toStringUtf8, which replaces malformed
    // UTF-8 with U+FFFD instead of rejecting the message.
    let text = |number| -> Result<String, EnvelopeError> {
      let bytes = message.bytes(number)?.ok_or(EnvelopeError::InvalidControlPayload)?;
      Ok(String::from_utf8_lossy(bytes).into_owned())
    };
    let port = message.varint(4)?.ok_or(EnvelopeError::InvalidControlPayload)?;
    let port = u16::try_from(port).map_err(|_| EnvelopeError::InvalidControlPayload)?;
    Ok(Address::with_host_port(&text(1)?, &text(2)?, &text(3)?, port))
  }
}
