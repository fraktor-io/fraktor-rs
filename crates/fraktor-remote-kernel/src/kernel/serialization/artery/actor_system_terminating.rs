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

//! `ActorSystemTerminating(from)` control message (`ArteryControlFormats.proto:27-30`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

/// Sent by an Artery node notifying peers that its actor system is terminating.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorSystemTerminating {
  from: UniqueAddress,
}

impl ActorSystemTerminating {
  /// Creates a terminating notice for `from`.
  #[must_use]
  pub const fn new(from: UniqueAddress) -> Self {
    Self { from }
  }

  /// The terminating system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// Encodes `MessageWithAddress` (manifest `"b"`).
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port.
  pub fn encode(&self) -> Result<Vec<u8>, EnvelopeError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.from.encode()?);
    Ok(writer.finish())
  }

  /// Decodes `MessageWithAddress`.
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when the address field is missing or
  /// malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let payload = ControlPayload::Message(message);
    let from = UniqueAddress::decode(payload.bytes(1)?.ok_or(EnvelopeError::InvalidControlPayload)?)?;
    Ok(Self { from })
  }
}
