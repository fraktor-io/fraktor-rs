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

//! `RemoteWatcher.ArteryHeartbeatRsp(uid)` control message (`ArteryControlFormats.proto:94-96`).

use alloc::vec::Vec;

use crate::kernel::{
  control::{ControlPayload, ProtoWriter},
  envelope::EnvelopeError,
};

/// Heartbeat response carrying the responding system's UID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArteryHeartbeatRsp {
  uid: u64,
}

impl ArteryHeartbeatRsp {
  /// Creates a heartbeat response for `uid`.
  #[must_use]
  pub const fn new(uid: u64) -> Self {
    Self { uid }
  }

  /// The responding system's UID.
  #[must_use]
  pub const fn uid(self) -> u64 {
    self.uid
  }

  /// Encodes `ArteryHeartbeatRsp` (manifest `"n"`).
  #[must_use]
  pub fn encode(self) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(self.uid);
    writer.finish()
  }

  /// Decodes `ArteryHeartbeatRsp`.
  ///
  /// # Errors
  ///
  /// Returns [`EnvelopeError::InvalidControlPayload`] when `uid` is missing or malformed.
  pub fn decode(message: &[u8]) -> Result<Self, EnvelopeError> {
    let payload = ControlPayload::Message(message);
    let uid = payload.varint(1)?.ok_or(EnvelopeError::InvalidControlPayload)?;
    Ok(Self { uid })
  }
}
