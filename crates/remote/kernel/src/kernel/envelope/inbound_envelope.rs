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

//! A decoded inbound envelope.

use alloc::{string::String, vec::Vec};

use fraktor_remote_kernel_domain::compression_table::TableVersion;
use fraktor_remote_port::RemoteSerializerPort;

use super::{EnvelopeError, EnvelopeHeader, HeaderRef};
use crate::kernel::compression::InboundCompression;

/// The header of a decoded envelope and the buffer holding its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundEnvelope {
  header: EnvelopeHeader,
  buffer: Vec<u8>,
  payload_offset: usize,
}

impl InboundEnvelope {
  pub(crate) const fn new(header: EnvelopeHeader, buffer: Vec<u8>, payload_offset: usize) -> Self {
    Self { header, buffer, payload_offset }
  }

  /// The decoded header.
  #[must_use]
  pub const fn header(&self) -> &EnvelopeHeader {
    &self.header
  }

  pub(crate) fn deserialize<M>(
    &self,
    serializer: &impl RemoteSerializerPort<M>,
    manifests: &mut InboundCompression<String>,
  ) -> Result<M, EnvelopeError> {
    let resolved;
    let manifest = match &self.header.manifest {
      | HeaderRef::Literal(text) => text,
      | HeaderRef::Compressed(index) => {
        let version = TableVersion::from_wire(self.header.manifest_table_version);
        resolved = manifests
          .decompress(self.header.origin_uid, version, *index)
          .map_err(|_| EnvelopeError::UnknownManifest)?
          .ok_or(EnvelopeError::UnknownManifest)?;
        &resolved
      },
    };
    serializer.deserialize(self.header.serializer, manifest, self.payload()).ok_or(EnvelopeError::InvalidUserPayload)
  }

  /// The serialized message.
  #[must_use]
  pub fn payload(&self) -> &[u8] {
    &self.buffer[self.payload_offset..]
  }

  /// The offset of the payload in the buffer.
  #[must_use]
  pub const fn payload_offset(&self) -> usize {
    self.payload_offset
  }

  /// The whole envelope buffer, header included.
  #[must_use]
  pub fn buffer(&self) -> &[u8] {
    &self.buffer
  }

  pub(crate) fn into_buffer(self) -> Vec<u8> {
    self.buffer
  }
}
