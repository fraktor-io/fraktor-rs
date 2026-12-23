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

use alloc::{borrow::Cow, string::String, vec::Vec};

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

  /// The path of the sender; `None` when the message has none. A delivered envelope holds the path
  /// even when the frame carried its id.
  #[must_use]
  pub fn sender(&self) -> Option<&str> {
    Self::path(self.header.sender.as_ref())
  }

  /// The path of the recipient, as [`Self::sender`].
  #[must_use]
  pub fn recipient(&self) -> Option<&str> {
    Self::path(self.header.recipient.as_ref())
  }

  fn path(reference: Option<&HeaderRef>) -> Option<&str> {
    match reference {
      | Some(HeaderRef::Literal(path)) => Some(path),
      | _ => None,
    }
  }

  /// Replaces the ids of the recipient and the sender by their paths in the peer's table. A message
  /// with an id that the table cannot resolve, or whose origin or stream has no table, is
  /// dropped (`Codecs.scala:462-471`).
  pub(crate) fn resolve_actor_refs(
    &mut self,
    mut refs: Option<&mut InboundCompression<String>>,
  ) -> Result<(), EnvelopeError> {
    let version = TableVersion::from_wire(self.header.actor_ref_table_version);
    for reference in [&mut self.header.recipient, &mut self.header.sender].into_iter().flatten() {
      if let HeaderRef::Compressed(index) = reference {
        let path =
          refs.as_deref_mut().and_then(|refs| refs.decompress(self.header.origin_uid, version, *index).ok().flatten());
        *reference = HeaderRef::Literal(path.ok_or(EnvelopeError::UnknownActorRef)?);
      }
    }
    Ok(())
  }

  /// The class manifest, read from the peer's table when the frame carries its id. The id of an
  /// origin or a stream without tables is unknown.
  pub(crate) fn resolve_manifest(
    &self,
    manifests: Option<&mut InboundCompression<String>>,
  ) -> Result<Cow<'_, str>, EnvelopeError> {
    match &self.header.manifest {
      | HeaderRef::Literal(text) => Ok(Cow::Borrowed(text)),
      | HeaderRef::Compressed(index) => {
        let version = TableVersion::from_wire(self.header.manifest_table_version);
        let resolved =
          manifests.and_then(|manifests| manifests.decompress(self.header.origin_uid, version, *index).ok().flatten());
        resolved.map(Cow::Owned).ok_or(EnvelopeError::UnknownManifest)
      },
    }
  }

  pub(crate) fn deserialize<M>(
    &self,
    serializer: &impl RemoteSerializerPort<M>,
    manifest: &str,
  ) -> Result<M, EnvelopeError> {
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
