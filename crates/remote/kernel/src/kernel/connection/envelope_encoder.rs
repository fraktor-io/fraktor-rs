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

//! Compressed headers and bounded frame encoding (Codecs.scala:126-173).

use super::{outbound_connection::append_chunk, EncodeFailure};
use crate::kernel::envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope};
use crate::kernel::{
  compression::{AssociationCompression, OutboundCompression},
  control::ControlCodec,
  serialization::SerializerFailure,
};
use alloc::vec::Vec;
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_domain::framing::{FrameLength, FrameLimits};
use fraktor_remote_port::RemoteSerializerPort;

pub(crate) struct EnvelopeEncoder {
  pub(crate) origin_uid: u64,
  pub(crate) limit: usize,
}

impl EnvelopeEncoder {
  pub(crate) fn header<'a, M, E>(
    &self,
    envelope: &'a OutboundEnvelope<M>,
    tables: Option<&AssociationCompression>,
    serializer: u32,
    manifest: &'a str,
    metadata: Option<Vec<u8>>,
  ) -> Result<EnvelopeHeader<&'a str>, EncodeFailure<E>> {
    let limit = self.limit;
    let actor_refs = tables.map(|tables| tables.actor_refs().outbound());
    let manifests = tables.map(|tables| tables.manifests().outbound());
    let manifest = Self::reference(manifests, manifest, limit)?;
    let mut header = ControlCodec::header(serializer, manifest, self.origin_uid);
    header.metadata = metadata;
    if let Some(sender) = envelope.sender() {
      header.sender = Some(Self::reference(actor_refs, sender, limit)?);
    }
    if let Some(recipient) = envelope.recipient() {
      header.recipient = Some(Self::reference(actor_refs, recipient, limit)?);
    }
    if let Some(tables) = tables {
      header.actor_ref_table_version = tables.actor_refs().outbound().table().version().value();
      header.manifest_table_version = tables.manifests().outbound().table().version().value();
    }
    Ok(header)
  }

  pub(crate) fn write<M, S: RemoteSerializerPort<M>>(
    &self,
    header: &EnvelopeHeader<&str>,
    serializer: &S,
    message: &M,
    frame: &mut Vec<u8>,
  ) -> Result<(), EncodeFailure<S::Error>> {
    let limit = self.limit;
    ControlCodec::write_frame(header, &[], frame).map_err(EncodeFailure::Header)?;
    let header_size = frame.len() - FrameLength::WIDTH;
    let mut remaining = FrameLimits::remaining_after(Some(limit), header_size);
    if remaining.is_none() {
      return Err(EncodeFailure::Oversized);
    }
    let mut append = |bytes: &[u8]| remaining = append_chunk(frame, remaining, bytes);
    let written = SerializerFailure::catching(|| serializer.serialize(message, &mut append));
    // In Pekko the full buffer throws while the serializer still writes, so this comes first.
    let size = limit - remaining.ok_or(EncodeFailure::Oversized)?;
    written.map_err(EncodeFailure::Serializer)?;
    frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(size as u32));
    Ok(())
  }

  /// The id of `text` in `table`, or its literal when that can fit the frame.
  fn reference<'a, E>(
    table: Option<&OutboundCompression<Arc<str>>>,
    text: &'a str,
    limit: usize,
  ) -> Result<HeaderRef<&'a str>, EncodeFailure<E>> {
    let id = table.and_then(|table| table.compress(text).1);
    match id.and_then(|id| u16::try_from(id).ok()) {
      | Some(id) => Ok(HeaderRef::Compressed(id)),
      | None if text.len() > usize::from(u16::MAX) => Err(EncodeFailure::Header(EnvelopeError::InvalidLiteral)),
      | None if text.len() > limit => Err(EncodeFailure::Oversized),
      | None => Ok(HeaderRef::Literal(text)),
    }
  }
}
