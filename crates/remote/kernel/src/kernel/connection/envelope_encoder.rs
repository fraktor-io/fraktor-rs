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

use super::outbound_connection::append_chunk;
use crate::kernel::envelope::{EnvelopeHeader, HeaderRef, OutboundEnvelope};
use crate::kernel::{
  compression::{AssociationCompression, OutboundCompression},
  control::ControlCodec,
};
use alloc::vec::Vec;
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits};
use fraktor_remote_port::RemoteSerializerPort;

pub(crate) struct EnvelopeEncoder {
  pub(crate) origin_uid: u64,
  pub(crate) limit: usize,
}

impl EnvelopeEncoder {
  pub(crate) fn header<'a, M>(
    &self,
    envelope: &'a OutboundEnvelope<M>,
    tables: Option<&AssociationCompression>,
    serializer: u32,
    manifest: &'a str,
    metadata: Option<Vec<u8>>,
  ) -> Option<EnvelopeHeader<&'a str>> {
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
    Some(header)
  }

  pub(crate) fn write<M>(
    &self,
    header: &EnvelopeHeader<&str>,
    serializer: &impl RemoteSerializerPort<M>,
    message: &M,
    frame: &mut Vec<u8>,
  ) -> Option<()> {
    let limit = self.limit;
    ControlCodec::write_frame(header, &[], frame).ok()?;
    let header_size = frame.len() - FrameLength::WIDTH;
    let mut remaining = Some(FrameLimits::remaining_after(Some(limit), header_size)?);
    serializer.serialize(message, &mut |bytes| remaining = append_chunk(frame, remaining, bytes)).ok()?;
    let size = limit - remaining?;
    frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(size as u32));
    Some(())
  }

  /// The id of `text` in `table`, or its literal; `None` when the literal cannot fit the frame.
  fn reference<'a>(
    table: Option<&OutboundCompression<Arc<str>>>,
    text: &'a str,
    limit: usize,
  ) -> Option<HeaderRef<&'a str>> {
    let id = table.and_then(|table| table.compress(text).1);
    match id.and_then(|id| u16::try_from(id).ok()) {
      | Some(id) => Some(HeaderRef::Compressed(id)),
      | None if text.len() > limit.min(usize::from(u16::MAX)) => None,
      | None => Some(HeaderRef::Literal(text)),
    }
  }
}
