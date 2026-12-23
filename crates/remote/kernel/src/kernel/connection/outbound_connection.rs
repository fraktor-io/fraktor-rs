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

//! The outbound side of one Artery TCP connection (`ArteryTcpTransport.scala:184-192`).

#[cfg(test)]
#[path = "outbound_connection_test.rs"]
mod tests;

use core::marker::PhantomData;

use alloc::{string::String, vec::Vec};

use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};

use crate::kernel::{
  compression::{AssociationCompression, CompressionMessage, OutboundCompression},
  control::{ControlCodec, HandshakeRsp},
  envelope::{HeaderRef, OutboundEnvelope},
  handshake::{HandshakeMessage, HandshakeOutlet, OutboundItem},
  quarantine::Quarantined,
};

/// Writes what an association pushes to one stream's connection: the connection header first,
/// then one framed envelope per handshake message or user message. A message that cannot be
/// serialized or encoded within the stream's size limit is dropped and counted. The connection
/// goes on with the next one (`Codecs.scala:175-209`).
pub struct OutboundConnection<M, T, S> {
  transport: T,
  serializer: S,
  magic: TcpMagic,
  stream: StreamId,
  limits: FrameLimits,
  origin_uid: u64,
  opened: bool,
  dropped: usize,
  messages: PhantomData<fn(M)>,
}

impl<M, T, S> OutboundConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  /// A connection of `stream` that opens with `magic` and stamps envelopes with `origin_uid`.
  #[must_use]
  pub const fn new(transport: T, serializer: S, magic: TcpMagic, stream: StreamId, origin_uid: u64) -> Self {
    Self::with_limits(transport, serializer, magic, stream, origin_uid, FrameLimits::DEFAULT)
  }

  /// A connection using the transport's configured frame limits.
  #[must_use]
  pub const fn with_limits(
    transport: T,
    serializer: S,
    magic: TcpMagic,
    stream: StreamId,
    origin_uid: u64,
    limits: FrameLimits,
  ) -> Self {
    Self { transport, serializer, magic, stream, origin_uid, limits, opened: false, dropped: 0, messages: PhantomData }
  }

  /// The transport.
  #[must_use]
  pub const fn transport(&self) -> &T {
    &self.transport
  }

  /// How many messages could not be serialized or encoded and were dropped.
  #[must_use]
  pub const fn dropped_messages(&self) -> usize {
    self.dropped
  }

  /// Writes `response` (`HandshakeRsp`) as the next envelope.
  pub(super) fn send_response(&mut self, response: HandshakeRsp) {
    let frame = ControlCodec::encode(&HandshakeMessage::Response(response), self.origin_uid).ok();
    self.send(frame);
  }

  /// Writes `notice` (`Quarantined`) as the next envelope.
  pub(super) fn send_quarantined(&mut self, notice: &Quarantined) {
    let frame = ControlCodec::encode_quarantined(notice, self.origin_uid).ok();
    self.send(frame);
  }

  /// Writes a compression-table advertisement or its acknowledgement as the next envelope.
  pub(super) fn send_compression(&mut self, message: &CompressionMessage) {
    let frame = ControlCodec::encode_compression(message, self.origin_uid).ok();
    self.send(frame);
  }

  fn send(&mut self, frame: Option<Vec<u8>>) {
    let limit = Some(self.frame_limit());
    let Some(frame) =
      frame.filter(|frame| FrameLimits::remaining_after(limit, frame.len() - FrameLength::WIDTH).is_some())
    else {
      self.dropped += 1;
      return;
    };
    if !self.opened {
      self.opened = true;
      self.transport.write(&self.magic.connection_header(self.stream));
    }
    self.transport.write(&frame);
  }

  /// The frame of `envelope`; its sender, recipient, and manifest are ids where `tables` hold them
  /// (`EnvelopeBufferPool.scala:361-371`).
  fn user_frame(&self, envelope: &OutboundEnvelope<M>, tables: Option<&AssociationCompression>) -> Option<Vec<u8>> {
    let message = envelope.message();
    let limit = self.frame_limit();
    let tables = tables.filter(|_| self.stream == StreamId::Ordinary);
    let actor_refs = tables.map(|tables| tables.actor_refs().outbound());
    let manifests = tables.map(|tables| tables.manifests().outbound());
    let manifest = Self::reference(manifests, self.serializer.manifest(message), limit)?;
    let mut header = ControlCodec::header(self.serializer.identifier(message), manifest, self.origin_uid);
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
    let mut frame = ControlCodec::frame_with(&header, &[]).ok()?;
    let header_size = frame.len() - FrameLength::WIDTH;
    let mut remaining = Some(FrameLimits::remaining_after(Some(limit), header_size)?);
    self.serializer.serialize(message, &mut |bytes| remaining = append_chunk(&mut frame, remaining, bytes)).ok()?;
    let size = limit - remaining?;
    frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(size as u32));
    Some(frame)
  }

  /// The id of `text` in `table`, or its literal; `None` when the literal cannot fit the frame.
  fn reference<'a>(
    table: Option<&OutboundCompression<String>>,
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

  fn frame_limit(&self) -> usize {
    self.limits.limit_for(self.stream).min(i32::MAX as u32) as usize
  }
}

fn append_chunk(frame: &mut Vec<u8>, remaining: Option<usize>, bytes: &[u8]) -> Option<usize> {
  let room = FrameLimits::remaining_after(remaining, bytes.len())?;
  frame.extend_from_slice(bytes);
  Some(room)
}

impl<M, T, S> HandshakeOutlet<OutboundEnvelope<M>> for OutboundConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  fn push(&mut self, item: OutboundItem<OutboundEnvelope<M>>) {
    let frame = match item {
      | OutboundItem::HandshakeReq(request) => {
        ControlCodec::encode(&HandshakeMessage::Request(request), self.origin_uid).ok()
      },
      | OutboundItem::User(envelope) => self.user_frame(&envelope, None),
    };
    self.send(frame);
  }

  fn push_user(&mut self, envelope: OutboundEnvelope<M>, tables: &AssociationCompression) {
    let frame = self.user_frame(&envelope, Some(tables));
    self.send(frame);
  }
}
