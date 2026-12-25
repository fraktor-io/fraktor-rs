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

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};

use crate::kernel::{
  compression::{AssociationCompression, CompressionMessage, OutboundCompression},
  control::{ControlCodec, HandshakeRsp},
  envelope::{EnvelopeBufferPool, HeaderRef, OutboundEnvelope},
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
  buffers: Arc<EnvelopeBufferPool>,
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
  pub fn new(transport: T, serializer: S, magic: TcpMagic, stream: StreamId, origin_uid: u64) -> Self {
    Self::with_limits(transport, serializer, magic, stream, origin_uid, FrameLimits::DEFAULT)
  }

  /// A connection using the transport's configured frame limits.
  #[must_use]
  pub fn with_limits(
    transport: T,
    serializer: S,
    magic: TcpMagic,
    stream: StreamId,
    origin_uid: u64,
    limits: FrameLimits,
  ) -> Self {
    let buffers = Arc::new(EnvelopeBufferPool::for_stream(stream, limits));
    Self {
      transport,
      serializer,
      magic,
      stream,
      limits,
      buffers,
      origin_uid,
      opened: false,
      dropped: 0,
      messages: PhantomData,
    }
  }

  /// Takes the frame buffers from `buffers` instead of a pool of its own. The connections of a
  /// transport share one pool (`ArteryTransport.scala:366-372,821,887`).
  #[must_use]
  pub fn with_buffer_pool(mut self, buffers: Arc<EnvelopeBufferPool>) -> Self {
    self.buffers = buffers;
    self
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
    let message = HandshakeMessage::Response(response);
    self.send(|this, out| ControlCodec::write_handshake(&message, this.origin_uid, out).ok());
  }

  /// Writes `notice` (`Quarantined`) as the next envelope.
  pub(super) fn send_quarantined(&mut self, notice: &Quarantined) {
    self.send(|this, out| ControlCodec::write_quarantined(notice, this.origin_uid, out).ok());
  }

  /// Writes a compression-table advertisement or its acknowledgement as the next envelope.
  pub(super) fn send_compression(&mut self, message: &CompressionMessage) {
    self.send(|this, out| ControlCodec::write_compression(message, this.origin_uid, out).ok());
  }

  /// Sends the frame that `encode` writes into a pooled buffer, or counts the message as dropped. The
  /// buffer goes back in both cases (`Codecs.scala:128,177`, `ArteryTcpTransport.scala:232-233`).
  fn send(&mut self, encode: impl FnOnce(&Self, &mut Vec<u8>) -> Option<()>) {
    let mut buffer = self.buffers.acquire();
    let encoded = encode(self, buffer.bytes_mut());
    self.write(encoded.map(|()| buffer.bytes()));
    self.buffers.release(buffer);
  }

  fn write(&mut self, frame: Option<&[u8]>) {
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
    self.transport.write(frame);
  }

  /// Writes the frame of `envelope`; its sender, recipient, and manifest are ids where `tables` hold them
  /// (`EnvelopeBufferPool.scala:361-371`).
  fn write_user_frame(
    &self,
    envelope: &OutboundEnvelope<M>,
    tables: Option<&AssociationCompression>,
    frame: &mut Vec<u8>,
  ) -> Option<()> {
    let message = envelope.message();
    let limit = self.frame_limit();
    let tables = tables.filter(|_| self.stream == StreamId::Ordinary);
    let actor_refs = tables.map(|tables| tables.actor_refs().outbound());
    let manifests = tables.map(|tables| tables.manifests().outbound());
    let serializer = self.serializer.identifier(message).ok()?;
    let manifest = self.serializer.manifest(message).ok()?;
    let manifest = Self::reference(manifests, &manifest, limit)?;
    let mut header = ControlCodec::header(serializer, manifest, self.origin_uid);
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
    ControlCodec::write_frame(&header, &[], frame).ok()?;
    let header_size = frame.len() - FrameLength::WIDTH;
    let mut remaining = Some(FrameLimits::remaining_after(Some(limit), header_size)?);
    self.serializer.serialize(message, &mut |bytes| remaining = append_chunk(frame, remaining, bytes)).ok()?;
    let size = limit - remaining?;
    frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(size as u32));
    Some(())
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
    match item {
      | OutboundItem::HandshakeReq(request) => {
        let message = HandshakeMessage::Request(request);
        self.send(|this, out| ControlCodec::write_handshake(&message, this.origin_uid, out).ok());
      },
      | OutboundItem::User(envelope) => self.send(|this, out| this.write_user_frame(&envelope, None, out)),
    }
  }

  fn push_user(&mut self, envelope: OutboundEnvelope<M>, tables: &AssociationCompression) {
    self.send(|this, out| this.write_user_frame(&envelope, Some(tables), out));
  }
}
