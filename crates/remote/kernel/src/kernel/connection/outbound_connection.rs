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

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::{
  envelope_header::{ControlManifest, FixedHeader},
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};

use crate::kernel::{
  compression::{AssociationCompression, CompressionMessage, OutboundCompression},
  control::ControlCodec,
  envelope::{EnvelopeBufferPool, EnvelopeError, HeaderRef, OutboundEnvelope},
  handshake::{HandshakeMessage, HandshakeOutlet, OutboundItem},
  instrument::{InstrumentedMessage, RemoteInstruments, RemoteMessage},
  quarantine::Quarantined,
  system_message::SystemDeliveryMessage,
};

/// The bytes in front of the metadata entries: the fixed header and the length of the entries.
const METADATA_START: usize = FixedHeader::WIDTH + 4;

/// Writes what an association pushes to one stream's connection: the connection header first,
/// then one framed envelope per handshake message or user message. A message that cannot be
/// serialized or encoded within the stream's size limit is dropped and counted. The connection
/// goes on with the next one (`Codecs.scala:175-209`).
///
/// Its instruments are called for every message of the stream (`Codecs.scala:153-162`).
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
  instruments: RemoteInstruments<M>,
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
      instruments: RemoteInstruments::none(),
    }
  }

  /// Takes the frame buffers from `buffers` instead of a pool of its own. The connections of a
  /// transport share one pool (`ArteryTransport.scala:366-372,821,887`).
  #[must_use]
  pub fn with_buffer_pool(mut self, buffers: Arc<EnvelopeBufferPool>) -> Self {
    self.buffers = buffers;
    self
  }

  /// Calls `instruments` for every message. Each connection has instruments of its own
  /// (`Codecs.scala:101`).
  #[must_use]
  pub fn with_instruments(mut self, instruments: RemoteInstruments<M>) -> Self {
    self.instruments = instruments;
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

  /// Writes `message` as the next envelope.
  pub(super) fn send_handshake(&mut self, message: &HandshakeMessage) {
    self.send_control(RemoteMessage::Handshake(message), |metadata, origin_uid, out| {
      ControlCodec::write_handshake(message, metadata, origin_uid, out)
    });
  }

  /// Writes `notice` (`Quarantined`) as the next envelope.
  pub(super) fn send_quarantined(&mut self, notice: &Quarantined) {
    self.send_control(RemoteMessage::Quarantined(notice), |metadata, origin_uid, out| {
      ControlCodec::write_quarantined(notice, metadata, origin_uid, out)
    });
  }

  /// Writes a compression-table advertisement or its acknowledgement as the next envelope.
  pub(super) fn send_compression(&mut self, message: &CompressionMessage) {
    self.send_control(RemoteMessage::Compression(message), |metadata, origin_uid, out| {
      ControlCodec::write_compression(message, metadata, origin_uid, out)
    });
  }

  /// Writes a system message or its reply as the next envelope, and returns whether it was encoded.
  pub(super) fn send_system(&mut self, envelope: &OutboundEnvelope<SystemDeliveryMessage<M>>) -> bool {
    let instrumented = InstrumentedMessage {
      recipient: envelope.recipient(),
      message: RemoteMessage::System(envelope.message()),
      sender: envelope.sender(),
    };
    self.send(&instrumented, |this, out| this.write_system_frame(envelope, &instrumented, out))
  }

  fn send_user(&mut self, envelope: &OutboundEnvelope<M>, tables: Option<&AssociationCompression>) {
    let instrumented = InstrumentedMessage {
      recipient: envelope.recipient(),
      message: RemoteMessage::User(envelope.message()),
      sender: envelope.sender(),
    };
    self.send(&instrumented, |this, out| this.write_user_frame(envelope, &instrumented, tables, out));
  }

  /// Sends a control message, which has neither a recipient nor a sender.
  fn send_control(
    &mut self,
    message: RemoteMessage<'_, M>,
    encode: impl FnOnce(Option<Vec<u8>>, u64, &mut Vec<u8>) -> Result<(), EnvelopeError>,
  ) {
    let instrumented = InstrumentedMessage { recipient: None, message, sender: None };
    self.send(&instrumented, |this, out| {
      let metadata = this.instruments.serialize(&instrumented, Self::metadata_room(this.frame_limit()));
      encode(metadata, this.origin_uid, out).ok()
    });
  }

  /// Sends the frame that `encode` writes into a pooled buffer, or counts the message as dropped. The
  /// buffer goes back in both cases (`Codecs.scala:128,177`, `ArteryTcpTransport.scala:232-233`).
  fn send(
    &mut self,
    message: &InstrumentedMessage<'_, M>,
    encode: impl FnOnce(&mut Self, &mut Vec<u8>) -> Option<()>,
  ) -> bool {
    let started = self.instruments.start_time();
    let mut buffer = self.buffers.acquire();
    let encoded = encode(self, buffer.bytes_mut()).and_then(|()| {
      let size = buffer.bytes().len() - FrameLength::WIDTH;
      FrameLimits::remaining_after(Some(self.frame_limit()), size).map(|_| size)
    });
    if let Some(size) = encoded {
      let time = self.instruments.time_since(started);
      self.instruments.message_sent(message, size, time);
      self.write(buffer.bytes());
    } else {
      self.dropped += 1;
    }
    self.buffers.release(buffer);
    encoded.is_some()
  }

  fn write(&mut self, frame: &[u8]) {
    if !self.opened {
      self.opened = true;
      self.transport.write(&self.magic.connection_header(self.stream));
    }
    self.transport.write(frame);
  }

  /// The room for the entries of the instruments in a frame of at most `limit` bytes. What follows them
  /// may then not fit any more, and the message is dropped (`EnvelopeBufferPool.scala:432-440`,
  /// `Codecs.scala:185-206`).
  fn metadata_room(limit: usize) -> usize {
    FrameLimits::remaining_after(Some(limit), METADATA_START).unwrap_or_default()
  }

  /// Writes the frame of `envelope`. Messages of Artery itself use no compression table
  /// (`Codecs.scala:131-133`).
  fn write_system_frame(
    &mut self,
    envelope: &OutboundEnvelope<SystemDeliveryMessage<M>>,
    instrumented: &InstrumentedMessage<'_, M>,
    frame: &mut Vec<u8>,
  ) -> Option<()> {
    let limit = self.frame_limit();
    let metadata = self.instruments.serialize(instrumented, Self::metadata_room(limit));
    let (manifest, payload) = envelope.message().encode(&self.serializer).ok()?;
    let mut text = [0; 1];
    let manifest = HeaderRef::Literal(&*char::from(manifest.to_byte()).encode_utf8(&mut text));
    let mut header = ControlCodec::header(ControlManifest::ARTERY_SERIALIZER, manifest, self.origin_uid);
    header.sender = envelope.sender().map(HeaderRef::Literal);
    header.recipient = envelope.recipient().map(HeaderRef::Literal);
    header.metadata = metadata;
    ControlCodec::write_frame(&header, &payload, frame).ok()
  }

  /// Writes the frame of `envelope`; its sender, recipient, and manifest are ids where `tables` hold them
  /// (`EnvelopeBufferPool.scala:361-371`).
  fn write_user_frame(
    &mut self,
    envelope: &OutboundEnvelope<M>,
    instrumented: &InstrumentedMessage<'_, M>,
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
    let metadata = self.instruments.serialize(instrumented, Self::metadata_room(limit));
    let manifest = Self::reference(manifests, &manifest, limit)?;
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
      | OutboundItem::HandshakeReq(request) => self.send_handshake(&HandshakeMessage::Request(request)),
      | OutboundItem::User(envelope) => self.send_user(&envelope, None),
    }
  }

  fn push_user(&mut self, envelope: OutboundEnvelope<M>, tables: &AssociationCompression) {
    self.send_user(&envelope, Some(tables));
  }
}
