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

//! The inbound side of one Artery TCP connection (`ArteryTcpTransport.scala:329-360`,
//! `ArteryTransport.scala:961-969,981-992`, `Handshake.scala:242-335`).

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::{
  envelope_header::{ControlManifest, FixedHeader},
  framing::{FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort};

use super::{decoded_message::DecodedMessage, ConnectionError, InboundEvent, InboundMessage, ReplyRoute};
use crate::kernel::{
  compression::{InboundSampling, TableKind},
  control::ControlCodec,
  envelope::{EnvelopeDecoder, EnvelopeError, HeaderRef, InboundEnvelope},
  framing::{ChunkOutcome, TcpFramingDecoder},
  handshake::{ArteryAssociation, HandshakeOutlet},
  instrument::{InstrumentedMessage, MetadataEntries, RemoteInstruments},
  quarantine::InboundQuarantinedHandler,
  system_message::SystemDeliveryMessage,
};

/// Where the metadata entries start: behind the fixed header and the length of the entries.
const METADATA_START: usize = FixedHeader::WIDTH + 4;

/// Cuts frames from one inbound connection, decodes them, runs the inbound handshake of the
/// association, and checks the origin of every other message before it is handled or delivered.
///
/// Its instruments are called for every decoded message, also when its origin is then refused
/// (`Codecs.scala:675-692`, `ArteryTransport.scala:961-969`).
pub struct InboundConnection<M, S> {
  serializer: S,
  instruments: RemoteInstruments<M>,
  framing: TcpFramingDecoder,
  envelopes: EnvelopeDecoder,
}

impl<M, S> InboundConnection<M, S> {
  /// Accepts the configured magics and frame limits and decodes user messages with `serializer`.
  #[must_use]
  pub fn new(accepted: &[TcpMagic], limits: FrameLimits, serializer: S) -> Self {
    Self {
      serializer,
      instruments: RemoteInstruments::none(),
      framing: TcpFramingDecoder::new(accepted, limits),
      envelopes: EnvelopeDecoder::new(),
    }
  }

  /// Accepts the configured magics with the default Artery frame limits and decodes user messages
  /// with `serializer`.
  #[must_use]
  pub fn with_default_limits(accepted: &[TcpMagic], serializer: S) -> Self {
    Self::new(accepted, FrameLimits::DEFAULT, serializer)
  }

  /// Calls `instruments` for every decoded message. Each connection has instruments of its own
  /// (`Codecs.scala:639`).
  #[must_use]
  pub fn with_instruments(mut self, instruments: RemoteInstruments<M>) -> Self {
    self.instruments = instruments;
    self
  }

  /// Reads frames and replies to handshakes through `reply`. For each user frame, resolves its
  /// sender, recipient, and manifest in the association's tables for the peer and decodes the
  /// message. Literal paths and manifests bypass the tables. Ids of any other origin are unknown, and
  /// so are ids on the control and large streams, which have no tables
  /// (`ArteryTcpTransport.scala:398`, `ArteryTransport.scala:977-979`).
  ///
  /// `sampling` is the one that all inbound connections of this system share: every frame of an
  /// ordinary-message connection counts, whoever sent it (`Codecs.scala:421-422`).
  ///
  /// Messages take the order of Pekko's stages (`ArteryTransport.scala:961-969,981-992`): decoding, the
  /// handshake, the checks of the origin, and then the control messages or the delivery. The
  /// serializer therefore also reads payloads of origins that are not admitted. `events` gets, at once
  /// and in the order of the frames:
  ///
  /// - [`InboundEvent::Dropped`] for an unknown actor ref or manifest or a rejected payload, whatever
  ///   its origin (`Codecs.scala:430-487,671-711`). Reading continues with the next frame.
  /// - [`InboundEvent::Refused`] for every other message, except those of the handshake, whose origin
  ///   is unknown or quarantined.
  /// - [`InboundEvent::Delivered`] for a user message.
  /// - [`InboundEvent::System`] for a system message or the reply to one.
  /// - [`InboundEvent::ThisActorSystemQuarantined`] for a `Quarantined` that names this system.
  ///
  /// A compression table that the peer advertises is installed and acknowledged through `reply`.
  /// `Quarantined`, compression and system messages have an effect on the control stream only, where Pekko
  /// attaches their observers and the `SystemMessageAcker` (`ArteryTransport.scala:981-992`).
  ///
  /// # Errors
  ///
  /// The [`ConnectionError`] of the framing stage, which tears the connection down.
  pub fn receive<U, O, T, C>(
    &mut self,
    bytes: &[u8],
    association: &mut ArteryAssociation<U, O, T, C>,
    sampling: &mut InboundSampling<T, C>,
    mut reply: impl ReplyRoute<O>,
    mut events: impl FnMut(InboundEvent<'_, M>),
  ) -> Result<(), ConnectionError>
  where
    S: RemoteSerializerPort<M>,
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let mut pending: &[u8] = bytes;
    loop {
      if self.framing.offer(pending).map_err(ConnectionError::Framing)? == ChunkOutcome::Accepted {
        pending = &[];
      }
      let Some(frame) = self.framing.poll_frame().map_err(ConnectionError::Framing)? else {
        return Ok(());
      };
      let stream = frame.stream;
      let buffer = self.framing.lend_body();
      let sampled = stream == StreamId::Ordinary && sampling.count_frame(association.compression_settings().enabled());
      let handled = self.dispatch(buffer, stream, sampled, association, &mut reply, &mut events);
      if let Some(buffer) = self.envelopes.finish_delivery() {
        self.framing.return_body(buffer);
      }
      if let Err(error) = handled {
        events(InboundEvent::Dropped(error));
      }
      self.framing.consume_frame().map_err(ConnectionError::Framing)?;
    }
  }

  /// Ends input after the caller has passed all received bytes to [`Self::receive`].
  ///
  /// # Errors
  /// [`ConnectionError::Framing`] if the connection ended inside a frame or its header.
  pub fn end_of_input(&mut self) -> Result<(), ConnectionError> {
    self.framing.end_of_input().map_err(ConnectionError::Framing)
  }

  /// Decodes and handles one frame. The caller then ends the delivery, which gives the buffer back.
  fn dispatch<U, O, T, C>(
    &mut self,
    buffer: Vec<u8>,
    stream: StreamId,
    sampled: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    events: &mut impl FnMut(InboundEvent<'_, M>),
  ) -> Result<(), EnvelopeError>
  where
    S: RemoteSerializerPort<M>,
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    self.envelopes.acquire(buffer).map_err(|_| EnvelopeError::NothingToDecode)?;
    let envelope = self.envelopes.decode()?;
    let (started, message) = Self::decode(envelope, stream, sampled, association, &self.serializer, &self.instruments)?;
    if !self.instruments.is_empty() {
      Self::call_instruments(&mut self.instruments, envelope, &message, started);
    }
    match message {
      | DecodedMessage::Handshake(message) => {
        if association.receive_handshake(message, stream == StreamId::Control) {
          // Handshake.scala:278-285: completeHandshake, then sendControl.
          if let Some(response) = association.complete_handshake() {
            reply.send(association.outlet_mut(), response);
          }
          association.finish_callback();
        }
      },
      | DecodedMessage::Checked(message) => {
        Self::check_origin(envelope, message, stream == StreamId::Control, association, reply, events);
      },
    }
    Ok(())
  }

  /// Decodes the message of `envelope`. Returns when the instruments let the time of deserialization start,
  /// which is after the header is resolved (`Codecs.scala:676`).
  fn decode<U, O, T, C>(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    sampled: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    serializer: &S,
    instruments: &RemoteInstruments<M>,
  ) -> Result<(u64, DecodedMessage<M>), EnvelopeError>
  where
    S: RemoteSerializerPort<M>,
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let header = envelope.header();
    if header.serializer != ControlManifest::ARTERY_SERIALIZER {
      let (started, message) = Self::decode_user(envelope, stream, sampled, association, serializer, instruments)?;
      return Ok((started, DecodedMessage::Checked(InboundMessage::User(message))));
    }
    if let (true, HeaderRef::Literal(manifest)) = (sampled, &header.manifest) {
      // The decoder counts before the handshake stage sees the frame (`Codecs.scala:488-503`).
      if let Some(compression) = association.admitted_compression(header.origin_uid) {
        compression.hit_manifest(manifest);
      }
    }
    let started = instruments.start_time();
    let message = if let Some(message) = ControlCodec::decode(envelope)? {
      DecodedMessage::Handshake(message)
    } else if let Some(quarantined) = ControlCodec::decode_quarantined(envelope)? {
      DecodedMessage::Checked(InboundMessage::Quarantined(quarantined))
    } else if let Some(message) = ControlCodec::decode_compression(envelope, association.compression_limits())? {
      DecodedMessage::Checked(InboundMessage::Compression(message))
    } else if let Some(message) = SystemDeliveryMessage::decode(envelope, serializer)? {
      DecodedMessage::Checked(InboundMessage::System(message))
    } else {
      return Err(EnvelopeError::InvalidControlPayload);
    };
    Ok((started, message))
  }

  /// Hands the decoded `message` to the instruments, whatever becomes of it later
  /// (`Codecs.scala:687-691`).
  fn call_instruments(
    instruments: &mut RemoteInstruments<M>,
    envelope: &InboundEnvelope,
    message: &DecodedMessage<M>,
    started: u64,
  ) {
    let message = InstrumentedMessage {
      recipient: envelope.recipient(),
      message: message.instrumented(),
      sender: envelope.sender(),
    };
    let frame = envelope.buffer();
    if let Some(metadata) = &envelope.header().metadata {
      let received = frame.get(METADATA_START..).unwrap_or_default();
      instruments.deserialize(&message, MetadataEntries::new(received, metadata.len()));
    }
    let time = instruments.time_since(started);
    instruments.message_received(&message, frame.len(), time);
  }

  /// Refuses `message` when its origin is not admitted, and handles or delivers it otherwise.
  fn check_origin<U, O, T, C>(
    envelope: &InboundEnvelope,
    message: InboundMessage<M>,
    control: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    events: &mut impl FnMut(InboundEvent<'_, M>),
  ) where
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let origin_uid = envelope.header().origin_uid;
    if let Some(origin) = association.state().refusal(origin_uid) {
      events(InboundEvent::Refused { envelope, message, origin });
      return;
    }
    match message {
      | InboundMessage::User(message) => events(InboundEvent::Delivered { envelope, message }),
      | InboundMessage::Quarantined(notice) if control => {
        let handler = InboundQuarantinedHandler::new(association.local().clone());
        handler.handle_with(&notice, |event| events(InboundEvent::ThisActorSystemQuarantined(event)));
      },
      | InboundMessage::Compression(message) if control => {
        if let Some(ack) = association.receive_compression(origin_uid, message) {
          reply.send_compression(association.outlet_mut(), &ack);
        }
      },
      | InboundMessage::System(message) if control => events(InboundEvent::System { envelope, message }),
      | InboundMessage::Quarantined(_) | InboundMessage::Compression(_) | InboundMessage::System(_) => {},
    }
  }

  /// Resolves the ids of a user message, counts what it carries, and decodes it.
  fn decode_user<U, O, T, C>(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    sampled: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    serializer: &S,
    instruments: &RemoteInstruments<M>,
  ) -> Result<(u64, M), EnvelopeError>
  where
    S: RemoteSerializerPort<M>,
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let header = envelope.header();
    let origin_uid = header.origin_uid;
    // The control and large streams decode with `NoInboundCompressions`: they neither resolve ids nor
    // count hits (`InboundCompressions.scala:615-633`).
    let mut compression = match stream {
      | StreamId::Ordinary => {
        let is_id = |reference: &HeaderRef| matches!(reference, HeaderRef::Compressed(_));
        if [&header.recipient, &header.sender].into_iter().flatten().any(is_id) {
          association.look_up(origin_uid, TableKind::ActorRef);
        }
        if is_id(&header.manifest) {
          association.look_up(origin_uid, TableKind::Manifest);
        }
        association.admitted_compression(origin_uid)
      },
      | StreamId::Control | StreamId::Large => None,
    };
    // Both tables are read before the message is dropped, as each may switch on its first use.
    let actor_refs =
      envelope.resolve_actor_refs(compression.as_deref_mut().map(|tables| tables.actor_refs_mut().inbound_mut()));
    let manifest =
      envelope.resolve_manifest(compression.as_deref_mut().map(|tables| tables.manifests_mut().inbound_mut()));
    actor_refs?;
    let manifest = manifest?;
    if let Some(compression) = compression.filter(|_| sampled) {
      for path in [envelope.sender(), envelope.recipient()].into_iter().flatten() {
        compression.hit_actor_ref(path);
      }
      compression.hit_manifest(&manifest);
    }
    let started = instruments.start_time();
    Ok((started, envelope.deserialize(serializer, &manifest)?))
  }
}
