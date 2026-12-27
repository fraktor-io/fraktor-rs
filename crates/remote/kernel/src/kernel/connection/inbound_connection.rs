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
  envelope_header::ControlManifest,
  framing::{FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort};

use super::{ConnectionError, InboundEvent, InboundMessage, ReplyRoute};
use crate::kernel::{
  compression::{InboundSampling, TableKind},
  control::ControlCodec,
  envelope::{EnvelopeDecoder, EnvelopeError, HeaderRef, InboundEnvelope},
  framing::{ChunkOutcome, TcpFramingDecoder},
  handshake::{ArteryAssociation, HandshakeOutlet},
  quarantine::InboundQuarantinedHandler,
};

/// Cuts frames from one inbound connection, decodes them, runs the inbound handshake of the
/// association, and checks the origin of every other message before it is handled or delivered.
#[derive(Debug)]
pub struct InboundConnection<S> {
  serializer: S,
  framing: TcpFramingDecoder,
  envelopes: EnvelopeDecoder,
}

impl<S> InboundConnection<S> {
  /// Accepts the configured magics and frame limits and decodes user messages with `serializer`.
  #[must_use]
  pub fn new(accepted: &[TcpMagic], limits: FrameLimits, serializer: S) -> Self {
    Self { serializer, framing: TcpFramingDecoder::new(accepted, limits), envelopes: EnvelopeDecoder::new() }
  }

  /// Accepts the configured magics with the default Artery frame limits and decodes user messages
  /// with `serializer`.
  #[must_use]
  pub fn with_default_limits(accepted: &[TcpMagic], serializer: S) -> Self {
    Self::new(accepted, FrameLimits::DEFAULT, serializer)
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
  /// - [`InboundEvent::ThisActorSystemQuarantined`] for a `Quarantined` that names this system.
  ///
  /// A compression table that the peer advertises is installed and acknowledged through `reply`.
  /// `Quarantined` and compression messages have an effect on the control stream only, where Pekko
  /// attaches their observer (`ArteryTransport.scala:981-992`).
  ///
  /// # Errors
  ///
  /// The [`ConnectionError`] of the framing stage, which tears the connection down.
  pub fn receive<M, U, O, T, C>(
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
  fn dispatch<M, U, O, T, C>(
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
    let decoded = match self.envelopes.acquire(buffer) {
      | Ok(()) => self.envelopes.decode(),
      | Err(_) => Err(EnvelopeError::NothingToDecode),
    };
    decoded.and_then(|envelope| {
      let serializer = &self.serializer;
      Self::handle(envelope, stream, sampled, association, reply, events, |user, manifest| {
        user.deserialize(serializer, manifest)
      })
    })
  }

  fn handle<M, U, O, T, C>(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    sampled: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    events: &mut impl FnMut(InboundEvent<'_, M>),
    deserialize: impl FnOnce(&InboundEnvelope, &str) -> Result<M, EnvelopeError>,
  ) -> Result<(), EnvelopeError>
  where
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let control = stream == StreamId::Control;
    let header = envelope.header();
    let origin_uid = header.origin_uid;
    let user = header.serializer != ControlManifest::ARTERY_SERIALIZER;
    if let (false, true, HeaderRef::Literal(manifest)) = (user, sampled, &header.manifest) {
      // The decoder counts before the handshake stage sees the frame (`Codecs.scala:488-503`).
      if let Some(compression) = association.admitted_compression(origin_uid) {
        compression.hit_manifest(manifest);
      }
    }
    let message = if user {
      InboundMessage::User(Self::decode_user(envelope, stream, sampled, association, deserialize)?)
    } else if let Some(message) = ControlCodec::decode(envelope)? {
      if association.receive_handshake(message, control) {
        // Handshake.scala:278-285: completeHandshake, then sendControl.
        if let Some(response) = association.complete_handshake() {
          reply.send(association.outlet_mut(), response);
        }
        association.finish_callback();
      }
      return Ok(());
    } else if let Some(quarantined) = ControlCodec::decode_quarantined(envelope)? {
      InboundMessage::Quarantined(quarantined)
    } else if let Some(message) = ControlCodec::decode_compression(envelope, association.compression_limits())? {
      InboundMessage::Compression(message)
    } else {
      return Ok(());
    };
    if let Some(origin) = association.state().refusal(origin_uid) {
      events(InboundEvent::Refused { envelope, message, origin });
      return Ok(());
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
      | InboundMessage::Quarantined(_) | InboundMessage::Compression(_) => {},
    }
    Ok(())
  }

  /// Resolves the ids of a user message, counts what it carries, and decodes it.
  fn decode_user<M, U, O, T, C>(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    sampled: bool,
    association: &mut ArteryAssociation<U, O, T, C>,
    deserialize: impl FnOnce(&InboundEnvelope, &str) -> Result<M, EnvelopeError>,
  ) -> Result<M, EnvelopeError>
  where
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
    deserialize(envelope, &manifest)
  }
}
