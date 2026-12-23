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
//! `Handshake.scala:242-335`).

use core::mem;

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::{
  envelope_header::ControlManifest,
  framing::{FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort};

use super::{ConnectionError, ReplyRoute};
use crate::kernel::{
  compression::AssociationCompression,
  control::ControlCodec,
  envelope::{EnvelopeDecoder, EnvelopeError, HeaderRef, InboundEnvelope},
  framing::{ChunkOutcome, TcpFramingDecoder},
  handshake::{ArteryAssociation, HandshakeOutlet},
  quarantine::{InboundQuarantinedHandler, ThisActorSystemQuarantinedEvent},
};

/// Cuts frames from one inbound connection, decodes their envelopes, runs the inbound handshake
/// of the association, and hands the `Quarantined` control notices of its known peer to
/// [`InboundQuarantinedHandler`] and its user envelopes to the caller.
#[derive(Debug)]
pub struct InboundConnection<S> {
  serializer: S,
  framing: TcpFramingDecoder,
  envelopes: EnvelopeDecoder,
  quarantined_events: Vec<ThisActorSystemQuarantinedEvent>,
}

impl<S> InboundConnection<S> {
  /// Accepts the configured magics and frame limits and decodes user messages with `serializer`.
  #[must_use]
  pub fn new(accepted: &[TcpMagic], limits: FrameLimits, serializer: S) -> Self {
    Self {
      serializer,
      framing: TcpFramingDecoder::new(accepted, limits),
      envelopes: EnvelopeDecoder::new(),
      quarantined_events: Vec::new(),
    }
  }

  /// Takes all [`ThisActorSystemQuarantinedEvent`] notices published by inbound `Quarantined`
  /// control frames since the last call (`ArteryTransport.scala:591-599`).
  ///
  /// Pekko publishes each event at once: take and publish them after every [`Self::receive`].
  #[must_use]
  pub fn take_quarantined_events(&mut self) -> Vec<ThisActorSystemQuarantinedEvent> {
    mem::take(&mut self.quarantined_events)
  }

  /// Accepts the configured magics with the default Artery frame limits and decodes user messages
  /// with `serializer`.
  #[must_use]
  pub fn with_default_limits(accepted: &[TcpMagic], serializer: S) -> Self {
    Self::new(accepted, FrameLimits::DEFAULT, serializer)
  }

  /// Reads frames and replies to handshakes through `reply`. For each admitted user frame,
  /// resolves its sender, recipient, and manifest in the association's tables for the peer and passes
  /// the envelope and decoded message to `deliver` once. Literal manifests bypass the table.
  ///
  /// An unknown actor ref or manifest or a rejected payload goes to `dropped`, then reading continues
  /// with the next frame (`Codecs.scala:462-489,671-711`). A compression table the peer advertises on
  /// the control stream is installed and acknowledged through `reply`. Other Artery control messages
  /// are reserved for the control pipeline (`ArteryTcpTransport.scala:358-360`).
  ///
  /// # Errors
  ///
  /// The [`ConnectionError`] of the framing stage, which tears the connection down.
  pub fn receive<M, U, O, T, C>(
    &mut self,
    bytes: &[u8],
    association: &mut ArteryAssociation<U, O, T, C>,
    mut reply: impl ReplyRoute<O>,
    mut deliver: impl FnMut(&InboundEnvelope, M),
    mut dropped: impl FnMut(EnvelopeError),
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
      let buffer: Vec<u8> = frame.bytes.to_vec();
      if let Err(error) = self.dispatch(buffer, stream, association, &mut reply, &mut deliver) {
        dropped(error);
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

  fn dispatch<M, U, O, T, C>(
    &mut self,
    buffer: Vec<u8>,
    stream: StreamId,
    association: &mut ArteryAssociation<U, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    deliver: &mut impl FnMut(&InboundEnvelope, M),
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
    let mut quarantined_events = Vec::new();
    let handled = decoded.and_then(|envelope| {
      Self::handle(
        envelope,
        stream,
        association,
        reply,
        |event| quarantined_events.push(event),
        |user, manifest| {
          let message = user.deserialize(&self.serializer, manifest)?;
          deliver(user, message);
          Ok(())
        },
      )
    });
    self.quarantined_events.extend(quarantined_events);
    self.envelopes.finish_delivery();
    handled
  }

  fn handle<U, O, T, C>(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    association: &mut ArteryAssociation<U, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    on_quarantined: impl FnOnce(ThisActorSystemQuarantinedEvent),
    deliver: impl FnOnce(&InboundEnvelope, &str) -> Result<(), EnvelopeError>,
  ) -> Result<(), EnvelopeError>
  where
    O: HandshakeOutlet<U>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let control = stream == StreamId::Control;
    let header = envelope.header();
    let user = header.serializer != ControlManifest::ARTERY_SERIALIZER;
    if let (false, StreamId::Ordinary, HeaderRef::Literal(manifest)) = (user, stream, &header.manifest) {
      // The decoder counts before the handshake stage sees the frame (`Codecs.scala:488-503`).
      if let Some(compression) = association.admitted_compression(header.origin_uid) {
        compression.hit_manifest(manifest);
      }
    }
    match ControlCodec::decode(envelope)? {
      | Some(message) => {
        if association.receive_handshake(message, control) {
          // Handshake.scala:278-285: completeHandshake, then sendControl.
          if let Some(response) = association.complete_handshake() {
            reply.send(association.outlet_mut(), response);
          }
          association.finish_callback();
        }
      },
      | None => {
        if control {
          if let Some(quarantined) = ControlCodec::decode_quarantined(envelope)? {
            // The origin is checked after decoding and before the observer
            // (`ArteryTransport.scala:981-992`).
            if association.admit_user(envelope.header().origin_uid) {
              let handler = InboundQuarantinedHandler::new(association.local().clone());
              handler.handle_with(&quarantined, on_quarantined);
            }
            return Ok(());
          }
          if let Some(message) = ControlCodec::decode_compression(envelope)? {
            if let Some(ack) = association.receive_compression(envelope.header().origin_uid, message) {
              reply.send_compression(association.outlet_mut(), &ack);
            }
            return Ok(());
          }
        }
        if user {
          if let Some(compression) = association.admitted_compression(header.origin_uid) {
            return Self::handle_user(envelope, stream, compression, deliver);
          }
        }
      },
    }
    Ok(())
  }

  /// Resolves the ids of a user message, counts what it carries, and delivers it.
  fn handle_user(
    envelope: &mut InboundEnvelope,
    stream: StreamId,
    compression: &mut AssociationCompression,
    deliver: impl FnOnce(&InboundEnvelope, &str) -> Result<(), EnvelopeError>,
  ) -> Result<(), EnvelopeError> {
    // The control and large streams decode with `NoInboundCompressions`: they neither resolve ids nor
    // count hits (`InboundCompressions.scala:615-633`).
    let mut compression = (stream == StreamId::Ordinary).then_some(compression);
    if let Some(tables) = &mut compression {
      tables.look_up(envelope.header());
    }
    // Both tables are read before the message is dropped, as each may switch on its first use.
    let actor_refs =
      envelope.resolve_actor_refs(compression.as_deref_mut().map(|tables| tables.actor_refs_mut().inbound_mut()));
    let manifest =
      envelope.resolve_manifest(compression.as_deref_mut().map(|tables| tables.manifests_mut().inbound_mut()));
    actor_refs?;
    let manifest = manifest?;
    if let Some(compression) = compression {
      for path in [envelope.sender(), envelope.recipient()].into_iter().flatten() {
        compression.hit_actor_ref(path);
      }
      compression.hit_manifest(&manifest);
    }
    deliver(envelope, &manifest)
  }
}
