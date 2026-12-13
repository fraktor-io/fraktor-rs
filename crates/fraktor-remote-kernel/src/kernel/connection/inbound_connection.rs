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

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::{
  envelope_header::ControlManifest,
  framing::{FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort};

use super::{ConnectionError, ReplyRoute};
use crate::kernel::{
  control::ControlCodec,
  envelope::{EnvelopeDecoder, EnvelopeError, InboundEnvelope},
  framing::{ChunkOutcome, TcpFramingDecoder},
  handshake::{ArteryAssociation, HandshakeOutlet},
};

/// Cuts frames from one inbound connection, decodes their envelopes, runs the inbound handshake
/// of the association, and delivers the user envelopes of its known peer.
#[derive(Debug)]
pub struct InboundConnection {
  framing: TcpFramingDecoder,
  envelopes: EnvelopeDecoder,
}

impl InboundConnection {
  /// A connection that accepts the `accepted` magics and the frame `limits`.
  #[must_use]
  pub fn new(accepted: &[TcpMagic], limits: FrameLimits) -> Self {
    Self { framing: TcpFramingDecoder::new(accepted, limits), envelopes: EnvelopeDecoder::new() }
  }

  /// Reads `bytes`. A handshake completes the association at once, and the reply to a request
  /// goes out on the control stream through `reply`; a user envelope from its known peer goes to
  /// `deliver`, others are dropped (`isKnownOrigin`). Other Artery control messages are reserved for
  /// the control pipeline (`ArteryTcpTransport.scala:358-360`, `ArteryTransport.scala:909-912`).
  /// A frame whose envelope or control message does not decode goes to `dropped`, and the next
  /// frame is read: the `Decoder`
  /// stage drops it with a warning (`Codecs.scala:420-425,560-564`) and the `Deserializer` with an
  /// error (`Codecs.scala:671-711`).
  ///
  /// # Errors
  ///
  /// The [`ConnectionError`] of the framing stage, which tears the connection down.
  pub fn receive<M, O, T, C>(
    &mut self,
    bytes: &[u8],
    association: &mut ArteryAssociation<M, O, T, C>,
    mut reply: impl ReplyRoute<O>,
    mut deliver: impl FnMut(&InboundEnvelope),
    mut dropped: impl FnMut(EnvelopeError),
  ) -> Result<(), ConnectionError>
  where
    O: HandshakeOutlet<M>,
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
      let control = frame.stream == StreamId::Control;
      let buffer: Vec<u8> = frame.bytes.to_vec();
      if let Err(error) = self.dispatch(buffer, control, association, &mut reply, &mut deliver) {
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

  fn dispatch<M, O, T, C>(
    &mut self,
    buffer: Vec<u8>,
    control: bool,
    association: &mut ArteryAssociation<M, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    deliver: &mut impl FnMut(&InboundEnvelope),
  ) -> Result<(), EnvelopeError>
  where
    O: HandshakeOutlet<M>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
    let decoded = match self.envelopes.acquire(buffer) {
      | Ok(()) => self.envelopes.decode(),
      | Err(_) => Err(EnvelopeError::NothingToDecode),
    };
    let handled = decoded.and_then(|envelope| Self::handle(envelope, control, association, reply, deliver));
    self.envelopes.finish_delivery();
    handled
  }

  fn handle<M, O, T, C>(
    envelope: &InboundEnvelope,
    control: bool,
    association: &mut ArteryAssociation<M, O, T, C>,
    reply: &mut impl ReplyRoute<O>,
    deliver: &mut impl FnMut(&InboundEnvelope),
  ) -> Result<(), EnvelopeError>
  where
    O: HandshakeOutlet<M>,
    T: RemoteTimerPort,
    C: RemoteClockPort,
  {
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
      | None if envelope.header().serializer != ControlManifest::ARTERY_SERIALIZER => {
        if association.admit_user(envelope.header().origin_uid) {
          deliver(envelope);
        }
      },
      | None => {},
    }
    Ok(())
  }
}
