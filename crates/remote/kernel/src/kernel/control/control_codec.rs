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

//! Handshake messages in framed Artery envelopes on the control stream
//! (`ArteryMessageSerializer.scala:34-51`, `EnvelopeBufferPool.scala:421-461`, `TcpFraming.scala:61-70`).

use alloc::{string::String, vec::Vec};

use fraktor_remote_kernel_domain::{
  envelope_header::{ControlManifest, FixedHeader},
  framing::FrameLength,
};

use super::{HandshakeReq, HandshakeRsp};
use crate::kernel::{
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, InboundEnvelope},
  handshake::HandshakeMessage,
  quarantine::Quarantined,
};

/// Writes control messages as framed envelopes and reads them back from decoded envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlCodec;

impl ControlCodec {
  /// The frame of `message` sent by the system `origin_uid`: the frame header, the envelope
  /// header with the `ArteryMessageSerializer` manifest, and the Protobuf message.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when an address lacks a host or port, or
  /// [`EnvelopeError::InvalidLiteral`] when the header cannot be written.
  pub fn encode(message: &HandshakeMessage, origin_uid: u64) -> Result<Vec<u8>, EnvelopeError> {
    let (manifest, payload) = match message {
      | HandshakeMessage::Request(request) => (ControlManifest::HandshakeReq, request.encode()?),
      | HandshakeMessage::Response(response) => (ControlManifest::HandshakeRsp, response.encode()?),
    };
    let manifest = String::from(char::from(manifest.to_byte()));
    Self::frame(ControlManifest::ARTERY_SERIALIZER, &manifest, origin_uid, &payload)
  }

  /// The frame of a `Quarantined` control message (manifest `"a"`) sent by `origin_uid`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when either address lacks a host or port, or
  /// [`EnvelopeError::InvalidLiteral`] when the header cannot be written.
  pub fn encode_quarantined(message: &Quarantined, origin_uid: u64) -> Result<Vec<u8>, EnvelopeError> {
    let payload = message.encode()?;
    let manifest = String::from(char::from(ControlManifest::Quarantined.to_byte()));
    Self::frame(ControlManifest::ARTERY_SERIALIZER, &manifest, origin_uid, &payload)
  }

  /// The frame of one envelope without a sender or recipient: the frame header, the
  /// envelope header naming `serializer` and `manifest`, and `payload`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidLiteral`] when the manifest is not a US-ASCII literal of at most
  /// 65535 bytes or the frame would not fit a frame length.
  pub fn frame(serializer: u32, manifest: &str, origin_uid: u64, payload: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    let header = EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 0,
      manifest_table_version: 0,
      origin_uid,
      serializer,
      sender: None,
      recipient: None,
      manifest: HeaderRef::Literal(String::from(manifest)),
      metadata: None,
    };
    let mut envelope = Vec::new();
    header.encode(&mut envelope)?;
    envelope.extend_from_slice(payload);
    let length = u32::try_from(envelope.len()).map_err(|_| EnvelopeError::InvalidLiteral)?;
    let mut frame = Vec::with_capacity(FrameLength::WIDTH + envelope.len());
    frame.extend_from_slice(&FrameLength::encode_header(length));
    frame.extend_from_slice(&envelope);
    Ok(frame)
  }

  /// The handshake message of a decoded control envelope; `None` for other control messages.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the message lacks a required field.
  pub fn decode(envelope: &InboundEnvelope) -> Result<Option<HandshakeMessage>, EnvelopeError> {
    match Self::manifest_of(envelope) {
      | Some(ControlManifest::HandshakeReq) => {
        Ok(Some(HandshakeMessage::Request(HandshakeReq::decode(envelope.payload())?)))
      },
      | Some(ControlManifest::HandshakeRsp) => {
        Ok(Some(HandshakeMessage::Response(HandshakeRsp::decode(envelope.payload())?)))
      },
      | _ => Ok(None),
    }
  }

  /// The `Quarantined` notice of a decoded control envelope (manifest `"a"`); `None` for other
  /// messages.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the message lacks a required field.
  pub fn decode_quarantined(envelope: &InboundEnvelope) -> Result<Option<Quarantined>, EnvelopeError> {
    match Self::manifest_of(envelope) {
      | Some(ControlManifest::Quarantined) => Ok(Some(Quarantined::decode(envelope.payload())?)),
      | _ => Ok(None),
    }
  }

  fn manifest_of(envelope: &InboundEnvelope) -> Option<ControlManifest> {
    let header = envelope.header();
    if header.serializer != ControlManifest::ARTERY_SERIALIZER {
      return None;
    }
    match &header.manifest {
      | HeaderRef::Literal(text) if text.len() == 1 => ControlManifest::from_byte(text.as_bytes()[0]),
      | _ => None,
    }
  }
}
