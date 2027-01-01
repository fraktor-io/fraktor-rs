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

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_domain::{
  compression_table::TableVersion,
  envelope_header::{ControlManifest, FixedHeader},
  framing::FrameLength,
};

use super::{HandshakeReq, HandshakeRsp};
use crate::kernel::{
  compression::{CompressionMessage, CompressionTable, TableKind},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, InboundEnvelope},
  handshake::HandshakeMessage,
  quarantine::Quarantined,
  serialization::{ArteryMessageSerializer, CompressionLimits},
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
    let mut frame = Vec::new();
    Self::write_handshake(message, None, origin_uid, &mut frame)?;
    Ok(frame)
  }

  pub(crate) fn write_handshake(
    message: &HandshakeMessage,
    metadata: Option<Vec<u8>>,
    origin_uid: u64,
    out: &mut Vec<u8>,
  ) -> Result<(), EnvelopeError> {
    let (manifest, payload) = match message {
      | HandshakeMessage::Request(request) => (ControlManifest::HandshakeReq, request.encode()?),
      | HandshakeMessage::Response(response) => (ControlManifest::HandshakeRsp, response.encode()?),
    };
    Self::write_control(manifest, &payload, metadata, origin_uid, out)
  }

  /// The frame of a `Quarantined` control message (manifest `"a"`) sent by `origin_uid`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when either address lacks a host or port, or
  /// [`EnvelopeError::InvalidLiteral`] when the header cannot be written.
  pub fn encode_quarantined(message: &Quarantined, origin_uid: u64) -> Result<Vec<u8>, EnvelopeError> {
    let mut frame = Vec::new();
    Self::write_quarantined(message, None, origin_uid, &mut frame)?;
    Ok(frame)
  }

  pub(crate) fn write_quarantined(
    message: &Quarantined,
    metadata: Option<Vec<u8>>,
    origin_uid: u64,
    out: &mut Vec<u8>,
  ) -> Result<(), EnvelopeError> {
    Self::write_control(ControlManifest::Quarantined, &message.encode()?, metadata, origin_uid, out)
  }

  /// The frame of a compression-table advertisement or its acknowledgement (manifests `"f"` to
  /// `"i"`) sent by `origin_uid`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when the address lacks a host or port, or
  /// [`EnvelopeError::InvalidLiteral`] when the header cannot be written.
  pub fn encode_compression(message: &CompressionMessage, origin_uid: u64) -> Result<Vec<u8>, EnvelopeError> {
    let mut frame = Vec::new();
    Self::write_compression(message, None, origin_uid, &mut frame)?;
    Ok(frame)
  }

  pub(crate) fn write_compression(
    message: &CompressionMessage,
    metadata: Option<Vec<u8>>,
    origin_uid: u64,
    out: &mut Vec<u8>,
  ) -> Result<(), EnvelopeError> {
    let (manifest, payload) = match message {
      | CompressionMessage::Advertisement { kind, from, table } => {
        let manifest = match kind {
          | TableKind::ActorRef => ControlManifest::ActorRefAdvertisement,
          | TableKind::Manifest => ControlManifest::ManifestAdvertisement,
        };
        let version = table.version().value() as i8;
        let payload = ArteryMessageSerializer::encode_compression_advertisement(
          from,
          table.origin_uid(),
          version,
          table.dictionary(),
          Clone::clone,
        );
        (manifest, payload)
      },
      | CompressionMessage::Ack { kind, from, version } => {
        let manifest = match kind {
          | TableKind::ActorRef => ControlManifest::ActorRefAdvertisementAck,
          | TableKind::Manifest => ControlManifest::ManifestAdvertisementAck,
        };
        (manifest, ArteryMessageSerializer::encode_compression_ack(from, version.value() as i8))
      },
    };
    let payload = payload.map_err(|_| EnvelopeError::InvalidControlPayload)?;
    Self::write_control(manifest, &payload, metadata, origin_uid, out)
  }

  fn write_control(
    manifest: ControlManifest,
    payload: &[u8],
    metadata: Option<Vec<u8>>,
    origin_uid: u64,
    out: &mut Vec<u8>,
  ) -> Result<(), EnvelopeError> {
    let manifest = String::from(char::from(manifest.to_byte()));
    let mut header = Self::header(ControlManifest::ARTERY_SERIALIZER, HeaderRef::Literal(manifest), origin_uid);
    header.metadata = metadata;
    Self::write_frame(&header, payload, out)
  }

  /// The frame of one envelope without a sender or recipient: the frame header, the
  /// envelope header naming `serializer` and `manifest`, and `payload`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidLiteral`] when the manifest is not a US-ASCII literal of at most
  /// 65535 bytes or the frame would not fit a frame length.
  pub fn frame(serializer: u32, manifest: &str, origin_uid: u64, payload: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    let mut frame = Vec::new();
    Self::write_frame(&Self::header(serializer, HeaderRef::Literal(manifest), origin_uid), payload, &mut frame)?;
    Ok(frame)
  }

  /// The header of an envelope without a sender or recipient that uses the empty tables.
  pub(crate) const fn header<T>(serializer: u32, manifest: HeaderRef<T>, origin_uid: u64) -> EnvelopeHeader<T> {
    EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 0,
      manifest_table_version: 0,
      origin_uid,
      serializer,
      sender: None,
      recipient: None,
      manifest,
      metadata: None,
    }
  }

  /// Appends the frame of `header` and `payload` to `out`, which must be empty.
  pub(crate) fn write_frame<T: AsRef<str>>(
    header: &EnvelopeHeader<T>,
    payload: &[u8],
    out: &mut Vec<u8>,
  ) -> Result<(), EnvelopeError> {
    out.extend_from_slice(&FrameLength::encode_header(0));
    header.encode(out)?;
    out.extend_from_slice(payload);
    let length = u32::try_from(out.len() - FrameLength::WIDTH).map_err(|_| EnvelopeError::InvalidLiteral)?;
    out[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(length));
    Ok(())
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

  /// The compression message of a decoded control envelope; `None` for other messages.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a required field is missing, the version is not
  /// a table version, or the table has more entries than `limits` allow for its kind.
  pub fn decode_compression(
    envelope: &InboundEnvelope,
    limits: CompressionLimits,
  ) -> Result<Option<CompressionMessage>, EnvelopeError> {
    let payload = envelope.payload();
    let message = match Self::manifest_of(envelope) {
      | Some(ControlManifest::ActorRefAdvertisement) => {
        Self::decode_advertisement(TableKind::ActorRef, payload, limits.max_actor_ref_entries())?
      },
      | Some(ControlManifest::ManifestAdvertisement) => {
        Self::decode_advertisement(TableKind::Manifest, payload, limits.max_class_manifest_entries())?
      },
      | Some(ControlManifest::ActorRefAdvertisementAck) => Self::decode_ack(TableKind::ActorRef, payload)?,
      | Some(ControlManifest::ManifestAdvertisementAck) => Self::decode_ack(TableKind::Manifest, payload)?,
      | _ => return Ok(None),
    };
    Ok(Some(message))
  }

  fn decode_advertisement(
    kind: TableKind,
    payload: &[u8],
    max_entries: usize,
  ) -> Result<CompressionMessage, EnvelopeError> {
    let (from, origin_uid, version, entries) =
      ArteryMessageSerializer::decode_compression_advertisement(payload, max_entries, |text| Arc::from(text))
        .map_err(|_| EnvelopeError::InvalidControlPayload)?;
    let table = CompressionTable::new(origin_uid, Self::table_version(version)?, entries.into_inner());
    Ok(CompressionMessage::Advertisement { kind, from, table })
  }

  fn decode_ack(kind: TableKind, payload: &[u8]) -> Result<CompressionMessage, EnvelopeError> {
    let (from, version) =
      ArteryMessageSerializer::decode_compression_ack(payload).map_err(|_| EnvelopeError::InvalidControlPayload)?;
    Ok(CompressionMessage::Ack { kind, from, version: Self::table_version(version)? })
  }

  fn table_version(version: i8) -> Result<TableVersion, EnvelopeError> {
    TableVersion::from_wire(version as u8).ok_or(EnvelopeError::InvalidControlPayload)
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
