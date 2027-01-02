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

//! What reliable delivery of system messages puts on the control stream
//! (`SystemMessageDelivery.scala:48-50`).

use alloc::{string::String, vec::Vec};

use fraktor_remote_domain::{
  envelope_header::ControlManifest,
  system_message::{ReplyKind, SeqNo},
};
use fraktor_remote_port::RemoteSerializerPort;

use super::SystemMessageEnvelope;
use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  envelope::{EnvelopeError, HeaderRef, InboundEnvelope},
  serialization::SerializerFailure,
};

/// A system message with its sequence number, or the reply to one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemDeliveryMessage<M> {
  /// `SystemMessageEnvelope` (manifest `"j"`).
  Envelope {
    /// The system message and its sequence number.
    envelope: SystemMessageEnvelope<M>,
    /// The system that gets the reply.
    ack_reply_to: UniqueAddress,
  },
  /// `Ack` (manifest `"k"`) or `Nack` (manifest `"l"`).
  Reply {
    /// Which of the two it is.
    kind: ReplyKind,
    /// The last sequence number received in order.
    seq_no: SeqNo,
    /// The system that replies.
    from: UniqueAddress,
  },
}

impl<M> SystemDeliveryMessage<M> {
  /// The manifest and the Protobuf message (`ArteryMessageSerializer.scala:259-273,288-291`). `serializer`
  /// writes the enclosed system message.
  pub(crate) fn encode<S: RemoteSerializerPort<M>>(
    &self,
    serializer: &S,
  ) -> Result<(ControlManifest, Vec<u8>), EnvelopeError> {
    let mut writer = ProtoWriter::new();
    let manifest = match self {
      | Self::Envelope { envelope, ack_reply_to } => {
        let message = envelope.payload();
        let mut payload = Vec::new();
        let (identifier, manifest) = SerializerFailure::catching(|| {
          serializer.serialize(message, &mut |bytes| payload.extend_from_slice(bytes))?;
          Ok((serializer.identifier(message)?, serializer.manifest(message)?))
        })
        .map_err(|_: SerializerFailure<S::Error>| EnvelopeError::InvalidUserPayload)?;
        writer.bytes::<1>(&payload);
        // An `int32` takes the sign of all 64 bits.
        writer.varint::<2>(i64::from(identifier as i32) as u64);
        if !manifest.is_empty() {
          writer.bytes::<3>(manifest.as_bytes());
        }
        writer.varint::<4>(envelope.seq_no().raw());
        writer.bytes::<5>(&ack_reply_to.encode()?);
        ControlManifest::SystemMessageEnvelope
      },
      | Self::Reply { kind, seq_no, from } => {
        writer.varint::<1>(seq_no.raw());
        writer.bytes::<2>(&from.encode()?);
        match kind {
          | ReplyKind::Ack => ControlManifest::SystemMessageDeliveryAck,
          | ReplyKind::Nack => ControlManifest::SystemMessageDeliveryNack,
        }
      },
    };
    Ok((manifest, writer.finish()))
  }

  /// The message of a decoded control envelope (`ArteryMessageSerializer.scala:274-286,293-297`); `None`
  /// for other messages. `serializer` reads the enclosed system message.
  pub(crate) fn decode<S: RemoteSerializerPort<M>>(
    envelope: &InboundEnvelope,
    serializer: &S,
  ) -> Result<Option<Self>, EnvelopeError> {
    let manifest = match &envelope.header().manifest {
      | HeaderRef::Literal(text) if text.len() == 1 => ControlManifest::from_byte(text.as_bytes()[0]),
      | _ => None,
    };
    let payload = ControlPayload::Message(envelope.payload());
    let kind = match manifest {
      | Some(ControlManifest::SystemMessageEnvelope) => return Self::decode_envelope(&payload, serializer).map(Some),
      | Some(ControlManifest::SystemMessageDeliveryAck) => ReplyKind::Ack,
      | Some(ControlManifest::SystemMessageDeliveryNack) => ReplyKind::Nack,
      | _ => return Ok(None),
    };
    let seq_no = SeqNo::new(payload.varint(1)?.ok_or(EnvelopeError::InvalidControlPayload)?);
    Ok(Some(Self::Reply { kind, seq_no, from: UniqueAddress::decode_message(&payload.nested(2))? }))
  }

  fn decode_envelope<S: RemoteSerializerPort<M>>(
    payload: &ControlPayload<'_>,
    serializer: &S,
  ) -> Result<Self, EnvelopeError> {
    let missing = EnvelopeError::InvalidControlPayload;
    let bytes = payload.bytes(1)?.ok_or(missing)?;
    let identifier = payload.varint(2)?.ok_or(missing)? as u32;
    let manifest = String::from_utf8_lossy(payload.bytes(3)?.unwrap_or_default());
    let seq_no = SeqNo::new(payload.varint(4)?.ok_or(missing)?);
    let ack_reply_to = UniqueAddress::decode_message(&payload.nested(5))?;
    let message = SerializerFailure::catching(|| serializer.deserialize(identifier, &manifest, bytes))
      .map_err(|_| EnvelopeError::InvalidUserPayload)?;
    Ok(Self::Envelope { envelope: SystemMessageEnvelope::new(seq_no, message), ack_reply_to })
  }
}
