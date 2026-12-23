// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `ArteryMessageSerializer` (`ArteryMessageSerializer.scala:27-362`,
//! `ArteryControlFormats.proto`).

use alloc::{format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem, address::AddressDisplay},
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationExtension,
    Serializer, SerializerId, SerializerWithStringManifest, Serializers,
  },
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::envelope_header::{ControlManifest, Varint, WireType};

use super::{
  artery::{
    ActorRefCompressionAdvertisement, ActorRefCompressionAdvertisementAck, ActorSystemTerminating,
    ActorSystemTerminatingAck, ArteryHeartbeat, ArteryHeartbeatRsp, ClassManifestCompressionAdvertisement,
    ClassManifestCompressionAdvertisementAck, Flush, FlushAck, Quarantined, SystemMessageDeliveryAck,
    SystemMessageDeliveryEnvelope, SystemMessageDeliveryNack,
  },
  CompressionLimits,
};
use crate::kernel::{
  control::{ControlPayload, HandshakeReq, HandshakeRsp, ProtoWriter, UniqueAddress},
  envelope::EnvelopeError,
};

type DecodedAdvertisement<T> = (UniqueAddress, u64, i8, Vec<(T, u32)>);

/// Wire serializer for Artery control messages (`serializer id = 17`).
///
/// Mirrors `org.apache.pekko.remote.serialization.ArteryMessageSerializer`.
#[derive(Clone)]
pub struct ArteryMessageSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  limits: CompressionLimits,
  default_address: Option<Address>,
}

impl ArteryMessageSerializer {
  /// Manifest for [`ActorRefCompressionAdvertisementAck`].
  pub const ACTOR_REF_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST: &'static str = "g";
  /// Manifest for [`ActorRefCompressionAdvertisement`].
  pub const ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST: &'static str = "f";
  /// Manifest for [`ActorSystemTerminatingAck`].
  pub const ACTOR_SYSTEM_TERMINATING_ACK_MANIFEST: &'static str = "c";
  /// Manifest for [`ActorSystemTerminating`].
  pub const ACTOR_SYSTEM_TERMINATING_MANIFEST: &'static str = "b";
  /// Manifest for [`ArteryHeartbeat`].
  pub const ARTERY_HEARTBEAT_MANIFEST: &'static str = "m";
  /// Manifest for [`ArteryHeartbeatRsp`].
  pub const ARTERY_HEARTBEAT_RSP_MANIFEST: &'static str = "n";
  /// Manifest for [`ClassManifestCompressionAdvertisementAck`].
  pub const CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST: &'static str = "i";
  /// Manifest for [`ClassManifestCompressionAdvertisement`].
  pub const CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST: &'static str = "h";
  const DEAD_LETTERS_REPRESENTATION: &'static str = "";
  /// Default Pekko wire identifier (`17`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(ControlManifest::ARTERY_SERIALIZER as i32);
  /// Manifest for [`FlushAck`].
  pub const FLUSH_ACK_MANIFEST: &'static str = "p";
  /// Manifest for [`Flush`].
  pub const FLUSH_MANIFEST: &'static str = "o";
  /// Manifest for [`HandshakeReq`].
  pub const HANDSHAKE_REQ_MANIFEST: &'static str = "d";
  /// Manifest for [`HandshakeRsp`].
  pub const HANDSHAKE_RSP_MANIFEST: &'static str = "e";
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.ArteryMessageSerializer";
  /// Manifest for [`Quarantined`].
  pub const QUARANTINED_MANIFEST: &'static str = "a";
  /// Manifest for [`SystemMessageDeliveryAck`].
  pub const SYSTEM_MESSAGE_DELIVERY_ACK_MANIFEST: &'static str = "k";
  /// Manifest for [`SystemMessageDeliveryNack`].
  pub const SYSTEM_MESSAGE_DELIVERY_NACK_MANIFEST: &'static str = "l";
  /// Manifest for [`SystemMessageDeliveryEnvelope`].
  pub const SYSTEM_MESSAGE_ENVELOPE_MANIFEST: &'static str = "j";

  /// Creates a serializer with [`Self::DEFAULT_ID`] and default [`CompressionLimits`].
  #[must_use]
  pub const fn new(system: WeakActorSystem) -> Self {
    Self::with_config(
      system,
      Self::DEFAULT_ID,
      CompressionLimits::new(CompressionLimits::DEFAULT_MAX_ENTRIES, CompressionLimits::DEFAULT_MAX_ENTRIES),
    )
  }

  /// Creates a serializer with explicit identifier and compression entry limits.
  #[must_use]
  pub const fn with_config(system: WeakActorSystem, identifier: SerializerId, limits: CompressionLimits) -> Self {
    Self { system, identifier, limits, default_address: None }
  }

  /// Sets the default transport address filled in when serializing hostless local actor paths.
  #[must_use]
  pub fn with_default_address(mut self, address: Address) -> Self {
    self.default_address = Some(address);
    self
  }

  /// Returns the configured default transport address, if any.
  #[must_use]
  pub const fn default_address(&self) -> Option<&Address> {
    match &self.default_address {
      | Some(address) => Some(address),
      | None => None,
    }
  }

  /// Returns the configured compression limits.
  #[must_use]
  pub const fn limits(&self) -> CompressionLimits {
    self.limits
  }

  /// Resolves the wire manifest for `message`, returning an error for unsupported types.
  ///
  /// # Errors
  ///
  /// Returns [`SerializationErrorKind::IllegalArgument`] when `message` is not an Artery control
  /// message.
  pub fn manifest_for(&self, message: &Message) -> Result<&'static str, SerializationError> {
    if let Some(manifest) = Self::lifecycle_manifest(message) {
      return Ok(manifest);
    }
    if let Some(manifest) = Self::delivery_and_compression_manifest(message) {
      return Ok(manifest);
    }
    Err(Self::unsupported_type(message))
  }

  fn lifecycle_manifest(message: &Message) -> Option<&'static str> {
    if message.downcast_ref::<HandshakeReq>().is_some() {
      return Some(Self::HANDSHAKE_REQ_MANIFEST);
    }
    if message.downcast_ref::<HandshakeRsp>().is_some() {
      return Some(Self::HANDSHAKE_RSP_MANIFEST);
    }
    if message.downcast_ref::<ArteryHeartbeat>().is_some() {
      return Some(Self::ARTERY_HEARTBEAT_MANIFEST);
    }
    if message.downcast_ref::<ArteryHeartbeatRsp>().is_some() {
      return Some(Self::ARTERY_HEARTBEAT_RSP_MANIFEST);
    }
    if message.downcast_ref::<Quarantined>().is_some() {
      return Some(Self::QUARANTINED_MANIFEST);
    }
    if message.downcast_ref::<Flush>().is_some() {
      return Some(Self::FLUSH_MANIFEST);
    }
    if message.downcast_ref::<FlushAck>().is_some() {
      return Some(Self::FLUSH_ACK_MANIFEST);
    }
    if message.downcast_ref::<ActorSystemTerminating>().is_some() {
      return Some(Self::ACTOR_SYSTEM_TERMINATING_MANIFEST);
    }
    if message.downcast_ref::<ActorSystemTerminatingAck>().is_some() {
      return Some(Self::ACTOR_SYSTEM_TERMINATING_ACK_MANIFEST);
    }
    None
  }

  fn delivery_and_compression_manifest(message: &Message) -> Option<&'static str> {
    if message.downcast_ref::<SystemMessageDeliveryEnvelope>().is_some() {
      return Some(Self::SYSTEM_MESSAGE_ENVELOPE_MANIFEST);
    }
    if message.downcast_ref::<SystemMessageDeliveryAck>().is_some() {
      return Some(Self::SYSTEM_MESSAGE_DELIVERY_ACK_MANIFEST);
    }
    if message.downcast_ref::<SystemMessageDeliveryNack>().is_some() {
      return Some(Self::SYSTEM_MESSAGE_DELIVERY_NACK_MANIFEST);
    }
    if message.downcast_ref::<ActorRefCompressionAdvertisement>().is_some() {
      return Some(Self::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST);
    }
    if message.downcast_ref::<ActorRefCompressionAdvertisementAck>().is_some() {
      return Some(Self::ACTOR_REF_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST);
    }
    if message.downcast_ref::<ClassManifestCompressionAdvertisement>().is_some() {
      return Some(Self::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST);
    }
    if message.downcast_ref::<ClassManifestCompressionAdvertisementAck>().is_some() {
      return Some(Self::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST);
    }
    None
  }

  fn unsupported_type(message: &Message) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::IllegalArgument,
      format!("Can't serialize object of type {} in [{}]", message.payload_type_name(), Self::NAME),
    )
  }

  fn map_envelope_encode_error(error: EnvelopeError) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::IllegalArgument,
      format!("Address could not be serialized: {error:?}"),
    )
  }

  fn map_envelope_decode_error(error: EnvelopeError) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::NotSerializable,
      format!("Failed to decode Artery control message: {error:?}"),
    )
  }

  fn serialize_actor_ref(&self, reference: &ActorRef) -> String {
    if reference.is_no_sender() || *reference == self.system.dead_letters() {
      return String::from(Self::DEAD_LETTERS_REPRESENTATION);
    }
    let address = self.serialization_address(reference);
    let base = reference.path().to_string_with_address(&address);
    let uid = reference.uid();
    if uid == 0 {
      base
    } else {
      format!("{base}#{uid}")
    }
  }

  fn serialization_address(&self, reference: &ActorRef) -> Address {
    if let Some(origin) = self.system.foreign_cell_origin_address(reference) {
      return origin;
    }
    self.default_address.clone().unwrap_or_else(|| self.local_root_address())
  }

  fn local_root_address(&self) -> Address {
    self.system.dead_letters().path().root().address().clone()
  }

  fn with_local_root(path: &ActorPath, local_root_address: &Address) -> Option<ActorPath> {
    let mut rebuilt = format!("{}{}", AddressDisplay::new(local_root_address), path.to_string_without_address());
    if let Some((_, fragment)) = path.to_serialization_format().rsplit_once('#') {
      rebuilt.push('#');
      rebuilt.push_str(fragment);
    }
    ActorPath::from_string(&rebuilt)
  }

  fn deserialize_actor_ref(&self, text: &str) -> ActorRef {
    if text == Self::DEAD_LETTERS_REPRESENTATION {
      return self.system.dead_letters();
    }
    let Some(path) = ActorPath::from_string(text) else {
      return self.system.dead_letters();
    };
    let local_root_address = self.local_root_address();
    let path_address = path.root().address();
    if *path_address == local_root_address {
      return self.system.resolve_actor_ref(&path);
    }
    if self.default_address.as_ref() == Some(path_address) {
      return match Self::with_local_root(&path, &local_root_address) {
        | Some(local_path) => self.system.resolve_actor_ref(&local_path),
        | None => self.system.dead_letters(),
      };
    }
    if path_address.host().is_some() {
      return ActorRef::for_remote_path(path);
    }
    self.system.dead_letters()
  }

  pub(crate) fn encode_compression_advertisement<T>(
    from: &UniqueAddress,
    origin_uid: u64,
    table_version: i8,
    entries: &[(T, u32)],
    key_serializer: impl Fn(&T) -> String,
  ) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&from.encode().map_err(Self::map_envelope_encode_error)?);
    writer.varint::<2>(origin_uid);
    writer.varint::<3>(u64::from(i32::from(table_version) as u32));
    for (key, value) in entries {
      writer.bytes::<4>(key_serializer(key).as_bytes());
      writer.varint::<5>(u64::from(*value));
    }
    Ok(writer.finish())
  }

  pub(crate) fn decode_compression_advertisement<T>(
    bytes: &[u8],
    max_entries: usize,
    key_deserializer: impl Fn(&str) -> T,
  ) -> Result<DecodedAdvertisement<T>, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let from = Self::decode_required_unique_address(&payload, 1)?;
    let origin_uid = payload.varint(2).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        "Missing originUid in CompressionTableAdvertisement",
      )
    })?;
    let raw_version = payload.varint(3).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        "Missing tableVersion in CompressionTableAdvertisement",
      )
    })?;
    let version = Self::decode_table_version(raw_version)?;
    let (keys, values) = Self::collect_compression_entries(&payload)?;
    Self::validate_compression_counts(keys.len(), values.len(), max_entries)?;
    let entries = keys.into_iter().zip(values).map(|(k, v)| (key_deserializer(&k), v)).collect();
    Ok((from, origin_uid, version, entries))
  }

  fn collect_compression_entries(payload: &ControlPayload<'_>) -> Result<(Vec<String>, Vec<u32>), SerializationError> {
    let mut keys = Vec::new();
    let mut values = Vec::new();
    let mut packed_error = None;
    payload
      .for_each_field(|field, message| {
        if packed_error.is_some() {
          return;
        }
        if field.key.field() == 4 && field.key.wire_type() == WireType::LengthDelimited {
          keys.push(String::from_utf8_lossy(&message[field.value_start..field.value_end]).into_owned());
        } else if field.key.field() == 5 {
          match field.key.wire_type() {
            | WireType::Varint => values.push(field.value as u32),
            | WireType::LengthDelimited => {
              if let Err(error) = Self::decode_packed_u32(&message[field.value_start..field.value_end], &mut values) {
                packed_error = Some(error);
              }
            },
            | WireType::Fixed64 | WireType::Fixed32 | WireType::StartGroup | WireType::EndGroup => {},
          }
        }
      })
      .map_err(Self::map_envelope_decode_error)?;
    if let Some(error) = packed_error {
      return Err(Self::map_envelope_decode_error(error));
    }
    Ok((keys, values))
  }

  fn decode_packed_u32(packed: &[u8], values: &mut Vec<u32>) -> Result<(), EnvelopeError> {
    let mut position = 0;
    while position < packed.len() {
      let read = Varint::decode(packed, position).ok_or(EnvelopeError::InvalidControlPayload)?;
      values.push(read.value as u32);
      position = read.next;
    }
    Ok(())
  }

  fn validate_compression_counts(
    keys_len: usize,
    values_len: usize,
    max_entries: usize,
  ) -> Result<(), SerializationError> {
    if max_entries > 0 && keys_len > max_entries {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("Compression table advertisement carries [{keys_len}] entries, more than the configured maximum of [{max_entries}]"),
      ));
    }
    if keys_len != values_len {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!(
          "Compression table advertisement carries [{keys_len}] keys and [{values_len}] values, which must match"
        ),
      ));
    }
    Ok(())
  }

  pub(crate) fn encode_compression_ack(from: &UniqueAddress, version: i8) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&from.encode().map_err(Self::map_envelope_encode_error)?);
    writer.varint::<2>(u64::from(i32::from(version) as u32));
    Ok(writer.finish())
  }

  pub(crate) fn decode_compression_ack(bytes: &[u8]) -> Result<(UniqueAddress, i8), SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let from = Self::decode_required_unique_address(&payload, 1)?;
    let raw_version = payload.varint(2).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        "Missing version in CompressionTableAdvertisementAck",
      )
    })?;
    let version = Self::decode_table_version(raw_version)?;
    Ok((from, version))
  }

  fn decode_table_version(raw: u64) -> Result<i8, SerializationError> {
    let version = raw as u32 as i32;
    i8::try_from(version).map_err(|_| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!(
          "Compression table version [{version}] is outside the range [{}, {}] that a table version can hold",
          i8::MIN,
          i8::MAX
        ),
      )
    })
  }

  fn decode_required_unique_address(
    payload: &ControlPayload<'_>,
    field: u32,
  ) -> Result<UniqueAddress, SerializationError> {
    UniqueAddress::decode_message(&payload.nested(field)).map_err(Self::map_envelope_decode_error)
  }

  fn encode_system_message_envelope(
    &self,
    envelope: &SystemMessageDeliveryEnvelope,
  ) -> Result<Vec<u8>, SerializationError> {
    let serialization = self.system.extension(&SerializationExtension).map_err(|error| {
      SerializationError::new(
        SerializationErrorKind::IllegalState,
        format!("SerializationExtension unavailable: {error}"),
      )
    })?;
    let serializer = serialization.find_serializer_for(envelope.message())?;
    let enclosed = serializer.to_binary(envelope.message())?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), envelope.message(), serialization.types())?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&enclosed);
    writer.varint::<2>(i64::from(serializer.identifier().value()) as u64);
    if !manifest.is_empty() {
      writer.bytes::<3>(manifest.as_bytes());
    }
    writer.varint::<4>(envelope.seq_no());
    writer.bytes::<5>(&envelope.ack_reply_to().encode().map_err(Self::map_envelope_encode_error)?);
    Ok(writer.finish())
  }

  fn decode_system_message_envelope(
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<SystemMessageDeliveryEnvelope, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let enclosed = payload.bytes(1).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::NotSerializable, "Missing message in SystemMessageEnvelope")
    })?;
    let serializer_id = payload.varint(2).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::NotSerializable, "Missing serializerId in SystemMessageEnvelope")
    })? as u32 as i32;
    let manifest = match payload.bytes(3).map_err(Self::map_envelope_decode_error)? {
      | Some(manifest_bytes) => String::from_utf8_lossy(manifest_bytes).into_owned(),
      | None => String::new(),
    };
    let seq_no = payload.varint(4).map_err(Self::map_envelope_decode_error)?.ok_or_else(|| {
      SerializationError::new(SerializationErrorKind::NotSerializable, "Missing seqNo in SystemMessageEnvelope")
    })?;
    let ack_reply_to = Self::decode_required_unique_address(&payload, 5)?;
    let message = cx.deserialize_nested(enclosed, SerializerId::new(serializer_id), &manifest)?;
    Ok(SystemMessageDeliveryEnvelope::new(message, seq_no, ack_reply_to))
  }

  fn encode_lifecycle(message: &Message) -> Option<Result<Vec<u8>, SerializationError>> {
    if let Some(req) = message.downcast_ref::<HandshakeReq>() {
      return Some(req.encode().map_err(Self::map_envelope_encode_error));
    }
    if let Some(rsp) = message.downcast_ref::<HandshakeRsp>() {
      return Some(rsp.encode().map_err(Self::map_envelope_encode_error));
    }
    if message.downcast_ref::<ArteryHeartbeat>().is_some() || message.downcast_ref::<Flush>().is_some() {
      return Some(Ok(Vec::new()));
    }
    if let Some(rsp) = message.downcast_ref::<ArteryHeartbeatRsp>() {
      return Some(Ok(rsp.encode()));
    }
    if let Some(quarantined) = message.downcast_ref::<Quarantined>() {
      return Some(quarantined.encode().map_err(Self::map_envelope_encode_error));
    }
    if let Some(flush_ack) = message.downcast_ref::<FlushAck>() {
      return Some(Ok(flush_ack.encode()));
    }
    if let Some(terminating) = message.downcast_ref::<ActorSystemTerminating>() {
      return Some(terminating.encode().map_err(Self::map_envelope_encode_error));
    }
    if let Some(terminating_ack) = message.downcast_ref::<ActorSystemTerminatingAck>() {
      return Some(terminating_ack.encode().map_err(Self::map_envelope_encode_error));
    }
    None
  }

  fn encode_delivery_and_compression(&self, message: &Message) -> Option<Result<Vec<u8>, SerializationError>> {
    if let Some(envelope) = message.downcast_ref::<SystemMessageDeliveryEnvelope>() {
      return Some(self.encode_system_message_envelope(envelope));
    }
    if let Some(ack) = message.downcast_ref::<SystemMessageDeliveryAck>() {
      return Some(ack.encode().map_err(Self::map_envelope_encode_error));
    }
    if let Some(nack) = message.downcast_ref::<SystemMessageDeliveryNack>() {
      return Some(nack.encode().map_err(Self::map_envelope_encode_error));
    }
    if let Some(adv) = message.downcast_ref::<ActorRefCompressionAdvertisement>() {
      return Some(Self::encode_compression_advertisement(
        adv.from(),
        adv.origin_uid(),
        adv.table_version(),
        adv.entries(),
        |reference| self.serialize_actor_ref(reference),
      ));
    }
    if let Some(ack) = message.downcast_ref::<ActorRefCompressionAdvertisementAck>() {
      return Some(Self::encode_compression_ack(ack.from(), ack.version()));
    }
    if let Some(adv) = message.downcast_ref::<ClassManifestCompressionAdvertisement>() {
      return Some(Self::encode_compression_advertisement(
        adv.from(),
        adv.origin_uid(),
        adv.table_version(),
        adv.entries(),
        Clone::clone,
      ));
    }
    if let Some(ack) = message.downcast_ref::<ClassManifestCompressionAdvertisementAck>() {
      return Some(Self::encode_compression_ack(ack.from(), ack.version()));
    }
    None
  }

  fn decode_lifecycle(bytes: &[u8], manifest: &str) -> Option<Result<Message, SerializationError>> {
    match manifest {
      | Self::HANDSHAKE_REQ_MANIFEST => {
        Some(HandshakeReq::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::HANDSHAKE_RSP_MANIFEST => {
        Some(HandshakeRsp::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::QUARANTINED_MANIFEST => {
        Some(Quarantined::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::FLUSH_MANIFEST => Some(Ok(Message::new(Flush))),
      | Self::FLUSH_ACK_MANIFEST => {
        Some(FlushAck::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::ACTOR_SYSTEM_TERMINATING_MANIFEST => {
        Some(ActorSystemTerminating::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::ACTOR_SYSTEM_TERMINATING_ACK_MANIFEST => {
        Some(ActorSystemTerminatingAck::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::ARTERY_HEARTBEAT_MANIFEST => Some(Ok(Message::new(ArteryHeartbeat))),
      | Self::ARTERY_HEARTBEAT_RSP_MANIFEST => {
        Some(ArteryHeartbeatRsp::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | _ => None,
    }
  }

  fn decode_delivery_and_compression(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Option<Result<Message, SerializationError>> {
    match manifest {
      | Self::SYSTEM_MESSAGE_ENVELOPE_MANIFEST => {
        Some(Self::decode_system_message_envelope(bytes, cx).map(Message::new))
      },
      | Self::SYSTEM_MESSAGE_DELIVERY_ACK_MANIFEST => {
        Some(SystemMessageDeliveryAck::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::SYSTEM_MESSAGE_DELIVERY_NACK_MANIFEST => {
        Some(SystemMessageDeliveryNack::decode(bytes).map(Message::new).map_err(Self::map_envelope_decode_error))
      },
      | Self::ACTOR_REF_COMPRESSION_ADVERTISEMENT_MANIFEST => Some(
        Self::decode_compression_advertisement(bytes, self.limits.max_actor_ref_entries(), |text| {
          self.deserialize_actor_ref(text)
        })
        .map(|(from, origin_uid, version, entries)| {
          Message::new(ActorRefCompressionAdvertisement::new(from, origin_uid, version, entries))
        }),
      ),
      | Self::ACTOR_REF_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST => Some(
        Self::decode_compression_ack(bytes)
          .map(|(from, version)| Message::new(ActorRefCompressionAdvertisementAck::new(from, version))),
      ),
      | Self::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_MANIFEST => Some(
        Self::decode_compression_advertisement(bytes, self.limits.max_class_manifest_entries(), |text| {
          String::from(text)
        })
        .map(|(from, origin_uid, version, entries)| {
          Message::new(ClassManifestCompressionAdvertisement::new(from, origin_uid, version, entries))
        }),
      ),
      | Self::CLASS_MANIFEST_COMPRESSION_ADVERTISEMENT_ACK_MANIFEST => Some(
        Self::decode_compression_ack(bytes)
          .map(|(from, version)| Message::new(ClassManifestCompressionAdvertisementAck::new(from, version))),
      ),
      | _ => None,
    }
  }
}

impl Serializer for ArteryMessageSerializer {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    if let Some(result) = Self::encode_lifecycle(message) {
      return result;
    }
    if let Some(result) = self.encode_delivery_and_compression(message) {
      return result;
    }
    Err(Self::unsupported_type(message))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let manifest_name = manifest.map_or("", SerializableType::name);
    self.deserialize_binary_with_manifest(bytes, manifest_name, cx)
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for ArteryMessageSerializer {
  fn manifest(&self, message: &Message) -> String {
    match self.manifest_for(message) {
      | Ok(manifest) => String::from(manifest),
      | Err(error) => panic!("{error}"),
    }
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if let Some(result) = Self::decode_lifecycle(bytes, manifest) {
      return result;
    }
    if let Some(result) = self.decode_delivery_and_compression(bytes, manifest, cx) {
      return result;
    }
    Err(SerializationError::new(
      SerializationErrorKind::NotSerializable,
      format!(
        "Manifest '{manifest}' not defined for ArteryControlMessageSerializer (serializer id {})",
        self.identifier.value()
      ),
    ))
  }
}
