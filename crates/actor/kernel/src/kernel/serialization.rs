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

//! Serializer interfaces, typed configuration, and the classic serialization extension.
//!
//! Mirrors the serializers and extension in `org.apache.pekko.serialization`.

mod async_delegating_serializer;
mod async_serializer;
mod async_serializer_with_string_manifest;
mod byte_array_serializer;
mod byte_buffer_serializer;
mod decompression;
mod deserialize_context;
mod null_serializer;
mod primitive_serializers;
mod serializable_type;
mod serializable_types;
mod serialization_builder;
mod serialization_error;
mod serialization_error_kind;
mod serialization_extension;
mod serialization_settings;
mod serializer;
mod serializer_id;
mod serializer_lookup;
mod serializer_registry;
mod serializer_with_string_manifest;
mod serializers;
pub mod setup;
pub mod verification;

pub use async_delegating_serializer::AsyncDelegatingSerializer;
pub use async_serializer::AsyncSerializer;
pub use async_serializer_with_string_manifest::AsyncSerializerWithStringManifest;
pub use byte_array_serializer::ByteArraySerializer;
pub use byte_buffer_serializer::ByteBufferSerializer;
pub use decompression::Decompression;
pub use deserialize_context::DeserializeContext;
pub use null_serializer::NullSerializer;
pub use serializable_type::SerializableType;
pub use serializable_types::SerializableTypes;
pub use serialization_error::SerializationError;
pub use serialization_error_kind::SerializationErrorKind;
pub use serialization_extension::SerializationExtension;
pub use serialization_settings::SerializationSettings;
pub use serializer::Serializer;
pub use serializer_id::SerializerId;
pub use serializer_with_string_manifest::SerializerWithStringManifest;
pub use serializers::Serializers;

use alloc::{format, vec::Vec};

use crate::kernel::{actor::extension::Extension, bytes::ByteBuffer, message::Message, sync::Arc};

use serializer_lookup::SerializerLookup;
use serializer_registry::SerializerRegistry;

/// Resolves serializers and routes messages through them on behalf of an actor system.
///
/// The extension owns its bindings and the serializers they refer to. It is
/// available through [`SerializationExtension`].
pub struct Serialization {
  types: SerializableTypes,
  lookup: SerializerLookup,
  registry: SerializerRegistry,
  max_nesting_depth: u32,
}

impl Serialization {
  fn new(
    types: SerializableTypes,
    lookup: SerializerLookup,
    registry: SerializerRegistry,
    max_nesting_depth: u32,
  ) -> Self {
    Self { types, lookup, registry, max_nesting_depth }
  }

  /// Returns how deep payloads may enclose payloads
  /// (`pekko.actor.serialization-max-nesting-depth`).
  pub const fn max_nesting_depth(&self) -> u32 {
    self.max_nesting_depth
  }

  /// Returns the registered names used for bindings and manifests.
  pub fn types(&self) -> &SerializableTypes {
    &self.types
  }

  /// Returns the type bindings in resolution order.
  pub fn bindings(&self) -> &[(SerializableType, Arc<dyn Serializer>)] {
    self.lookup.bindings()
  }

  /// Looks up the serializer with the given wire identifier.
  pub fn serializer_by_identity(&self, id: SerializerId) -> Option<Arc<dyn Serializer>> {
    self.registry.get(id).cloned()
  }

  /// Finds a serializer bound to the given type or one of its supertypes.
  ///
  /// Of several bindings the most specific one counts, and then the first in the order of
  /// [`bindings`](Self::bindings). The disabled Java serializer steps back when unrelated types are bound to
  /// different serializers. Later calls for the same type have the same answer (`Serialization.scala:304-370`).
  ///
  /// # Errors
  ///
  /// Returns a `NotSerializable` error when no binding covers `ty`.
  pub fn serializer_for(&self, ty: &SerializableType) -> Result<Arc<dyn Serializer>, SerializationError> {
    self.lookup.find(&self.types, ty)
  }

  /// Finds a serializer for this message, routing absent values to [`NullSerializer`].
  ///
  /// # Errors
  ///
  /// Returns a `NotSerializable` error when the type of the payload is not
  /// registered or no binding covers it.
  ///
  /// # Panics
  ///
  /// Panics if the null serializer is not registered. Every registry holds it
  /// from the start, so a caller does not see this panic.
  pub fn find_serializer_for(&self, message: &Message) -> Result<Arc<dyn Serializer>, SerializationError> {
    if NullSerializer::is_null_message(message) {
      return Ok(self.serializer_by_identity(SerializerId::NULL).expect("the null serializer is always registered"));
    }
    let ty = self.types.for_message(message).ok_or_else(|| Self::unbound(message.payload_type_name()))?;
    self.serializer_for(ty)
  }

  /// Finds the serializer for the message and writes its payload.
  ///
  /// # Errors
  ///
  /// Returns the error of [`find_serializer_for`](Self::find_serializer_for)
  /// when no serializer takes the message, or else the error of the serializer.
  pub fn serialize(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    self.find_serializer_for(message)?.to_binary(message)
  }

  /// Reads bytes with the serializer identified by `id`.
  ///
  /// String-manifest serializers receive `manifest` unchanged. Other serializers receive the
  /// registered type that `manifest` names, or `None` when they do not ask for a manifest or it is
  /// empty.
  ///
  /// # Errors
  ///
  /// The error of the serializer, or `NotSerializable` when no serializer has `id` or no registered
  /// type has the name that the serializer asks for (`Serialization.scala:213-235`).
  pub fn deserialize(&self, bytes: &[u8], id: SerializerId, manifest: &str) -> Result<Message, SerializationError> {
    self.deserialize_at(0, bytes, id, manifest)
  }

  /// Reads bytes that `enclosing` payloads surround.
  fn deserialize_at(
    &self,
    enclosing: u32,
    bytes: &[u8],
    id: SerializerId,
    manifest: &str,
  ) -> Result<Message, SerializationError> {
    let serializer = self.reader(id, manifest)?;
    Self::read_bytes(serializer, bytes, manifest, &mut self.next_level(enclosing)?)
  }

  /// Enters the level below `enclosing` payloads (`NestedDeserialization.scala:51-61`).
  fn next_level(&self, enclosing: u32) -> Result<DeserializeContext<'_>, SerializationError> {
    if enclosing >= self.max_nesting_depth {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!(
          "Message exceeds the maximum deserialization nesting depth of [{}]. Configure with \
           'pekko.actor.serialization-max-nesting-depth'.",
          self.max_nesting_depth
        ),
      ));
    }
    Ok(DeserializeContext { serialization: self, depth: enclosing + 1 })
  }

  /// Reads the remaining bytes from a buffer using the serializer identified by `id`.
  ///
  /// A serializer with a buffer interface reads directly at the cursor.
  /// Otherwise the byte-array interface receives the remaining bytes with the
  /// same manifest handling as [`deserialize`](Self::deserialize).
  ///
  /// # Errors
  ///
  /// Returns the error of the serializer, or `NotSerializable` when no
  /// serializer has `id`, no registered type has the name that the serializer
  /// asks for, or the configured nesting depth allows no payload.
  pub fn deserialize_buffer(
    &self,
    buffer: &mut ByteBuffer,
    id: SerializerId,
    manifest: &str,
  ) -> Result<Message, SerializationError> {
    let serializer = self.reader(id, manifest)?;
    let cx = &mut self.next_level(0)?;
    if let Some(serializer) = serializer.as_byte_buffer() {
      return serializer.deserialize_binary_buffer(buffer, manifest, cx);
    }
    Self::read_bytes(serializer, buffer.take_remaining(), manifest, cx)
  }

  fn reader(&self, id: SerializerId, manifest: &str) -> Result<&dyn Serializer, SerializationError> {
    self.registry.get(id).map(|serializer| serializer.as_ref()).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("Cannot find serializer with id [{}] (manifest [{manifest}]).", id.value()),
      )
    })
  }

  fn read_bytes(
    serializer: &dyn Serializer,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match serializer.as_string_manifest() {
      | Some(serializer) => serializer.deserialize_binary_with_manifest(bytes, manifest, cx),
      | None if manifest.is_empty() || !serializer.include_manifest() => serializer.deserialize_binary(bytes, None, cx),
      | None => {
        let ty = cx.serialization.types.by_name(manifest).ok_or_else(|| {
          SerializationError::new(
            SerializationErrorKind::NotSerializable,
            format!(
              "Cannot find manifest class [{manifest}] for serializer with id [{}].",
              serializer.identifier().value()
            ),
          )
        })?;
        serializer.deserialize_binary(bytes, Some(ty), cx)
      },
    }
  }

  fn unbound(name: &str) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::NotSerializable,
      format!("No configured serialization-bindings for class [{name}]"),
    )
  }
}

impl Extension for Serialization {}
