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

//! Serializer for typed [`ServiceKey`] values.

use alloc::{borrow::Cow, boxed::Box, format, string::String, vec::Vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
};

use crate::receptionist::{ServiceKey, ServiceKeyId};

/// Serializes typed [`ServiceKey`] handles as UTF-8 ID bytes with the protocol
/// name as the string manifest.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.receptionist.ServiceKeySerializer`
/// (`ServiceKeySerializer.scala:25-40`).
pub(crate) struct ServiceKeySerializer {
  identifier: SerializerId,
}

impl ServiceKeySerializer {
  pub(crate) const NAME: &'static str = "org.apache.pekko.actor.typed.internal.receptionist.ServiceKeySerializer";
  pub(crate) const DEFAULT_ID: SerializerId = SerializerId::new(26);

  pub(crate) const fn new(identifier: SerializerId) -> Self {
    Self { identifier }
  }

  fn key_identity(message: &Message) -> Option<&ServiceKeyId> {
    if let Some(key) = message.downcast_ref::<ServiceKey<Box<dyn Any + Send>>>() {
      return Some(key.identity());
    }
    message.downcast_ref::<ServiceKeyId>()
  }
}

impl Serializer for ServiceKeySerializer {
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
    let identity = Self::key_identity(message).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Cannot serialize object of type [{}] in [{}]", message.payload_type_name(), Self::NAME),
      )
    })?;
    Ok(identity.id().as_bytes().to_vec())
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

impl SerializerWithStringManifest for ServiceKeySerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    let Some(identity) = Self::key_identity(message) else {
      panic!("Can't serialize object of type {} in [{}]", message.payload_type_name(), Self::NAME);
    };
    Cow::Owned(String::from(identity.protocol_name()))
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let id = String::from_utf8_lossy(bytes);
    let key = ServiceKey::from_identity(ServiceKeyId::from_parts(&id, manifest));
    Ok(Message::new(key))
  }
}
