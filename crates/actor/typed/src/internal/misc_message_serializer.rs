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

//! Serializer for typed [`ActorRef`] values.

use alloc::{borrow::Cow, boxed::Box, format, string::String, vec::Vec};
use core::{any::Any, convert::Infallible};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::WeakActorSystem,
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
};

use crate::actor_ref::{ActorRef, ActorRefResolver};

/// Serializes typed [`ActorRef`] handles via [`ActorRefResolver`].
///
/// Mirrors `org.apache.pekko.actor.typed.internal.MiscMessageSerializer`
/// (`MiscMessageSerializer.scala:26-50`).
pub(crate) struct MiscMessageSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
}

impl MiscMessageSerializer {
  pub(crate) const NAME: &'static str = "org.apache.pekko.actor.typed.internal.MiscMessageSerializer";
  pub(crate) const DEFAULT_ID: SerializerId = SerializerId::new(24);
  const ACTOR_REF_MANIFEST: &'static str = "a";

  pub(crate) fn new(system: WeakActorSystem, identifier: SerializerId) -> Self {
    Self { system, identifier }
  }

  fn is_actor_ref(message: &Message) -> bool {
    message.downcast_ref::<ActorRef<Box<dyn Any + Send>>>().is_some()
      || message.downcast_ref::<ActorRef<Infallible>>().is_some()
  }

  fn serialize_actor_ref(&self, message: &Message) -> Option<Vec<u8>> {
    let resolver = ActorRefResolver::for_system(&self.system);
    if let Some(reference) = message.downcast_ref::<ActorRef<Box<dyn Any + Send>>>() {
      return Some(resolver.to_serialization_format(reference).into_bytes());
    }
    if let Some(reference) = message.downcast_ref::<ActorRef<Infallible>>() {
      return Some(resolver.to_serialization_format(reference).into_bytes());
    }
    None
  }
}

impl Serializer for MiscMessageSerializer {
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
    self.serialize_actor_ref(message).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Cannot serialize object of type [{}] in [{}]", message.payload_type_name(), Self::NAME),
      )
    })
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

impl SerializerWithStringManifest for MiscMessageSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    if Self::is_actor_ref(message) {
      Cow::Borrowed(Self::ACTOR_REF_MANIFEST)
    } else {
      panic!("Can't serialize object of type {} in [{}]", message.payload_type_name(), Self::NAME);
    }
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if manifest != Self::ACTOR_REF_MANIFEST {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("Unimplemented deserialization of message with manifest [{manifest}] in [{}]", Self::NAME),
      ));
    }
    let serialized = String::from_utf8_lossy(bytes);
    let resolver = ActorRefResolver::for_system(&self.system);
    let reference = resolver.resolve_actor_ref::<Box<dyn Any + Send>>(&serialized);
    Ok(Message::new(reference))
  }
}
