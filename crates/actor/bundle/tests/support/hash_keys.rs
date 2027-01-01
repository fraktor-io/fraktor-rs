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

//! Hash keys that are neither bytes nor strings, and a system whose serializer knows some of them.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::serialization::setup::{SerializationSetup, SerializerDetails};
use fraktor_actor_kernel::kernel::serialization::{
  DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
};

/// The `MsgKey` of `ConsistentHashingRouterSpec.scala:63`. Pekko writes it with the Java serializer,
/// and a serializer of the test writes it here.
pub struct MsgKey {
  pub name: String,
}

impl MsgKey {
  pub fn new(name: impl Into<String>) -> Self {
    Self { name: name.into() }
  }

  /// The bytes that the serializer writes for the key with `name`.
  pub fn wire_bytes(name: &str) -> Vec<u8> {
    [b"MsgKey:", name.as_bytes()].concat()
  }
}

/// A key that the serializer answers with an error.
pub struct RefusedKey;

/// A key that the serializer panics for.
pub struct PanickingKey;

/// A key that no serializer is bound to.
pub struct UnboundKey;

struct KeySerializer;

impl Serializer for KeySerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3564)
  }

  fn class_name(&self) -> &str {
    "test.KeySerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    if let Some(key) = message.downcast_ref::<MsgKey>() {
      return Ok(MsgKey::wire_bytes(&key.name));
    }
    assert!(!message.is::<PanickingKey>(), "the serializer broke down");
    Err(SerializationError::new(SerializationErrorKind::Other, "the serializer refuses the key"))
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::Other, "nobody reads a hash key"))
  }
}

/// Returns `setup` with the serializer bound to every key of this file but [`UnboundKey`].
pub fn with_key_serializer(setup: ActorSystemSetup) -> ActorSystemSetup {
  setup.with_setup(SerializationSetup::new(|cx| {
    let keys = vec![
      cx.types().register::<MsgKey>("test.MsgKey"),
      cx.types().register::<RefusedKey>("test.RefusedKey"),
      cx.types().register::<PanickingKey>("test.PanickingKey"),
    ];
    vec![SerializerDetails::new("hash-keys", Arc::new(KeySerializer), keys)]
  }))
}
