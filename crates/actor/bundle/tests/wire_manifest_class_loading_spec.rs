// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0:
//! `actor-tests/src/test/scala/org/apache/pekko/serialization/WireManifestClassLoadingSpec.scala`
//!
//! A class that Pekko loads by its name is a registered type here. Every case also reads the bytes from a buffer,
//! because `deserializeByteBuffer` gives them to the same method (`Serialization.scala:249-274`).

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  bytes::ByteBuffer,
  message::Message,
  serialization::{
    setup::SerializationSetup, DeserializeContext, SerializableType, SerializationError, SerializationErrorKind,
    SerializationExtension, SerializationSettings, Serializer, SerializerId,
  },
};

use crate::serialization_support::start;

const NO_MANIFEST: &str = "org.apache.pekko.serialization.WireManifestClassLoadingSpec$NoManifestSerializer";
const WITH_MANIFEST: &str = "org.apache.pekko.serialization.WireManifestClassLoadingSpec$WithManifestSerializer";
const UNKNOWN: &str = "com.example.NotOnTheClasspath";

fn bytes_of(message: &Message) -> Vec<u8> {
  message.downcast_ref::<String>().expect("the serializers write texts").clone().into_bytes()
}

fn text_of(bytes: &[u8]) -> String {
  String::from_utf8(bytes.to_vec()).expect("the serializers read texts")
}

/// A plain `Serializer` that does not want a type hint.
struct NoManifestSerializer;

impl Serializer for NoManifestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9911)
  }

  fn class_name(&self) -> &str {
    NO_MANIFEST
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(bytes_of(message))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    assert_eq!(manifest, None, "unexpected type hint");
    Ok(Message::new(text_of(bytes)))
  }
}

/// A plain `Serializer` that does want a type hint.
struct WithManifestSerializer;

impl Serializer for WithManifestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9912)
  }

  fn class_name(&self) -> &str {
    WITH_MANIFEST
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(bytes_of(message))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let hint = manifest.map_or("none", SerializableType::name);
    Ok(Message::new(format!("{}:{hint}", text_of(bytes))))
  }
}

/// Reads the payload `hello` from an array and from a buffer, which must give the same answer.
fn deserialize(serializer_id: i32, manifest: &str) -> Result<String, SerializationError> {
  let factories = SerializationSetup::new(|_| Vec::new())
    .with_named_factory(NO_MANIFEST, |_| Arc::new(NoManifestSerializer))
    .with_named_factory(WITH_MANIFEST, |_| Arc::new(WithManifestSerializer));
  let config = SerializationSettings::default()
    .with_serializer("no-manifest", NO_MANIFEST)
    .with_serializer("with-manifest", WITH_MANIFEST);
  let system =
    start("WireManifestClassLoadingSpec", ActorSystemSetup::empty().with_setup(config).with_setup(factories));
  let serialization = system.extension(&SerializationExtension).expect("the serialization extension");

  let id = SerializerId::new(serializer_id);
  let payload = b"hello";
  let text = |message: Message| message.downcast_ref::<String>().expect("a text").clone();
  let from_array = serialization.deserialize(payload, id, manifest).map(text);
  let mut buffer = ByteBuffer::allocate(payload.len());
  buffer.put_slice(payload).expect("room for the payload");
  buffer.flip();
  assert_eq!(serialization.deserialize_buffer(&mut buffer, id, manifest).map(text), from_array);
  from_array
}

// Deserialization of a wire-supplied manifest: not resolve a class for a serializer that declares includeManifest =
// false (lines 66-71)
#[test]
fn does_not_resolve_a_class_for_a_serializer_without_a_manifest() {
  assert_eq!(deserialize(9911, UNKNOWN), Ok(String::from("hello")));
}

// Deserialization of a wire-supplied manifest: still resolve a class for a serializer that declares includeManifest =
// true (lines 73-76)
#[test]
fn still_resolves_a_class_for_a_serializer_with_a_manifest() {
  assert_eq!(deserialize(9912, "java.lang.String"), Ok(String::from("hello:java.lang.String")));
}

// Deserialization of a wire-supplied manifest: still fail for an unknown manifest class when the serializer wants the
// hint (lines 78-83)
#[test]
fn still_fails_for_an_unknown_manifest_class_when_the_serializer_wants_the_hint() {
  let error = deserialize(9912, UNKNOWN).expect_err("no type has this name");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert!(error.message().contains(UNKNOWN), "{error}");
}
