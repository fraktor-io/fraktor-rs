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

//! The typed inputs to serialization configuration.

use alloc::{string::String, vec::Vec};

use crate::kernel::actor::setup::Setup;

use super::{
  primitive_serializers::{BooleanSerializer, ByteStringSerializer, IntSerializer, LongSerializer, StringSerializer},
  serializer_lookup::DisabledJavaSerializer,
  ByteArraySerializer, SerializableTypes, SerializerId,
};

// The `serializers` section of Pekko's `reference.conf`.
const REFERENCE_SERIALIZERS: [(&str, &str); 7] = [
  ("java", DisabledJavaSerializer::JAVA_NAME),
  ("bytes", ByteArraySerializer::NAME),
  ("primitive-long", LongSerializer::NAME),
  ("primitive-int", IntSerializer::NAME),
  ("primitive-string", StringSerializer::NAME),
  ("primitive-bytestring", ByteStringSerializer::NAME),
  ("primitive-boolean", BooleanSerializer::NAME),
];

// The `serialization-bindings` section of Pekko's `reference.conf`, in its
// order.
const REFERENCE_BINDINGS: [(&str, &str); 13] = [
  ("[B", "bytes"),
  (SerializableTypes::SERIALIZABLE, "java"),
  ("java.lang.String", "primitive-string"),
  ("org.apache.pekko.util.ByteString$ByteString1C", "primitive-bytestring"),
  ("org.apache.pekko.util.ByteString$ByteString1", "primitive-bytestring"),
  ("org.apache.pekko.util.ByteString$ByteString2", "primitive-bytestring"),
  ("org.apache.pekko.util.ByteString$ByteStrings", "primitive-bytestring"),
  ("java.lang.Long", "primitive-long"),
  ("scala.Long", "primitive-long"),
  ("java.lang.Integer", "primitive-int"),
  ("scala.Int", "primitive-int"),
  ("java.lang.Boolean", "primitive-boolean"),
  ("scala.Boolean", "primitive-boolean"),
];

// The `serialization-identifiers` section of Pekko's `reference.conf`.
const REFERENCE_IDENTIFIERS: [(&str, SerializerId); 7] = [
  (DisabledJavaSerializer::JAVA_NAME, SerializerId::JAVA),
  (ByteArraySerializer::NAME, SerializerId::BYTES),
  (LongSerializer::IDENTIFIER_KEY, SerializerId::PRIMITIVE_LONG),
  (IntSerializer::IDENTIFIER_KEY, SerializerId::PRIMITIVE_INT),
  (StringSerializer::IDENTIFIER_KEY, SerializerId::PRIMITIVE_STRING),
  (ByteStringSerializer::IDENTIFIER_KEY, SerializerId::PRIMITIVE_BYTESTRING),
  (BooleanSerializer::IDENTIFIER_KEY, SerializerId::PRIMITIVE_BOOLEAN),
];

// The `no-serialization-verification-needed-class-prefix` of Pekko's
// `reference.conf`, and what stands for it in Rust: the paths of fraktor's own
// crates, whose types have a Pekko name only when something registers one.
const REFERENCE_NO_VERIFICATION_PREFIXES: [&str; 2] = ["org.apache.pekko.", SerializationSettings::LIBRARY_PREFIX];

/// Maps serializer aliases to factories and message type names to aliases.
#[derive(Clone, Debug)]
pub struct SerializationSettings {
  pub(super) serializers: Vec<(String, String)>,
  pub(super) bindings: Vec<(String, String)>,
  identifiers: Vec<(String, SerializerId)>,
  pub(super) max_nesting_depth: u32,
  pub(super) max_decompressed_size: i64,
  pub(super) warn_about_java_serializer_usage: bool,
  pub(super) warn_on_no_serialization_verification: bool,
  serialize_messages: bool,
  serialize_creators: bool,
  no_verification_prefixes: Vec<String>,
}

impl SerializationSettings {
  /// The default of `pekko.actor.serialization-max-nesting-depth`.
  pub const DEFAULT_MAX_NESTING_DEPTH: u32 = 32;

  /// The default of `pekko.serialization.max-decompressed-size`, which is `unlimited`.
  pub const DEFAULT_MAX_DECOMPRESSED_SIZE: i64 = -1;

  // The Rust paths of the types that fraktor itself provides start with it.
  pub(crate) const LIBRARY_PREFIX: &'static str = "fraktor_";

  /// Sets whether every message sent to a local actor is serialized and read
  /// back first (`pekko.actor.serialize-messages`). It is off by default and
  /// only meant for tests.
  ///
  /// The actor gets the message that was read back. A message that cannot make
  /// the round trip is not delivered, and the event stream gets an error whose
  /// cause is a [`SerializationCheckFailed`](super::verification::SerializationCheckFailed).
  pub const fn with_serialize_messages(mut self, serialize_messages: bool) -> Self {
    self.serialize_messages = serialize_messages;
    self
  }

  /// Sets `pekko.actor.serialize-creators`, which is off by default.
  ///
  /// The setting is only kept. Pekko serializes the arguments that a `Props(classOf[..], args)`
  /// holds (`actor/dungeon/Children.scala:284-306`). A [`Props`](crate::kernel::actor::Props) holds
  /// a closure and no arguments, so there is nothing to verify.
  pub const fn with_serialize_creators(mut self, serialize_creators: bool) -> Self {
    self.serialize_creators = serialize_creators;
    self
  }

  /// Sets the prefixes of the types that are never verified
  /// (`pekko.actor.no-serialization-verification-needed-class-prefix`).
  ///
  /// A prefix is compared with the registered name of a message type and with
  /// its Rust path. The defaults, `org.apache.pekko.` and `fraktor_`, exempt
  /// the messages of the library.
  pub fn with_no_verification_prefixes(mut self, prefixes: &[&str]) -> Self {
    self.no_verification_prefixes = prefixes.iter().map(|prefix| String::from(*prefix)).collect();
    self
  }

  /// Returns whether messages are serialized and read back before delivery.
  pub const fn serialize_messages(&self) -> bool {
    self.serialize_messages
  }

  /// Returns the value of `pekko.actor.serialize-creators`. See
  /// [`with_serialize_creators`](Self::with_serialize_creators).
  pub const fn serialize_creators(&self) -> bool {
    self.serialize_creators
  }

  /// Returns the prefixes of the types that are never verified.
  pub fn no_verification_prefixes(&self) -> &[String] {
    &self.no_verification_prefixes
  }

  /// Sets how deep payloads may enclose payloads when a message is read
  /// (`pekko.actor.serialization-max-nesting-depth`).
  pub const fn with_max_nesting_depth(mut self, max_nesting_depth: u32) -> Self {
    self.max_nesting_depth = max_nesting_depth;
    self
  }

  /// Sets how many bytes a compressed payload may expand to when a serializer decompresses it
  /// (`pekko.serialization.max-decompressed-size`). A negative number means no limit.
  pub const fn with_max_decompressed_size(mut self, max_decompressed_size: i64) -> Self {
    self.max_decompressed_size = max_decompressed_size;
    self
  }

  /// Sets whether the log warns of a class that the Java serializer takes
  /// (`pekko.actor.warn-about-java-serializer-usage`), which is the default.
  pub const fn with_warn_about_java_serializer_usage(mut self, enabled: bool) -> Self {
    self.warn_about_java_serializer_usage = enabled;
    self
  }

  /// Sets whether that warning is also given for a subtype of
  /// `org.apache.pekko.actor.NoSerializationVerificationNeeded`
  /// (`pekko.actor.warn-on-no-serialization-verification`), which is the default.
  pub const fn with_warn_on_no_serialization_verification(mut self, enabled: bool) -> Self {
    self.warn_on_no_serialization_verification = enabled;
    self
  }

  /// Sets the factory name for a serializer alias.
  pub fn with_serializer(mut self, alias: &str, factory_name: &str) -> Self {
    Self::set(&mut self.serializers, alias, factory_name);
    self
  }

  /// Sets the serializer alias for a type name. The alias `"none"` removes the binding.
  pub fn with_binding(mut self, type_name: &str, alias: &str) -> Self {
    Self::set(&mut self.bindings, type_name, alias);
    self
  }

  /// Sets the wire identifier under a key of `serialization-identifiers`.
  ///
  /// The built-in byte-array serializer reads the key of its class name and
  /// each primitive serializer reads its key such as `"primitive-long"`.
  pub fn with_identifier(mut self, key: &str, id: SerializerId) -> Self {
    if let Some((_, existing)) = self.identifiers.iter_mut().find(|(name, _)| name == key) {
      *existing = id;
    } else {
      self.identifiers.push((String::from(key), id));
    }
    self
  }

  pub(super) fn identifier(&self, key: &str) -> Option<SerializerId> {
    self.identifiers.iter().find(|(name, _)| name == key).map(|(_, id)| *id)
  }

  pub(super) fn binding(&self, type_name: &str) -> Option<&str> {
    self.bindings.iter().find(|(name, _)| name == type_name).map(|(_, alias)| alias.as_str())
  }

  fn entries(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    rows.iter().map(|(key, value)| (String::from(*key), String::from(*value))).collect()
  }

  pub(super) fn set(entries: &mut Vec<(String, String)>, key: &str, value: &str) {
    if let Some((_, existing)) = entries.iter_mut().find(|(name, _)| name == key) {
      *existing = String::from(value);
    } else {
      entries.push((String::from(key), String::from(value)));
    }
  }
}

impl Default for SerializationSettings {
  fn default() -> Self {
    Self {
      serializers: Self::entries(&REFERENCE_SERIALIZERS),
      bindings: Self::entries(&REFERENCE_BINDINGS),
      identifiers: REFERENCE_IDENTIFIERS.iter().map(|(key, id)| (String::from(*key), *id)).collect(),
      max_nesting_depth: Self::DEFAULT_MAX_NESTING_DEPTH,
      max_decompressed_size: Self::DEFAULT_MAX_DECOMPRESSED_SIZE,
      warn_about_java_serializer_usage: true,
      warn_on_no_serialization_verification: true,
      serialize_messages: false,
      serialize_creators: false,
      no_verification_prefixes: REFERENCE_NO_VERIFICATION_PREFIXES.map(String::from).to_vec(),
    }
  }
}

impl Setup for SerializationSettings {}
