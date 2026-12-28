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

//! `ProtobufSerializer` (`ProtobufSerializer.scala:108-217`).

use alloc::{
  borrow::Cow,
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker},
  },
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationExtension, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::allow_list::{ClassStanding, ManifestClass, ParseVerdict};

use super::{
  super::{actor_ref_format::ActorRefFormat, actor_ref_resolve_caches::ActorRefResolveCachesId},
  protobuf_serializer_error::ProtobufSerializerError,
  protobuf_type::ProtobufType,
  ProtobufTypeRegistry,
};
use crate::kernel::control::ControlPayload;

/// Wire serializer of Protobuf messages (`serializer id = 2`).
///
/// Mirrors `org.apache.pekko.remote.serialization.ProtobufSerializer`. The manifest is the name that
/// the type has in the [`ProtobufTypeRegistry`]. The bytes of a message reach the parser of that type
/// only when the type is allowed; every other manifest is an error.
///
/// Pekko's serializer gets the class of the manifest from `Serialization`, which passes no class here.
/// So this one takes the manifest as text and looks the class up itself, with the same errors.
pub struct ProtobufSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  registry: ProtobufTypeRegistry,
  // The places in the registry, by manifest.
  manifests: BTreeMap<String, usize>,
  // Pekko keeps the parser of a class once the class has passed the allow list, and a refused class is
  // checked again each time (`ProtobufSerializer.scala:135-144`).
  admitted: Vec<AtomicBool>,
}

impl ProtobufSerializer {
  /// Default Pekko wire identifier (`2`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(2);
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.ProtobufSerializer";

  /// Creates a serializer for the messages of `system` whose types are in `registry`.
  #[must_use]
  pub fn new(system: WeakActorSystem, identifier: SerializerId, registry: ProtobufTypeRegistry) -> Self {
    let names = registry.types().iter().map(|registered| registered.name().to_string());
    let manifests = names.enumerate().map(|(place, name)| (name, place)).collect();
    let admitted = registry.types().iter().map(|_| AtomicBool::new(false)).collect();
    Self { system, identifier, registry, manifests, admitted }
  }

  /// Writes `reference` as the Protobuf message `WireFormats.ActorRefData`, for a serializer whose own
  /// messages have actor references in them (`ProtobufSerializer.scala:91-97`).
  ///
  /// `default_address` is the address at which peers reach `system`. A reference to an actor of this
  /// system is written with it. `noSender` is written as an empty path.
  ///
  /// # Panics
  ///
  /// Panics when the system has already been dropped.
  #[must_use]
  pub fn serialize_actor_ref(
    system: &WeakActorSystem,
    default_address: Option<&Address>,
    reference: &ActorRef,
  ) -> Vec<u8> {
    ActorRefFormat::new(system, default_address, None).encode(reference)
  }

  /// Resolves the reference that the Protobuf message `WireFormats.ActorRefData` names
  /// (`ProtobufSerializer.scala:99-105`).
  ///
  /// `default_address` is the address that the serializers of remoting were set up with. The path is then
  /// resolved through the cache that they use (`RemoteActorRefProvider.scala:573-582`). A path that names
  /// nothing leads to dead letters.
  ///
  /// # Errors
  ///
  /// Returns an error when `bytes` is no Protobuf message or has no path.
  ///
  /// # Panics
  ///
  /// Panics when the system has already been dropped.
  pub fn deserialize_actor_ref(
    system: &WeakActorSystem,
    default_address: Option<&Address>,
    bytes: &[u8],
  ) -> Result<ActorRef, SerializationError> {
    // Without the serializers of remoting there is no cache, as before the start of Pekko's provider.
    let caches = system.extension(&ActorRefResolveCachesId::new(default_address.cloned())).ok();
    ActorRefFormat::new(system, default_address, caches.as_deref()).decode(&ControlPayload::Message(bytes))
  }

  fn writer(&self, message: &Message) -> Result<&ProtobufType, ProtobufSerializerError> {
    let mut types = self.registry.types().iter();
    types
      .find(|registered| registered.has(message))
      .ok_or_else(|| ProtobufSerializerError::NoWriter { class: message.payload_type_name().to_string() })
  }

  /// Returns the type that reads the bytes of `manifest`, which must be allowed.
  fn parser(&self, manifest: Option<&str>) -> Result<&ProtobufType, ProtobufSerializerError> {
    let name = manifest.unwrap_or_default();
    let registered = self.manifests.get(name).map(|place| (&self.registry.types()[*place], &self.admitted[*place]));
    // The registry and the bindings never change, so the flag guards no other memory.
    if let Some((parser, _)) = registered.filter(|(_, admitted)| admitted.load(Ordering::Relaxed)) {
      return Ok(parser);
    }
    let class = manifest.map_or(ManifestClass::Absent, |name| self.class_named(name, registered.map(|(ty, _)| ty)));
    let refusal = match ParseVerdict::of(class, registered.is_some()) {
      | ParseVerdict::Parses => {
        if let Some((parser, admitted)) = registered {
          admitted.store(true, Ordering::Relaxed);
          return Ok(parser);
        }
        ProtobufSerializerError::NoParser { class: name.to_string() }
      },
      | ParseVerdict::NoParser => ProtobufSerializerError::NoParser { class: name.to_string() },
      | ParseVerdict::NoManifest => ProtobufSerializerError::NoManifest,
      | ParseVerdict::UnknownClass => {
        ProtobufSerializerError::UnknownClass { manifest: name.to_string(), identifier: self.identifier }
      },
      | ParseVerdict::NotAllowed => {
        let refusal = ProtobufSerializerError::NotAllowed { class: name.to_string() };
        self.warn(&refusal);
        refusal
      },
    };
    Err(refusal)
  }

  /// Finds the class `name` and what allows it (`ProtobufSerializer.scala:194-216`).
  fn class_named(&self, name: &str, registered: Option<&ProtobufType>) -> ManifestClass {
    // The serializer is a part of the extension, so it can ask for it only now. Without it nothing is bound.
    let serialization = self.system.extension(&SerializationExtension).ok();
    let class = serialization.as_ref().and_then(|serialization| serialization.types().by_name(name));
    if class.is_none() && registered.is_none() {
      return ManifestClass::Unknown;
    }
    let bound =
      serialization.as_ref().zip(class).and_then(|(serialization, class)| serialization.serializer_for(class).ok());
    let parents = registered.map_or([].as_slice(), ProtobufType::parents);
    ManifestClass::Known(ClassStanding {
      is_listed: self.registry.is_allowed_name(name),
      has_listed_parent: parents.iter().any(|parent| self.registry.is_allowed_name(parent)),
      is_bound: bound.is_some_and(|serializer| serializer.class_name() == Self::NAME),
    })
  }

  fn warn(&self, error: &ProtobufSerializerError) {
    if let Some(events) = self.system.event_stream() {
      LogMarkerAdapter::new(events, Self::NAME, LogClass::new(0)).log_with_marker(
        LogMarker::security(),
        LogLevel::Warning,
        "{}",
        &[error],
      );
    }
  }
}

impl Serializer for ProtobufSerializer {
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
    Ok(self.writer(message)?.write(message)?)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(self.parser(manifest.map(SerializableType::name))?.parse(bytes)?)
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for ProtobufSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    self.try_manifest(message).unwrap_or_else(|error| panic!("{error}"))
  }

  fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError> {
    Ok(Cow::Owned(self.writer(message)?.name().to_string()))
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(self.parser(Some(manifest).filter(|name| !name.is_empty()))?.parse(bytes)?)
  }
}
