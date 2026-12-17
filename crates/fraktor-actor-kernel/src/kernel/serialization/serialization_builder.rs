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

//! Resolves configured factories and bindings before publishing the extension.

use alloc::{boxed::Box, collections::BTreeMap, format, string::String, vec::Vec};

use crate::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionError},
  bytes::byte_string::ByteString,
  sync::Arc,
};

use super::{
  boolean_serializer::BooleanSerializer, byte_string_serializer::ByteStringSerializer, int_serializer::IntSerializer,
  long_serializer::LongSerializer, serializer_registry::SerializerRegistry, string_serializer::StringSerializer,
  ByteArraySerializer, SerializableType, SerializableTypes, Serialization, SerializationExtension,
  SerializationSettings, SerializationSetup, Serializer, SerializerDetails, SerializerFactoryContext, SerializerId,
};

type SerializersByAlias = BTreeMap<String, Arc<dyn Serializer>>;
pub(super) type Bindings = Vec<(SerializableType, Arc<dyn Serializer>)>;
// The class name of a built-in serializer, its key in `serialization-identifiers`,
// and how to create it with the configured identifier.
type BuiltIn = (&'static str, &'static str, fn(SerializerId) -> Box<dyn Serializer>);

pub(super) struct SerializationBuilder;

impl SerializationBuilder {
  pub(super) fn build(system: &mut ActorSystem) -> Result<Serialization, ExtensionError> {
    let config = system.setup().get::<SerializationSettings>().cloned().unwrap_or_default();
    let setup = system.setup().get::<SerializationSetup>().cloned();
    let mut types = SerializableTypes::default();
    Self::register_reference_types(&mut types);
    let mut cx = SerializerFactoryContext { system, types: &mut types, settings: &config };

    let details = setup.as_ref().map_or_else(Vec::new, |setup| (setup.create)(&mut cx));
    Self::check_creation(&cx)?;
    let serializers = Self::serializers(&config, setup.as_ref(), &mut cx, &details)?;
    let bindings = Self::bindings(&config, &types, &serializers, details)?;
    let mut registry = SerializerRegistry::new();
    for serializer in serializers.values() {
      registry.register(Arc::clone(serializer))?;
    }
    for (_, serializer) in &bindings {
      if !serializers.values().any(|named| Arc::ptr_eq(named, serializer)) {
        registry.register(Arc::clone(serializer))?;
      }
    }
    Ok(Serialization::new(types, bindings, registry))
  }

  fn serializers(
    config: &SerializationSettings,
    setup: Option<&SerializationSetup>,
    cx: &mut SerializerFactoryContext<'_>,
    details: &[SerializerDetails],
  ) -> Result<SerializersByAlias, ExtensionError> {
    let mut serializers = BTreeMap::new();
    for (alias, name) in &config.serializers {
      let serializer = Self::serializer(config, setup, cx, name)?;
      Self::check_creation(cx)?;
      serializers.insert(alias.clone(), serializer);
    }
    serializers.extend(details.iter().map(|detail| (detail.alias.clone(), Arc::clone(&detail.serializer))));
    Ok(serializers)
  }

  fn serializer(
    config: &SerializationSettings,
    setup: Option<&SerializationSetup>,
    cx: &mut SerializerFactoryContext<'_>,
    name: &str,
  ) -> Result<Arc<dyn Serializer>, ExtensionError> {
    if let Some(serializer) = Self::built_in(config, name)? {
      return Ok(serializer);
    }
    setup
      .and_then(|setup| setup.factories.get(name))
      .map(|factory| factory(cx))
      .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializer factory named [{name}]")))
  }

  // The names that Pekko's `reference.conf` binds, given to the Rust types of
  // the built-in serializers. A type's first name is its canonical name.
  fn register_reference_types(types: &mut SerializableTypes) {
    types.register::<Vec<u8>>("[B");
    types.register::<String>("java.lang.String");
    types.register_abstract(SerializableTypes::BYTE_STRING_ABSTRACT);
    types.register::<ByteString>(SerializableTypes::BYTE_STRING_1C);
    types.register_abstract(SerializableTypes::BYTE_STRING_1);
    types.register_abstract(SerializableTypes::BYTE_STRING_2);
    types.register_abstract(SerializableTypes::BYTE_STRINGS);
    for concrete in [
      SerializableTypes::BYTE_STRING_1C,
      SerializableTypes::BYTE_STRING_1,
      SerializableTypes::BYTE_STRING_2,
      SerializableTypes::BYTE_STRINGS,
    ] {
      types.declare_subclass(concrete, SerializableTypes::BYTE_STRING_ABSTRACT);
    }
    types.register::<i64>("java.lang.Long");
    types.register::<i64>("scala.Long");
    types.register::<i32>("java.lang.Integer");
    types.register::<i32>("scala.Int");
    types.register::<bool>("java.lang.Boolean");
    types.register::<bool>("scala.Boolean");
  }

  // A built-in serializer, with its identifier read from
  // `serialization-identifiers` by the key it uses in Pekko.
  fn built_in(config: &SerializationSettings, name: &str) -> Result<Option<Arc<dyn Serializer>>, ExtensionError> {
    let built_ins: [BuiltIn; 6] = [
      (ByteArraySerializer::NAME, ByteArraySerializer::NAME, |id| Box::new(ByteArraySerializer::new(id))),
      (LongSerializer::NAME, LongSerializer::IDENTIFIER_KEY, |id| Box::new(LongSerializer::new(id))),
      (IntSerializer::NAME, IntSerializer::IDENTIFIER_KEY, |id| Box::new(IntSerializer::new(id))),
      (StringSerializer::NAME, StringSerializer::IDENTIFIER_KEY, |id| Box::new(StringSerializer::new(id))),
      (ByteStringSerializer::NAME, ByteStringSerializer::IDENTIFIER_KEY, |id| Box::new(ByteStringSerializer::new(id))),
      (BooleanSerializer::NAME, BooleanSerializer::IDENTIFIER_KEY, |id| Box::new(BooleanSerializer::new(id))),
    ];
    let Some((_, key, create)) = built_ins.into_iter().find(|(class, _, _)| *class == name) else {
      return Ok(None);
    };
    let id = config.identifier(key).ok_or_else(|| {
      ExtensionError::new(
        "ConfigException$Missing",
        format!("No configuration setting found for key 'pekko.actor.serialization-identifiers.\"{key}\"'"),
      )
    })?;
    Ok(Some(Arc::from(create(id))))
  }

  fn bindings(
    config: &SerializationSettings,
    types: &SerializableTypes,
    serializers: &SerializersByAlias,
    details: Vec<SerializerDetails>,
  ) -> Result<Bindings, ExtensionError> {
    let mut bindings = Vec::new();
    for (name, alias) in &config.bindings {
      if alias == "none" {
        continue;
      }
      let ty = types
        .by_name(name)
        .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializable type named [{name}]")))?;
      let serializer = serializers.get(alias).ok_or_else(|| {
        ExtensionError::new("IllegalArgumentException", format!("No serializer with alias [{alias}]"))
      })?;
      bindings.push((ty.clone(), Arc::clone(serializer)));
    }
    for detail in details {
      for ty in detail.use_for {
        let name = ty.name();
        if types.by_name(name) != Some(&ty) {
          return Err(ExtensionError::new(
            "IllegalArgumentException",
            format!("No matching registered type for direct binding [{name}]. Register it in SerializerFactoryContext::types."),
          ));
        }
        bindings.push((ty, Arc::clone(&detail.serializer)));
      }
    }
    Ok(Self::sort_bindings(bindings, types))
  }

  // Orders bindings so subtypes always precede their supertypes, matching
  // Pekko's `Serialization.sort` (`Serialization.scala:510-523`).
  fn sort_bindings(bindings: Bindings, types: &SerializableTypes) -> Bindings {
    let mut sorted: Bindings = Vec::with_capacity(bindings.len());
    for entry in bindings {
      let position = sorted.iter().position(|(existing, _)| {
        types.is_assignable_from(existing, &entry.0)
          && (existing.name == entry.0.name || !types.is_assignable_from(&entry.0, existing))
      });
      match position {
        | Some(index) => sorted.insert(index, entry),
        | None => sorted.push(entry),
      }
    }
    sorted
  }

  fn check_creation(cx: &SerializerFactoryContext<'_>) -> Result<(), ExtensionError> {
    cx.system.extension_creation_failure(&SerializationExtension).map_or(Ok(()), Err)
  }
}
