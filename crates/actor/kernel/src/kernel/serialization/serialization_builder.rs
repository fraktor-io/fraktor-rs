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
  actor::{
    actor_system::ActorSystem,
    extension::ExtensionError,
    logging::{Debug, Error, Info, LogLevel, LogPublisher, Warning},
  },
  bytes::byte_string::ByteString,
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};

use super::{
  primitive_serializers::{BooleanSerializer, ByteStringSerializer, IntSerializer, LongSerializer, StringSerializer},
  serializer_lookup::{Bindings, DisabledJavaSerializer, SerializerLookup},
  serializer_registry::SerializerRegistry,
  setup::{SerializationSetup, SerializationSetupError, SerializerDetails, SerializerFactoryContext},
  ByteArraySerializer, SerializableTypes, Serialization, SerializationExtension, SerializationSettings, Serializer,
  SerializerId,
};

type SerializersByAlias = DropOneByOne<BTreeMap<String, Arc<dyn Serializer>>>;
// The class name of a built-in serializer, its key in `serialization-identifiers`,
// and how to create it with the configured identifier.
type BuiltIn = (&'static str, &'static str, fn(SerializerId) -> Box<dyn Serializer>);

const REPLACING_JAVA: &str = "Replacing JavaSerializer with DisabledJavaSerializer, due to \
                              `pekko.actor.allow-java-serialization = off`.";

pub(super) struct SerializationBuilder;

impl SerializationBuilder {
  pub(super) fn build(system: &mut ActorSystem) -> Result<Serialization, ExtensionError> {
    let config = system.setup().get::<SerializationSettings>().cloned().unwrap_or_default();
    let setup = system.setup().get::<SerializationSetup>().cloned();
    let log = LogPublisher::for_system(system, "org.apache.pekko.serialization.Serialization");
    let mut types = SerializableTypes::default();
    Self::register_reference_types(&mut types);
    let mut cx =
      SerializerFactoryContext { system, types: &mut types, settings: &config, reference_bindings: Vec::new() };

    let details = setup.as_ref().map_or_else(DropOneByOne::default, |setup| setup.create(&mut cx));
    Self::check_creation(&cx)?;
    let serializers = Self::serializers(&config, setup.as_ref(), &mut cx, &details, &log)?;
    let rows = config.bindings.iter().chain(&cx.reference_bindings);
    let bindings = Self::bindings(rows, cx.types, &serializers, details)?;
    let lookup = SerializerLookup::new(bindings, &config, log);
    let mut registry = SerializerRegistry::new();
    for serializer in serializers.values() {
      registry.register(Arc::clone(serializer))?;
    }
    for (_, serializer) in lookup.bindings() {
      if !serializers.values().any(|named| Arc::ptr_eq(named, serializer)) {
        registry.register(Arc::clone(serializer))?;
      }
    }
    Ok(Serialization::new(types, lookup, registry, config.max_nesting_depth))
  }

  fn serializers(
    config: &SerializationSettings,
    setup: Option<&SerializationSetup>,
    cx: &mut SerializerFactoryContext<'_>,
    details: &[SerializerDetails],
    log: &LogPublisher,
  ) -> Result<SerializersByAlias, ExtensionError> {
    let mut serializers = SerializersByAlias::default();
    let mut java = None;
    for (alias, name) in &config.serializers {
      let serializer = if name == DisabledJavaSerializer::JAVA_NAME {
        log.log::<&str>(LogLevel::Debug, REPLACING_JAVA, &[]);
        Self::disabled_java(config, cx.system, &mut java)?
      } else {
        Self::serializer(config, setup, cx, name)?
      };
      Self::check_creation(cx)?;
      serializers.insert(alias.clone(), serializer);
    }
    for detail in details {
      // A serializer of the settings with the same alias goes here, and a panic of its drop stays inside.
      drop(DropOneByOne(serializers.insert(detail.alias.clone(), Arc::clone(&detail.serializer))));
    }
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
      .and_then(|setup| setup.named_factory(name))
      .map(|factory| factory(cx))
      .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializer factory named [{name}]")))
  }

  // Two aliases share one instance, because Pekko's two are equal (`Serializer.scala:379`).
  fn disabled_java(
    config: &SerializationSettings,
    system: &ActorSystem,
    java: &mut Option<Arc<dyn Serializer>>,
  ) -> Result<Arc<dyn Serializer>, ExtensionError> {
    if let Some(java) = java {
      return Ok(Arc::clone(java));
    }
    let id = Self::identifier(config, DisabledJavaSerializer::JAVA_NAME)?;
    let created: Arc<dyn Serializer> =
      Arc::from(Box::new(DisabledJavaSerializer::new(system, id)) as Box<dyn Serializer>);
    Ok(Arc::clone(java.insert(created)))
  }

  // The names that Pekko's `reference.conf` binds, given to the Rust types of
  // the built-in serializers. A type's first name is its canonical name.
  fn register_reference_types(types: &mut SerializableTypes) {
    types.register::<Vec<u8>>("[B");
    types.register_abstract(SerializableTypes::SERIALIZABLE);
    types.register_abstract(SerializableTypes::NO_VERIFICATION_NEEDED);
    types.register::<String>("java.lang.String");
    types.register::<ByteString>(SerializableTypes::BYTE_STRING_ABSTRACT);
    for concrete in [
      SerializableTypes::BYTE_STRING_1C,
      SerializableTypes::BYTE_STRING_1,
      SerializableTypes::BYTE_STRING_2,
      SerializableTypes::BYTE_STRINGS,
    ] {
      types.register_abstract(concrete);
      types.declare_subclass(concrete, SerializableTypes::BYTE_STRING_ABSTRACT);
    }
    types.set_primary_name::<ByteString>(SerializableTypes::BYTE_STRING_1C);
    types.register::<i64>("java.lang.Long");
    types.register::<i64>("scala.Long");
    types.register::<i32>("java.lang.Integer");
    types.register::<i32>("scala.Int");
    types.register::<bool>("java.lang.Boolean");
    types.register::<bool>("scala.Boolean");
    Self::register_log_events(types);
  }

  // The log events, so that a binding can name `Logging$LogEvent` as in Pekko, where each is a case
  // class and `LogEvent` has the marker (`Logging.scala:736`).
  fn register_log_events(types: &mut SerializableTypes) {
    const LOG_EVENT: &str = "org.apache.pekko.event.Logging$LogEvent";
    types.register_abstract(LOG_EVENT);
    types.declare_subclass(LOG_EVENT, SerializableTypes::NO_VERIFICATION_NEEDED);
    let events = [
      types.register::<Error>("org.apache.pekko.event.Logging$Error"),
      types.register::<Warning>("org.apache.pekko.event.Logging$Warning"),
      types.register::<Info>("org.apache.pekko.event.Logging$Info"),
      types.register::<Debug>("org.apache.pekko.event.Logging$Debug"),
    ];
    for event in events {
      types.declare_subclass(event.name(), LOG_EVENT);
      types.declare_subclass(event.name(), SerializableTypes::SERIALIZABLE);
    }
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
    Ok(Some(Arc::from(create(Self::identifier(config, key)?))))
  }

  fn identifier(config: &SerializationSettings, key: &str) -> Result<SerializerId, ExtensionError> {
    config.identifier(key).ok_or_else(|| {
      ExtensionError::new(
        "ConfigException$Missing",
        format!("No configuration setting found for key 'pekko.actor.serialization-identifiers.\"{key}\"'"),
      )
    })
  }

  fn bindings<'a>(
    rows: impl Iterator<Item = &'a (String, String)>,
    types: &SerializableTypes,
    serializers: &SerializersByAlias,
    details: DropOneByOne<Vec<SerializerDetails>>,
  ) -> Result<Bindings, ExtensionError> {
    let mut bindings = Bindings::default();
    for (name, alias) in rows {
      if alias == "none" {
        continue;
      }
      let ty = types
        .by_name(name)
        .ok_or_else(|| ExtensionError::new("ClassNotFoundException", format!("No serializable type named [{name}]")))?;
      let serializer = serializers.get(alias).ok_or_else(|| SerializationSetupError::UnknownAlias(alias.clone()))?;
      bindings.push((ty.clone(), Arc::clone(serializer)));
    }
    for detail in details {
      for ty in detail.use_for {
        let name = ty.name();
        if types.by_name(name) != Some(&ty) {
          return Err(SerializationSetupError::UnregisteredType(String::from(name)).into());
        }
        bindings.push((ty, Arc::clone(&detail.serializer)));
      }
    }
    Ok(Self::sort_bindings(bindings, types))
  }

  // Orders bindings so subtypes always precede their supertypes, matching
  // Pekko's `Serialization.sort` (`Serialization.scala:510-523`).
  fn sort_bindings(bindings: Bindings, types: &SerializableTypes) -> Bindings {
    let mut sorted: Bindings = DropOneByOne(Vec::with_capacity(bindings.len()));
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
