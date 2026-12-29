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

// The `serialization-identifiers` section of
// actor/src/main/resources/reference.conf:887-896, which Pekko's
// `BaseSerializer.identifierFromConfig` (Serializer.scala:289-295) reads by a
// serializer's class name or by a key such as `primitive-long`.

use std::sync::Arc;

use crate::serialization_support::{serializer, start, startup_failure};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::SerializationSetup, Serialization, SerializationExtension, SerializationSettings, SerializerId, Serializers,
  },
};

const BYTE_ARRAY: &str = "org.apache.pekko.serialization.ByteArraySerializer";
const CONFIGURED: &str = "example.ConfiguredSerializer";

fn extension(system: &ActorSystem) -> Arc<Serialization> {
  system.extension(&SerializationExtension).expect("the library extension is loaded at startup")
}

#[test]
fn configured_identifiers_replace_the_reference_ids() {
  let settings = SerializationSettings::default()
    .with_identifier("primitive-long", SerializerId::new(118))
    .with_identifier(BYTE_ARRAY, SerializerId::new(104));
  let serialization = extension(&start("ConfiguredIdentifiers", ActorSystemSetup::empty().with_setup(settings)));

  let long = serialization.find_serializer_for(&Message::new(7_i64)).unwrap();
  assert_eq!(long.identifier(), SerializerId::new(118));
  assert_eq!(long.class_name(), "org.apache.pekko.serialization.LongSerializer");
  assert!(Arc::ptr_eq(&long, &serialization.serializer_by_identity(SerializerId::new(118)).unwrap()));
  assert!(serialization.serializer_by_identity(SerializerId::PRIMITIVE_LONG).is_none());
  let bytes = serialization.serialize(&Message::new(7_i64)).unwrap();
  let restored = serialization.deserialize(&bytes, SerializerId::new(118), "").unwrap();
  assert_eq!(restored.downcast_ref::<i64>(), Some(&7));

  let byte_array = serialization.find_serializer_for(&Message::new(vec![1_u8, 2])).unwrap();
  assert_eq!(byte_array.identifier(), SerializerId::new(104));
  assert!(serialization.serializer_by_identity(SerializerId::BYTES).is_none());
  let restored = serialization.deserialize(&[1, 2], SerializerId::new(104), "").unwrap();
  assert_eq!(restored.downcast_ref::<Vec<u8>>(), Some(&vec![1, 2]));

  for (value, id) in [(Message::new(7_i32), 19), (Message::new(String::new()), 20), (Message::new(true), 35)] {
    assert_eq!(serialization.find_serializer_for(&value).unwrap().identifier(), SerializerId::new(id));
  }
}

#[test]
fn a_configured_identifier_that_collides_fails_startup() {
  let keys =
    [BYTE_ARRAY, "primitive-long", "primitive-int", "primitive-string", "primitive-bytestring", "primitive-boolean"];
  for (index, key) in keys.into_iter().enumerate() {
    let taken = if index == 0 { SerializerId::PRIMITIVE_BOOLEAN } else { SerializerId::BYTES };
    let text = startup_failure(|| {
      let settings = SerializationSettings::default().with_identifier(key, taken);
      start("CollidingIdentifiers", ActorSystemSetup::empty().with_setup(settings))
    });
    assert!(text.contains("SerializationSetupError"), "{key}");
    assert!(text.contains(&format!("Serializer identifier [{}]", taken.value())), "{key}");
    assert!(text.contains("is not unique"), "{key}");
  }
}

#[test]
fn factories_read_identifiers_from_the_configuration() {
  for configured in [9100, -7, i32::MIN, i32::MAX].map(SerializerId::new) {
    let setup = SerializationSetup::new(|_| Vec::new()).with_named_factory(CONFIGURED, |cx| {
      assert_eq!(cx.identifier_from_config("primitive-long"), Some(SerializerId::PRIMITIVE_LONG));
      assert_eq!(cx.identifier_from_config("example.Missing"), None);
      let id = cx.identifier_from_config(CONFIGURED).expect("the identifier is configured");
      serializer(id.value(), CONFIGURED)
    });
    let settings = SerializationSettings::default()
      .with_serializer("configured", CONFIGURED)
      .with_identifier(CONFIGURED, configured);
    let system = start("FactoryIdentifiers", ActorSystemSetup::empty().with_setup(settings).with_setup(setup));
    let found = extension(&system).serializer_by_identity(configured).unwrap();
    assert_eq!(found.class_name(), CONFIGURED);
    assert_eq!(found.identifier(), configured);
  }
}

/// `serialization-bindings` (`Serialization.scala:462-466`): a setting replaces a default, also with `none`.
#[test]
fn factories_read_bindings_from_the_configuration() {
  let setup = SerializationSetup::new(|cx| {
    for (class, alias) in [
      ("example.Bound", Some("bytes")),
      ("java.lang.String", Some("none")),
      ("java.lang.Long", Some("primitive-long")),
      ("example.Missing", None),
    ] {
      assert_eq!(cx.binding_from_config(class), alias, "{class}");
    }
    cx.types().register_abstract("example.Bound");
    Vec::new()
  });
  let settings =
    SerializationSettings::default().with_binding("example.Bound", "bytes").with_binding("java.lang.String", "none");
  let system = start("FactoryBindings", ActorSystemSetup::empty().with_setup(settings).with_setup(setup));
  assert!(extension(&system).find_serializer_for(&Message::new(String::new())).is_err());
}

/// A module of Pekko brings rows of `serialization-bindings` in its own `reference.conf`, and the configuration
/// of the application replaces them (`Serialization.scala:462-466`).
#[test]
fn a_reference_binding_of_a_module_gives_way_to_a_setting() {
  struct OfModule;
  let class = "example.OfModule";
  let found = |rows: &'static [&'static str], setting: Option<&str>| {
    let setup = SerializationSetup::new(move |cx| {
      cx.types().register::<OfModule>(class);
      for alias in rows {
        cx.add_reference_binding(class, alias);
      }
      Vec::new()
    });
    let settings = SerializationSettings::default();
    let settings = setting.map_or(settings.clone(), |alias| settings.with_binding(class, alias));
    let system = start("ReferenceBindings", ActorSystemSetup::empty().with_setup(settings).with_setup(setup));
    let serializer = extension(&system).find_serializer_for(&Message::new(OfModule)).ok()?;
    Some((serializer.identifier(), Serializers::is_disabled_java(serializer.as_ref())))
  };

  let java = Some((SerializerId::JAVA, true));
  let bytes = Some((SerializerId::BYTES, false));
  for (rows, setting, expected) in [
    (&[][..], None, None),
    (&["java"], None, java),
    (&["java"], Some("bytes"), bytes),
    (&["java"], Some("none"), None),
    (&["java", "bytes"], None, bytes),
  ] {
    assert_eq!(found(rows, setting), expected, "{rows:?} with the setting {setting:?}");
  }
}

#[test]
fn a_reference_binding_of_an_unknown_class_or_alias_fails_startup() {
  for (class, alias) in [("example.Missing", "java"), ("example.Known", "missing")] {
    let text = startup_failure(|| {
      let setup = SerializationSetup::new(move |cx| {
        cx.types().register_abstract("example.Known");
        cx.add_reference_binding(class, alias);
        Vec::new()
      });
      start("UnknownReferenceBinding", ActorSystemSetup::empty().with_setup(setup))
    });
    assert!(text.contains(if alias == "java" { class } else { alias }), "{text}");
  }
}
