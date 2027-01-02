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

use std::{any::TypeId, borrow::Cow, convert::Infallible, sync::Arc};

use crate::serialization_support::{serializer, start as new_system, startup_failure};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, NoSerializationVerificationNeeded},
  bytes::{byte_string::ByteString, ByteBuffer},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, NullSerializer, SerializableType, SerializableTypes, SerializationError,
    SerializationErrorKind, SerializationExtension, SerializationSettings, Serializer, SerializerId,
    SerializerWithStringManifest, Serializers,
  },
};

const PRIMARY: &str = "example.Tagged";
const TAGGED: SerializerId = SerializerId::new(-2);
const NO_HINT: SerializerId = SerializerId::new(i32::MAX);

struct TaggedSerializer {
  id: SerializerId,
}

impl Serializer for TaggedSerializer {
  fn identifier(&self) -> SerializerId {
    self.id
  }

  fn class_name(&self) -> &str {
    "example.TaggedSerializer"
  }

  fn include_manifest(&self) -> bool {
    self.id != NO_HINT
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![*message.downcast_ref::<u8>().unwrap()])
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    assert!(manifest.is_none());
    cx.deserialize_nested(bytes, SerializerId::BYTES, "")
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    (self.id == TAGGED).then_some(self)
  }
}

impl SerializerWithStringManifest for TaggedSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    Cow::Owned(format!("tag:{}", message.downcast_ref::<u8>().unwrap()))
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let nested = cx.deserialize_nested(bytes, NO_HINT, "unregistered.hint")?;
    Ok(Message::new((manifest.to_owned(), nested.downcast_ref::<Vec<u8>>().unwrap()[0])))
  }
}

fn configured_system() -> ActorSystem {
  let setup = SerializationSetup::new(|cx| {
    assert_eq!(cx.system().name(), "NamedSerializerFactories");
    let tagged = cx.types().register::<u8>(PRIMARY);
    cx.types().register::<u8>("example.Alias");
    let serializer = Arc::new(TaggedSerializer { id: TAGGED });
    vec![SerializerDetails::new("tagged", serializer, vec![tagged])]
  })
  .with_named_factory("example.FactoryWithoutSystem", |_| Arc::new(TaggedSerializer { id: NO_HINT }));
  let settings = SerializationSettings::default()
    .with_serializer("plain", "example.FactoryWithoutSystem")
    .with_binding("example.Unregistered", "none");
  new_system("NamedSerializerFactories", ActorSystemSetup::empty().with_setup(setup).with_setup(settings))
}

#[test]
fn string_manifest_and_nested_bytes_follow_the_wire_request() {
  let mut system = configured_system();
  let serialization = system.register_extension(&SerializationExtension).unwrap();
  let types = serialization.types();
  assert_eq!(types.by_type_id(TypeId::of::<u8>()).unwrap().name(), PRIMARY);
  assert_eq!(types.by_name("example.Alias").unwrap().name(), "example.Alias");
  for value in 0..=u8::MAX {
    let message = Message::new(value);
    let serializer = serialization.serializer_for(types.by_name("example.Alias").unwrap()).unwrap();
    let manifest = Serializers::manifest_for(serializer.as_ref(), &message, types).unwrap();
    assert_eq!(manifest, format!("tag:{value}"));
    let bytes = serialization.serialize(&message).unwrap();
    assert_eq!(bytes, [value]);
    assert_received(&serialization.deserialize(&bytes, TAGGED, &manifest).unwrap(), &manifest, value);
    let mut buffer = ByteBuffer::allocate(2);
    buffer.put_slice(&bytes).unwrap();
    buffer.flip();
    assert_received(&serialization.deserialize_buffer(&mut buffer, TAGGED, &manifest).unwrap(), &manifest, value);
    assert_eq!(buffer.remaining(), 0);
  }
}

fn assert_received(decoded: &Message, manifest: &str, value: u8) {
  let (received_manifest, received_value) = decoded.downcast_ref::<(String, u8)>().unwrap();
  assert_eq!(received_manifest, manifest);
  assert_eq!(*received_value, value);
}

/// Returns the name of its type hint.
struct HintSerializer;

impl Serializer for HintSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(2101)
  }

  fn class_name(&self) -> &str {
    "example.HintSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(manifest.map(|ty| ty.name().to_owned())))
  }
}

// Serialization.scala:213-235
#[test]
fn a_class_manifest_reaches_the_serializer_as_its_registered_type() {
  let setup = SerializationSetup::new(|cx| {
    let ty = cx.types().register::<u8>(PRIMARY);
    cx.types().register::<u8>("example.Alias");
    vec![SerializerDetails::new("hint", Arc::new(HintSerializer), vec![ty])]
  });
  let system = new_system("ClassManifest", ActorSystemSetup::empty().with_setup(setup));
  let serialization = system.extension(&SerializationExtension).unwrap();
  let id = HintSerializer.identifier();
  for (manifest, hint) in [(PRIMARY, Some(PRIMARY)), ("example.Alias", Some("example.Alias")), ("", None)] {
    let expected = Some(hint.map(str::to_owned));
    let decoded = serialization.deserialize(&[], id, manifest).unwrap();
    assert_eq!(decoded.downcast_ref::<Option<String>>(), expected.as_ref());
    let decoded = serialization.deserialize_buffer(&mut ByteBuffer::allocate(0), id, manifest).unwrap();
    assert_eq!(decoded.downcast_ref::<Option<String>>(), expected.as_ref());
  }
  let unknown = serialization.deserialize(&[], id, "example.Unknown").unwrap_err();
  assert_eq!(unknown.kind(), SerializationErrorKind::NotSerializable);
  assert_eq!(unknown.message(), "Cannot find manifest class [example.Unknown] for serializer with id [2101].");
}

#[test]
fn absent_and_incompatible_serializers_report_the_exact_failure() {
  let settings = SerializationSettings::default().with_binding("[B", "none");
  let system = new_system("DisabledBytesBinding", ActorSystemSetup::empty().with_setup(settings));
  let serialization = system.extension(&SerializationExtension).unwrap();
  for id in [i32::MIN, -1, 2, 3, 9999] {
    let id = SerializerId::new(id);
    let missing = serialization.deserialize(&[1], id, "example.A").unwrap_err();
    assert_eq!(missing.kind(), SerializationErrorKind::NotSerializable);
    assert!(missing.message().contains(&format!("id [{}]", id.value())));
    assert_eq!(missing.to_string(), missing.message());
    let mut buffer = ByteBuffer::allocate(1);
    buffer.put_u8(1).unwrap();
    buffer.flip();
    assert_eq!(serialization.deserialize_buffer(&mut buffer, id, "example.A").unwrap_err(), missing);
    assert_eq!(buffer.position(), 0);
  }
  for size in 0..=32 {
    let sample = Message::new(vec![0u8; size]);
    let missing = serialization.serialize(&sample).unwrap_err();
    assert_eq!(missing.kind(), SerializationErrorKind::NotSerializable);
    assert!(missing.message().contains("[B"));
    let absent = NullSerializer::null_message();
    let null = serialization.find_serializer_for(&absent).unwrap();
    assert_eq!(null.identifier(), SerializerId::NULL);
    assert!(!null.include_manifest());
    assert!(null.as_byte_buffer().is_none());
    assert!(null.as_string_manifest().is_none());
    assert!(serialization.serialize(&absent).unwrap().is_empty());
    let decoded = serialization.deserialize(&vec![1; size], SerializerId::NULL, "").unwrap();
    assert!(NullSerializer::is_null_message(&decoded));
  }
}

#[test]
fn type_aliases_choose_the_first_registered_manifest_name() {
  for primary in ["example.Prime", "example.Symbol", "example.Value"] {
    let mut types = SerializableTypes::default();
    let descriptor = types.register::<u8>(primary);
    assert_eq!(types.register::<u8>(primary), descriptor);
    types.register::<u8>("example.Alias");
    assert_eq!(types.by_type_id(TypeId::of::<u8>()), Some(&descriptor));
    assert_eq!(types.by_name("example.Alias").unwrap().name(), "example.Alias");
    assert_eq!(types.by_name("unknown"), None);
    let class_manifest = TaggedSerializer { id: SerializerId::new(20) };
    assert_eq!(Serializers::manifest_for(&class_manifest, &Message::new(0_u8), &types).unwrap(), primary);
    assert_eq!(
      Serializers::manifest_for(&class_manifest, &Message::new(0_u16), &types).unwrap_err().kind(),
      SerializationErrorKind::NotSerializable
    );
    let no_manifest = TaggedSerializer { id: NO_HINT };
    assert_eq!(Serializers::manifest_for(&no_manifest, &Message::new(0_u8), &types).unwrap(), "");
  }
}

#[test]
fn byte_array_capability_preserves_every_payload() {
  let system = new_system("ByteArrayCapability", ActorSystemSetup::empty());
  let serialization = system.extension(&SerializationExtension).unwrap();
  assert!(serialization
    .bindings()
    .iter()
    .any(|(ty, serializer)| ty.name() == "[B" && serializer.identifier() == SerializerId::BYTES));
  for size in 0..=32 {
    let bytes = (0..size).collect::<Vec<u8>>();
    let message = Message::new(bytes.clone());
    let serializer = serialization.find_serializer_for(&message).unwrap();
    assert_eq!(serializer.class_name(), "org.apache.pekko.serialization.ByteArraySerializer");
    assert_eq!(serializer.to_binary(&message).unwrap(), bytes);
    let mut buffer = ByteBuffer::allocate(bytes.len());
    serializer.as_byte_buffer().unwrap().to_binary_into(&message, &mut buffer).unwrap();
    buffer.flip();
    let restored = serialization.deserialize_buffer(&mut buffer, SerializerId::BYTES, "").unwrap();
    assert_eq!(restored.downcast_ref::<Vec<u8>>(), Some(&bytes));
    assert_eq!(buffer.remaining(), 0);
  }
}

#[test]
fn replacing_the_configured_alias_selects_the_programmatic_instance() {
  let programmatic = Arc::new(TaggedSerializer { id: TAGGED }) as Arc<dyn Serializer>;
  let expected = Arc::clone(&programmatic);
  let setup = SerializationSetup::new(move |cx| {
    cx.types().register::<u8>(PRIMARY);
    vec![SerializerDetails::new("chosen", Arc::clone(&programmatic), Vec::new())]
  })
  .with_named_factory("example.Replaced", |_| Arc::new(TaggedSerializer { id: NO_HINT }));
  let config =
    SerializationSettings::default().with_serializer("chosen", "example.Replaced").with_binding(PRIMARY, "chosen");
  let system = new_system("ProgrammaticPrecedence", ActorSystemSetup::empty().with_setup(config).with_setup(setup));
  let serialized = system.extension(&SerializationExtension).unwrap();
  for value in [0_u8, 127, 255] {
    let selected = serialized.find_serializer_for(&Message::new(value)).unwrap();
    assert!(Arc::ptr_eq(&selected, &expected));
    assert!(serialized.serializer_by_identity(NO_HINT).is_none());
  }
}

#[test]
fn a_shadowed_alias_keeps_the_id_of_its_bound_serializer() {
  let setup = SerializationSetup::new(|cx| {
    let ty = cx.types().register::<u8>(PRIMARY);
    let bound = Arc::new(TaggedSerializer { id: NO_HINT });
    vec![
      SerializerDetails::new("shared", bound, vec![ty]),
      SerializerDetails::new("shared", serializer(13, "Replacement"), Vec::new()),
    ]
  });
  let system = new_system("ShadowedSerializerAlias", ActorSystemSetup::empty().with_setup(setup));
  let serialization = system.extension(&SerializationExtension).unwrap();
  for value in 0..=u8::MAX {
    let message = Message::new(value);
    let selected = serialization.find_serializer_for(&message).unwrap();
    let id = selected.identifier();
    assert_eq!(id, NO_HINT);
    assert!(Arc::ptr_eq(&selected, &serialization.serializer_by_identity(id).unwrap()));
    let bytes = serialization.serialize(&message).unwrap();
    assert_eq!(bytes, [value]);
    assert_eq!(serialization.deserialize(&bytes, id, "").unwrap().downcast_ref::<Vec<u8>>(), Some(&bytes));
  }
}

// The row of the setup sorts before the equal row of the configuration (`Serialization.scala:516-522`),
// and the answers then keep the later of the two (`:528-529`).
#[test]
fn a_type_bound_twice_keeps_the_configured_row_and_gives_its_subtype_the_row_of_the_setup() {
  let setup = SerializationSetup::new(|cx| {
    let bound = cx.types().register_abstract("example.Bound");
    cx.types().register_abstract("example.Subtype");
    cx.types().declare_subclass("example.Subtype", "example.Bound");
    vec![SerializerDetails::new("programmatic", serializer(13, "Programmatic"), vec![bound])]
  })
  .with_named_factory("example.Configured", |_| serializer(14, "Configured"));
  let config = SerializationSettings::default()
    .with_serializer("configured", "example.Configured")
    .with_binding("example.Bound", "configured");
  let system = new_system("BoundTwice", ActorSystemSetup::empty().with_setup(config).with_setup(setup));
  let serialization = system.extension(&SerializationExtension).unwrap();
  for (name, expected) in [("example.Bound", "Configured"), ("example.Subtype", "Programmatic")] {
    let ty = serialization.types().by_name(name).unwrap();
    assert_eq!(serialization.serializer_for(ty).unwrap().class_name(), expected, "{name}");
  }
}

#[test]
fn a_direct_binding_requires_its_name_and_type_in_the_system_registry() {
  for register_other_type in [false, true] {
    let ty = SerializableTypes::default().register::<u8>(PRIMARY);
    let failure = startup_failure(|| {
      let setup = SerializationSetup::new(move |cx| {
        if register_other_type {
          cx.types().register::<u16>(PRIMARY);
        }
        vec![SerializerDetails::new("invalid", serializer(13, "InvalidBinding"), vec![ty.clone()])]
      });
      new_system("InvalidDirectBinding", ActorSystemSetup::empty().with_setup(setup))
    });
    assert!(failure.contains("SerializationSetupError"));
    assert!(failure.contains(PRIMARY));
  }
}

// `serializers(alias)` fails for an alias that is not configured
// (`Serialization.scala:466`).
#[test]
fn a_configured_binding_requires_a_configured_alias() {
  let failure = startup_failure(|| {
    let settings = SerializationSettings::default().with_binding("[B", "missing");
    new_system("UnknownSerializerAlias", ActorSystemSetup::empty().with_setup(settings))
  });
  assert!(failure.contains("SerializationSetupError: No serializer with alias [missing]"), "{failure}");
}

#[test]
fn null_and_unit_use_distinct_serializers() {
  let setup = SerializationSetup::new(|cx| {
    let unit = cx.types().register::<()>("example.Unit");
    vec![SerializerDetails::new("unit", serializer(13, "UnitSerializer"), vec![unit])]
  });
  let system = new_system("SeparateNullAndUnit", ActorSystemSetup::empty().with_setup(setup));
  let serialization = system.extension(&SerializationExtension).unwrap();
  let unit = Message::new(());
  let unit_id = serialization.find_serializer_for(&unit).unwrap().identifier();
  assert_eq!(unit_id, SerializerId::new(13));
  let bytes = serialization.serialize(&unit).unwrap();
  assert_eq!(serialization.deserialize(&bytes, unit_id, "").unwrap().downcast_ref::<()>(), Some(&()));

  assert!(!NullSerializer::is_null_message(&unit));
  let null = NullSerializer::null_message();
  assert_eq!(null.downcast_ref::<Option<Infallible>>(), Some(&None));
  let null_id = serialization.find_serializer_for(&null).unwrap().identifier();
  assert_eq!(null_id, SerializerId::NULL);
  let bytes = serialization.serialize(&null).unwrap();
  assert!(bytes.is_empty());
  let restored = serialization.deserialize(&bytes, null_id, "").unwrap();
  assert_eq!(restored.downcast_ref::<Option<Infallible>>(), Some(&None));
}

fn byte_string_samples() -> [(ByteString, &'static str); 6] {
  let empty = ByteString::empty();
  let compact = ByteString::from_string("hello");
  let sliced = ByteString::from_string("helloabc").take(5);
  let two_chunks = ByteString::from_array(&[1, 2], 0, 2).concat(&ByteString::from_array(&[3, 4, 5], 0, 3));
  let three_chunks = two_chunks.concat(&ByteString::from_array(&[6, 7], 0, 2));
  let four_chunks = three_chunks.concat(&ByteString::from_array(&[8], 0, 1));
  [
    (empty, "org.apache.pekko.util.ByteString$ByteString1C"),
    (compact, "org.apache.pekko.util.ByteString$ByteString1C"),
    (sliced, "org.apache.pekko.util.ByteString$ByteString1"),
    (two_chunks, "org.apache.pekko.util.ByteString$ByteString2"),
    (three_chunks, "org.apache.pekko.util.ByteString$ByteStrings"),
    (four_chunks, "org.apache.pekko.util.ByteString$ByteStrings"),
  ]
}

#[test]
fn byte_string_rebinding_single_representation_preserves_defaults_for_others() {
  let custom = serializer(116, "example.CustomByteString2Serializer");
  let setup = SerializationSetup::new({
    let custom = Arc::clone(&custom);
    move |_| vec![SerializerDetails::new("custom", Arc::clone(&custom), Vec::new())]
  });
  let settings =
    SerializationSettings::default().with_binding("org.apache.pekko.util.ByteString$ByteString2", "custom");
  let system =
    new_system("ByteStringPerRepresentation", ActorSystemSetup::empty().with_setup(setup).with_setup(settings));
  let serialization = system.extension(&SerializationExtension).unwrap();

  for (value, class_name) in byte_string_samples() {
    let selected = serialization.find_serializer_for(&Message::new(value)).unwrap();
    if class_name == "org.apache.pekko.util.ByteString$ByteString2" {
      assert!(Arc::ptr_eq(&selected, &custom), "{class_name} should use custom serializer");
      assert_eq!(selected.identifier(), SerializerId::new(116));
    } else {
      assert_eq!(selected.identifier(), SerializerId::PRIMITIVE_BYTESTRING, "{class_name} should keep default");
    }
  }
}

#[test]
fn byte_string_abstract_binding_acts_as_fallback_when_concrete_representation_is_none() {
  let fallback = serializer(117, "example.AbstractByteStringFallbackSerializer");
  let setup = SerializationSetup::new({
    let fallback = Arc::clone(&fallback);
    move |cx| {
      let abstract_ty =
        cx.types().by_name("org.apache.pekko.util.ByteString").expect("abstract ByteString registered").clone();
      vec![SerializerDetails::new("abstract-fallback", Arc::clone(&fallback), vec![abstract_ty])]
    }
  });
  let settings = SerializationSettings::default().with_binding("org.apache.pekko.util.ByteString$ByteString2", "none");
  let system =
    new_system("ByteStringAbstractFallback", ActorSystemSetup::empty().with_setup(setup).with_setup(settings));
  let serialization = system.extension(&SerializationExtension).unwrap();

  for (value, class_name) in byte_string_samples() {
    let selected = serialization.find_serializer_for(&Message::new(value)).unwrap();
    if class_name == "org.apache.pekko.util.ByteString$ByteString2" {
      assert!(Arc::ptr_eq(&selected, &fallback), "{class_name} should fall back to abstract ByteString binding");
      assert_eq!(selected.identifier(), SerializerId::new(117));
    } else {
      assert_eq!(
        selected.identifier(),
        SerializerId::PRIMITIVE_BYTESTRING,
        "{class_name} should keep concrete binding"
      );
    }
  }
}

#[test]
fn byte_string_representation_maps_to_upstream_pekko_class_name() {
  let system = new_system("ByteStringClassMapping", ActorSystemSetup::empty());
  let serialization = system.extension(&SerializationExtension).unwrap();
  let types = serialization.types();
  let class_manifest = TaggedSerializer { id: SerializerId::new(20) };

  for (value, expected_class) in byte_string_samples() {
    let manifest = Serializers::manifest_for(&class_manifest, &Message::new(value), types).unwrap();
    assert_eq!(manifest, expected_class);
  }

  let abstract_ty = types.by_name("org.apache.pekko.util.ByteString").expect("abstract ByteString registered");
  let concretes = [
    "org.apache.pekko.util.ByteString$ByteString1C",
    "org.apache.pekko.util.ByteString$ByteString1",
    "org.apache.pekko.util.ByteString$ByteString2",
    "org.apache.pekko.util.ByteString$ByteStrings",
  ];
  for name in concretes {
    let concrete_ty = types.by_name(name).expect("concrete ByteString registered");
    assert!(types.is_assignable_from(abstract_ty, concrete_ty), "ByteString should be assignable from {name}");
    assert!(!types.is_assignable_from(concrete_ty, abstract_ty), "{name} should not be assignable from ByteString");
    for other_name in concretes {
      let other_ty = types.by_name(other_name).expect("other concrete ByteString registered");
      assert_eq!(types.is_assignable_from(concrete_ty, other_ty), name == other_name, "{name} vs {other_name}");
    }
  }
}

#[test]
fn byte_string_custom_type_alias_binds_all_representations() {
  let alias_serializer = serializer(118, "example.CustomByteStringAliasSerializer");
  let setup = SerializationSetup::new({
    let alias_serializer = Arc::clone(&alias_serializer);
    move |cx| {
      let alias = cx.types().register::<ByteString>("example.CustomByteStringAlias");
      vec![SerializerDetails::new("bs-alias", Arc::clone(&alias_serializer), vec![alias])]
    }
  });
  let mut all_none = SerializationSettings::default();
  for name in ["ByteString1C", "ByteString1", "ByteString2", "ByteStrings"] {
    all_none = all_none.with_binding(&format!("org.apache.pekko.util.ByteString${name}"), "none");
  }
  let system = new_system("ByteStringAliasAll", ActorSystemSetup::empty().with_setup(setup).with_setup(all_none));
  let serialization = system.extension(&SerializationExtension).unwrap();
  for (value, class_name) in byte_string_samples() {
    let selected = serialization.find_serializer_for(&Message::new(value)).unwrap();
    assert!(Arc::ptr_eq(&selected, &alias_serializer), "{class_name} should resolve via ByteString alias");
    assert_eq!(selected.identifier(), SerializerId::new(118));
  }

  let setup_partial = SerializationSetup::new({
    let alias_serializer = Arc::clone(&alias_serializer);
    move |cx| {
      let alias = cx.types().register::<ByteString>("example.CustomByteStringAlias");
      vec![SerializerDetails::new("bs-alias", Arc::clone(&alias_serializer), vec![alias])]
    }
  });
  let only_bs2_none =
    SerializationSettings::default().with_binding("org.apache.pekko.util.ByteString$ByteString2", "none");
  let partial_system =
    new_system("ByteStringAliasPartial", ActorSystemSetup::empty().with_setup(setup_partial).with_setup(only_bs2_none));
  let partial = partial_system.extension(&SerializationExtension).unwrap();
  for (value, class_name) in byte_string_samples() {
    let selected = partial.find_serializer_for(&Message::new(value)).unwrap();
    if class_name == "org.apache.pekko.util.ByteString$ByteString2" {
      assert!(Arc::ptr_eq(&selected, &alias_serializer), "{class_name} should fall back to ByteString alias");
      assert_eq!(selected.identifier(), SerializerId::new(118));
    } else {
      assert_eq!(
        selected.identifier(),
        SerializerId::PRIMITIVE_BYTESTRING,
        "{class_name} should keep concrete binding"
      );
    }
  }
}

const MARKER: &str = "org.apache.pekko.actor.NoSerializationVerificationNeeded";

struct Marked;

impl NoSerializationVerificationNeeded for Marked {}

/// The names under which `types` knows `Marked`, its marker, and who is exempt by it.
fn marked(types: &SerializableTypes, name: &str) -> (Option<String>, bool, bool) {
  let of_type = types.by_type_id(TypeId::of::<Marked>()).map(|ty| ty.name().to_owned());
  let exempt = match (types.by_name(MARKER), types.by_name(name)) {
    | (Some(marker), Some(ty)) => types.is_assignable_from(marker, ty),
    | _ => false,
  };
  (of_type, types.by_name(MARKER).is_some(), exempt)
}

#[test]
fn a_marked_type_is_registered_again_under_its_name() {
  let mut types = SerializableTypes::default();
  let first = types.register_no_verification::<Marked>("example.Marked").expect("the name is free");
  let second = types.register_no_verification::<Marked>("example.Marked").expect("the name is its own");
  assert_eq!(first.name(), second.name());
  assert_eq!(marked(&types, "example.Marked"), (Some(String::from("example.Marked")), true, true));
}

#[test]
fn a_marked_type_with_a_conflict_is_an_error_that_registers_nothing() {
  type Before = fn(&mut SerializableTypes);
  let conflicts: [(&str, Before, &str); 5] = [
    (
      "example.Marked",
      |types| {
        types.register::<u8>("example.Marked");
      },
      "serialization name [example.Marked] belongs to another type",
    ),
    (
      "example.Marked",
      |types| {
        types.register_abstract("example.Marked");
      },
      "serialization name [example.Marked] belongs to another type",
    ),
    (
      "example.Marked",
      |types| {
        types.register::<u8>(MARKER);
      },
      "serialization name [org.apache.pekko.actor.NoSerializationVerificationNeeded] belongs to a concrete type",
    ),
    (
      MARKER,
      |_| {},
      "serialization name [org.apache.pekko.actor.NoSerializationVerificationNeeded] belongs to the marker",
    ),
    (
      "example.Marked",
      |types| {
        types.register::<Marked>("example.Parent");
        types.register_abstract(MARKER);
        types.declare_subclass(MARKER, "example.Parent");
      },
      "inheritance cycle detected: [example.Marked] cannot inherit from \
       [org.apache.pekko.actor.NoSerializationVerificationNeeded]",
    ),
  ];
  for (name, prepare, reason) in conflicts {
    let mut types = SerializableTypes::default();
    prepare(&mut types);
    let before = marked(&types, name);
    let known = types.by_name(name).cloned();
    let error = types.register_no_verification::<Marked>(name).expect_err(reason);
    assert_eq!((error.kind(), error.message()), (SerializationErrorKind::IllegalArgument, reason));
    assert_eq!(marked(&types, name), before, "{reason}: the registry stays as it was");
    assert_eq!(types.by_name(name).cloned(), known, "{reason}: the name stays as it was");
  }
}
