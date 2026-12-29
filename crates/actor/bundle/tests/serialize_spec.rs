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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala

use std::{any::Any, sync::Arc, time::Duration};

use crate::serialization_support::{serializer, start, startup_failure};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem, logging::Warning, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext,
    Props,
  },
  bytes::{byte_iterator::ByteOrder, ByteBuffer},
  message::Message,
  serialization::{
    setup::SerializationSetup, verification::SerializationCheckFailed, SerializableTypes, Serialization,
    SerializationErrorKind, SerializationExtension, SerializationSettings, SerializerId,
  },
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit_extension::TestTimeFactor};

const BYTE_ARRAY: &str = "org.apache.pekko.serialization.ByteArraySerializer";
const DISABLED_JAVA: &str = "org.apache.pekko.serialization.DisabledJavaSerializer";
const NOOP: &str = "org.apache.pekko.serialization.NoopSerializer";
const NOOP2: &str = "org.apache.pekko.serialization.NoopSerializer2";
const OUTSIDE_PEKKO: &str = "other.SerializerOutsidePekkoPackage";
const NOOP_SAME_ID: &str = "org.apache.pekko.serialization.NoopSerializerSameId";
const DEADLOCK: &str = "org.apache.pekko.serialization.DeadlockSerializer";
const PLAIN_MESSAGE: &str = "org.apache.pekko.serialization.SerializationTests$PlainMessage";
const SERIALIZABLE: &str = "java.io.Serializable";
const BIG_DECIMAL: &str = "java.math.BigDecimal";
const NO_VERIFICATION: &str = "test.org.apache.pekko.serialization.NoVerification";
const NO_VERIFICATION_NEEDED: &str = "org.apache.pekko.actor.NoSerializationVerificationNeeded";
const JAVA_WARNING: &str = "Using the Java serializer for class";
const LONG: &str = "org.apache.pekko.serialization.LongSerializer";
const INT: &str = "org.apache.pekko.serialization.IntSerializer";
const STRING: &str = "org.apache.pekko.serialization.StringSerializer";
const BYTE_STRING: &str = "org.apache.pekko.serialization.ByteStringSerializer";

fn extension(system: &ActorSystem) -> Arc<Serialization> {
  system.extension(&SerializationExtension).expect("the library extension is loaded at startup")
}

struct LocalActor;
struct PlainMessage;
struct Object;
struct Other;

// The classes of `SerializationTests` with their direct supertypes, each behind those that it names.
const TEST_CLASSES: [(&str, &[&str]); 22] = [
  ("Address", &[SERIALIZABLE]),
  ("Person", &[SERIALIZABLE]),
  ("Marker", &[]),
  ("Marker2", &[]),
  ("SimpleMessage", &["Marker"]),
  ("ExtendedSimpleMessage", &["SimpleMessage"]),
  ("AnotherInterface", &["Marker"]),
  ("AnotherMessage", &["AnotherInterface"]),
  ("ExtendedAnotherMessage", &["AnotherMessage"]),
  ("PlainMessage", &[]),
  ("ExtendedPlainMessage", &["PlainMessage"]),
  ("BothTestSerializableAndJavaSerializable", &["SimpleMessage", SERIALIZABLE]),
  ("BothTestSerializableAndTestSerializable2", &["Marker", "Marker2"]),
  ("A", &[]),
  ("B", &[]),
  ("C", &["B", "A"]),
  ("D", &["A"]),
  ("E", &["D"]),
  ("AbstractOther", &[]),
  ("Other", &["AbstractOther"]),
  (BIG_DECIMAL, &[SERIALIZABLE]),
  (NO_VERIFICATION, &[SERIALIZABLE, NO_VERIFICATION_NEEDED]),
];

const TEST_BINDINGS: [(&str, &str); 9] = [
  ("Person", "java"),
  ("Address", "java"),
  ("Marker", "test"),
  ("PlainMessage", "test"),
  ("A", "java"),
  ("B", "test"),
  ("D", "test"),
  ("Marker2", "test2"),
  ("AbstractOther", "other"),
];

fn class_name(name: &str) -> String {
  if name.contains('.') {
    String::from(name)
  } else {
    format!("org.apache.pekko.serialization.SerializationTests${name}")
  }
}

fn register_test_classes(types: &mut SerializableTypes) {
  for (name, supertypes) in TEST_CLASSES {
    let name = class_name(name);
    if name.ends_with("$Other") {
      types.register::<Other>(&name);
    } else {
      types.register_abstract(&name);
    }
    for supertype in supertypes {
      types.declare_subclass(&name, &class_name(supertype));
    }
  }
}

// `SerializationTests.serializeConf`, without the rows for the classes with several constructors.
fn serialize_conf() -> ActorSystemSetup {
  let setup = SerializationSetup::new(|cx| {
    register_test_classes(cx.types());
    Vec::new()
  })
  .with_named_factory(NOOP, |_| serializer(9999, NOOP))
  .with_named_factory(NOOP2, |_| serializer(10000, NOOP2))
  .with_named_factory(OUTSIDE_PEKKO, |_| serializer(999, OUTSIDE_PEKKO));
  let config = SerializationSettings::default()
    .with_serializer("test", NOOP)
    .with_serializer("test2", NOOP2)
    .with_serializer("other", OUTSIDE_PEKKO);
  let config = TEST_BINDINGS.iter().fold(config, |config, (name, alias)| config.with_binding(&class_name(name), alias));
  ActorSystemSetup::empty().with_setup(config).with_setup(setup)
}

fn serializer_for(serialization: &Serialization, name: &str) -> String {
  let ty = serialization.types().by_name(&class_name(name)).expect("the fixture registers the class");
  String::from(serialization.serializer_for(ty).expect("a binding covers the class").class_name())
}

#[track_caller]
fn assert_serializers(expected: &[(&str, &str)]) {
  let serialization = extension(&start("SerializeSpec", serialize_conf()));
  for (name, serializer) in expected {
    assert_eq!(serializer_for(&serialization, name), *serializer, "{name}");
  }
}

// Serialization: have correct bindings
#[test]
fn bindings_name_the_configured_serializers() {
  let serialization = extension(&start("SerializeSpec", serialize_conf()));
  for (name, expected) in [("Address", DISABLED_JAVA), ("PlainMessage", NOOP)] {
    let bound = serialization.bindings().iter().find(|(ty, _)| ty.name() == class_name(name)).expect("a binding");
    assert_eq!(bound.1.class_name(), expected, "{name}");
  }
}

// Serialization: resolve serializer by direct interface
#[test]
fn resolves_by_a_direct_interface() {
  assert_serializers(&[("SimpleMessage", NOOP)]);
}

// Serialization: resolve serializer by interface implemented by super class
#[test]
fn resolves_by_an_interface_of_the_super_class() {
  assert_serializers(&[("ExtendedSimpleMessage", NOOP)]);
}

// Serialization: resolve serializer by indirect interface
#[test]
fn resolves_by_an_indirect_interface() {
  assert_serializers(&[("AnotherMessage", NOOP)]);
}

// Serialization: resolve serializer by indirect interface implemented by super class
#[test]
fn resolves_by_an_indirect_interface_of_the_super_class() {
  assert_serializers(&[("ExtendedAnotherMessage", NOOP)]);
}

// Serialization: resolve serializer for message with binding
#[test]
fn resolves_a_message_with_a_binding() {
  assert_serializers(&[("PlainMessage", NOOP)]);
}

// Serialization: resolve serializer for message extending class with binding
#[test]
fn resolves_a_message_that_extends_a_bound_class() {
  assert_serializers(&[("ExtendedPlainMessage", NOOP)]);
}

// Serialization: give JavaSerializer lower priority for message with several bindings
#[test]
fn the_java_serializer_steps_back_for_a_message_with_several_bindings() {
  assert_serializers(&[("BothTestSerializableAndJavaSerializable", NOOP)]);
}

// Serialization: give warning for message with several bindings
#[test]
fn several_bindings_for_a_message_are_warned_about() {
  let mut spec = FraktorSpec::with_setup("SerializeSpec", serialize_conf());
  spec.intercept(&EventFilter::warning().start("Multiple serializers found").with_occurrences(1), |spec| {
    let chosen = serializer_for(&extension(spec.system()), "BothTestSerializableAndTestSerializable2");
    assert!([NOOP, NOOP2].contains(&chosen.as_str()), "{chosen}");
  });
  spec.terminate();
}

// Serialization: resolve serializer in the order of the bindings
#[test]
fn resolves_in_the_order_of_the_bindings() {
  assert_serializers(&[("A", DISABLED_JAVA), ("B", NOOP), ("C", NOOP)]);
}

// Serialization: resolve serializer in the order of most specific binding first
#[test]
fn resolves_the_most_specific_binding_first() {
  assert_serializers(&[("A", DISABLED_JAVA), ("D", NOOP), ("E", NOOP)]);
}

// Serialization: log warning if non-Pekko serializer is configured for Pekko message
#[test]
fn a_serializer_from_outside_pekko_for_a_pekko_message_is_warned_about() {
  let mut spec = FraktorSpec::with_setup("SerializeSpec", serialize_conf());
  let filter = EventFilter::warning().pattern(".*not implemented by Apache Pekko.*").with_occurrences(1);
  spec.intercept(&filter, |spec| {
    extension(spec.system()).serialize(&Message::new(Other)).unwrap();
  });
  spec.terminate();
}

impl Actor for LocalActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn reject_actor(system: &ActorSystem) {
  let serialization = extension(system);
  let error = serialization.find_serializer_for(&Message::new(LocalActor)).err().expect("actor is not serializable");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

// Serialization: not serialize ActorCell
#[test]
fn does_not_serialize_actor_cell() {
  reject_actor(&start("SerializeSpec", ActorSystemSetup::empty()));
}

// Serialization: throw java.io.NotSerializableException when no binding
#[test]
fn rejects_a_type_without_a_binding() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let mut types = SerializableTypes::default();
  let local_actor = types.register::<LocalActor>("org.apache.pekko.actor.Actor");
  let error = extension(&system).serializer_for(&local_actor).err().expect("missing binding");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert!(error.message().contains(local_actor.name()));
}

// Serialization: use ByteArraySerializer for byte arrays
#[test]
fn byte_array_serializer_round_trips_bytes_and_rejects_other_values() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let serialization = extension(&system);
  let serializer = serialization.find_serializer_for(&Message::new(Vec::<u8>::new())).unwrap();
  assert_eq!(serializer.class_name(), BYTE_ARRAY);
  for sample in [b"foo".as_slice(), b""] {
    let bytes = serializer.to_binary(&Message::new(sample.to_vec())).unwrap();
    let decoded = serialization.deserialize(&bytes, serializer.identifier(), "").unwrap();
    assert_eq!(decoded.downcast_ref::<Vec<u8>>().unwrap(), sample);
  }
  let error = serializer.to_binary(&Message::new(String::from("pigdog"))).unwrap_err();
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert_eq!(error.message(), format!("{BYTE_ARRAY} only serializes byte arrays, not [java.lang.String]"));
}

// Serialization: support ByteBuffer serialization for byte arrays
#[test]
fn byte_array_serializer_writes_at_the_buffer_position_and_reads_the_remainder() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let serialization = extension(&system);
  let serializer = serialization.find_serializer_for(&Message::new(b"abcdef".to_vec())).unwrap();
  let byte_serializer = serializer.as_byte_buffer().unwrap();
  let mut buffer = ByteBuffer::allocate(128).with_order(ByteOrder::LittleEndian);
  byte_serializer.to_binary_into(&Message::new(b"abcdef".to_vec()), &mut buffer).unwrap();
  assert_eq!(buffer.position(), 6);
  buffer.flip();
  let decoded = serialization.deserialize_buffer(&mut buffer, serializer.identifier(), "").unwrap();
  assert_eq!(buffer.remaining(), 0);
  assert_eq!(decoded.downcast_ref::<Vec<u8>>().unwrap(), b"abcdef");

  let error = byte_serializer.to_binary_into(&Message::new(String::from("pigdog")), &mut buffer).unwrap_err();
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert_eq!(error.message(), format!("{BYTE_ARRAY} only serializes byte arrays, not [java.lang.String]"));
}

// Serialization: detect duplicate serializer ids
#[test]
fn rejects_distinct_serializers_with_the_same_id_at_startup() {
  let text = startup_failure(|| {
    let setup = SerializationSetup::new(|cx| {
      cx.types().register::<u32>("org.apache.pekko.serialization.SerializationTests$Person");
      cx.types().register::<u64>("org.apache.pekko.serialization.SerializationTests$Address");
      Vec::new()
    })
    .with_named_factory(NOOP, |_| serializer(9999, NOOP))
    .with_named_factory(NOOP_SAME_ID, |_| serializer(9999, NOOP_SAME_ID));
    let config = SerializationSettings::default()
      .with_serializer("test", NOOP)
      .with_serializer("test-same", NOOP_SAME_ID)
      .with_binding("org.apache.pekko.serialization.SerializationTests$Person", "test")
      .with_binding("org.apache.pekko.serialization.SerializationTests$Address", "test-same");
    start("SerializeSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup))
  });
  assert!(text.contains("SerializationSetupError"));
  assert!(text.contains("Serializer identifier [9999]"));
  assert!(text.contains("is not unique"));
}

fn assert_default_byte_array_binding(system: &ActorSystem) {
  let serialization = extension(system);
  let serializer = serialization.find_serializer_for(&Message::new(Vec::<u8>::new())).unwrap();
  assert_eq!(serializer.class_name(), BYTE_ARRAY);
  assert_eq!(serializer.identifier(), SerializerId::BYTES);
  assert!(serialization
    .bindings()
    .iter()
    .any(|(ty, ser)| ty.name() == "[B" && ser.identifier() == SerializerId::BYTES));
}

fn assert_unsupported_class(system: &ActorSystem) {
  let ty = SerializableTypes::default().register::<Object>("java.lang.Object");
  let error = extension(system).serializer_for(&ty).err().expect("Object has no binding");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

fn allow_java_setup() -> ActorSystemSetup {
  let setup = SerializationSetup::new(|cx| {
    cx.types().register::<PlainMessage>(PLAIN_MESSAGE);
    Vec::new()
  })
  .with_named_factory(NOOP, |_| serializer(9999, NOOP));
  let config = SerializationSettings::default().with_serializer("test", NOOP).with_binding(PLAIN_MESSAGE, "test");
  ActorSystemSetup::empty().with_setup(config).with_setup(setup)
}

fn allow_java_fixture() -> ActorSystem {
  start("AllowJavaSerializationSpec", allow_java_setup())
}

// `serializerMustBe(classOf[...], ...)` for the classes of the primitive bindings.
fn assert_primitive_bindings(system: &ActorSystem) {
  let serialization = extension(system);
  for (class, expected) in [
    ("java.lang.Long", LONG),
    ("java.lang.Integer", INT),
    ("java.lang.String", STRING),
    ("org.apache.pekko.util.ByteString$ByteString1", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteString1C", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteString2", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteStrings", BYTE_STRING),
  ] {
    let ty = serialization.types().by_name(class).expect("reference.conf names the class");
    assert_eq!(serialization.serializer_for(ty).unwrap().class_name(), expected, "{class}");
  }
}

// Serialization settings from reference.conf: declare Serializable classes to be use DisabledJavaSerializer
#[test]
fn reference_configuration_binds_serializable_classes_to_the_disabled_java_serializer() {
  let serialization = extension(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
  assert_eq!(serializer_for(&serialization, SERIALIZABLE), DISABLED_JAVA);
}

fn register_function<T: Any + Send + Sync>(types: &mut SerializableTypes, _function: &T) {
  let name = "org.apache.pekko.serialization.ReferenceSerializationSpec$$Lambda";
  types.register::<T>(name);
  types.declare_subclass(name, SERIALIZABLE);
}

// Serialization settings from reference.conf: not allow serialize function
#[test]
fn reference_configuration_does_not_serialize_a_function() {
  let function = |i: i32| i + 1;
  let setup = SerializationSetup::new(move |cx| {
    register_function(cx.types(), &function);
    Vec::new()
  });
  let system = start("ReferenceSerializationSpec", ActorSystemSetup::empty().with_setup(setup));
  let function = Message::new(function);
  let serialization = extension(&system);
  assert_eq!(serialization.find_serializer_for(&function).unwrap().class_name(), DISABLED_JAVA);
  assert_eq!(serialization.serialize(&function).unwrap_err().kind(), SerializationErrorKind::JavaSerializationDisabled);
}

// Serialization settings from reference.conf: declare Array[Byte] to use ByteArraySerializer
#[test]
fn reference_configuration_binds_byte_arrays() {
  assert_default_byte_array_binding(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings from reference.conf: declare Long, Int, String, ByteString to use primitive serializers
#[test]
fn reference_configuration_binds_primitives() {
  assert_primitive_bindings(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings from reference.conf: not support serialization for other classes
#[test]
fn reference_configuration_rejects_other_classes() {
  assert_unsupported_class(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings with allow-java-serialization = on: declare Array[Byte] to use ByteArraySerializer
#[test]
fn byte_array_binding_is_independent_of_java_serialization() {
  assert_default_byte_array_binding(&allow_java_fixture());
}

// Serialization settings with allow-java-serialization = on: declare Long, Int, String, ByteString to use primitive
// serializers
#[test]
fn primitive_bindings_are_independent_of_java_serialization() {
  assert_primitive_bindings(&allow_java_fixture());
}

// Looks `class` up twice and expects the warning of the Java serializer `occurrences` times. The original uses
// `JavaSerializer`; the warning is the same for `DisabledJavaSerializer` (`Serialization.scala:595-596`).
fn assert_java_warnings(config: SerializationSettings, class: &str, occurrences: usize) {
  let setup = SerializationSetup::new(|cx| {
    register_test_classes(cx.types());
    Vec::new()
  });
  let mut spec = FraktorSpec::with_setup(
    "NoVerificationWarningSpec",
    ActorSystemSetup::empty().with_setup(config).with_setup(setup),
  );
  spec.intercept(&EventFilter::warning().start(JAVA_WARNING).with_occurrences(occurrences), |spec| {
    let serialization = extension(spec.system());
    for _ in 0..2 {
      assert_eq!(serializer_for(&serialization, class), DISABLED_JAVA);
    }
  });
  spec.terminate();
}

// Serialization settings with allow-java-serialization = on: log a warning when serializing classes outside of java.lang
// package
#[test]
fn resolving_a_class_outside_java_lang_warns_of_the_java_serializer() {
  assert_java_warnings(SerializationSettings::default(), BIG_DECIMAL, 1);
}

fn verification_settings(warn_on_no_verification: bool) -> SerializationSettings {
  SerializationSettings::default()
    .with_warn_about_java_serializer_usage(true)
    .with_warn_on_no_serialization_verification(warn_on_no_verification)
}

// When warn-on-no-serialization-verification = on, using the Java serializer: log a warning on classes without
// extending NoSerializationVerificationNeeded
#[test]
fn a_class_to_verify_is_warned_about_with_the_verification_warning_on() {
  assert_java_warnings(verification_settings(true), BIG_DECIMAL, 1);
}

// When warn-on-no-serialization-verification = on, using the Java serializer: still log warning on classes extending
// NoSerializationVerificationNeeded
#[test]
fn a_class_without_verification_is_warned_about_with_the_verification_warning_on() {
  assert_java_warnings(verification_settings(true), NO_VERIFICATION, 1);
}

// When warn-on-no-serialization-verification = off, using the Java serializer: log a warning on classes without
// extending NoSerializationVerificationNeeded
#[test]
fn a_class_to_verify_is_warned_about_with_the_verification_warning_off() {
  assert_java_warnings(verification_settings(false), BIG_DECIMAL, 1);
}

// When warn-on-no-serialization-verification = off, using the Java serializer: not log warning on classes extending
// NoSerializationVerificationNeeded
#[test]
fn a_class_without_verification_is_not_warned_about_with_the_verification_warning_off() {
  assert_java_warnings(verification_settings(false), NO_VERIFICATION, 0);
}

// Serialization settings with allow-java-serialization = on: not log warning when serializing classes from java.lang
// package
#[test]
fn resolving_a_java_lang_class_logs_no_java_serializer_warning() {
  let mut spec = FraktorSpec::with_setup("AllowJavaSerializationSpec", allow_java_setup());
  let filter = EventFilter::warning().start(JAVA_WARNING).with_occurrences(0);
  spec.intercept(&filter, |spec| {
    let serialization = extension(spec.system());
    let string = serialization.types().by_name("java.lang.String").expect("reference.conf names java.lang.String");
    assert_eq!(serialization.serializer_for(string).unwrap().class_name(), STRING);
  });
  spec.terminate();
}

// Serialization settings with allow-java-serialization = on: not support serialization for other classes
#[test]
fn unsupported_classes_have_no_serializer_with_the_allow_java_fixture() {
  assert_unsupported_class(&allow_java_fixture());
}

// Serialization settings with allow-java-serialization = on: not serialize ActorCell
#[test]
fn actor_cells_have_no_serializer_with_the_allow_java_fixture() {
  reject_actor(&allow_java_fixture());
}

// SerializationExtension: not be accessed from constructor of serializer
#[test]
fn rejects_reentry_from_a_serializer_factory_at_startup() {
  let text = startup_failure(|| {
    let setup = SerializationSetup::new(|_| Vec::new()).with_named_factory(DEADLOCK, |cx| {
      let error = cx.system().extension(&SerializationExtension).err().expect("reentrant lookup must fail");
      assert_eq!(error.cause_name(), "SerializationSetupError");
      serializer(9999, DEADLOCK)
    });
    let config = SerializationSettings::default().with_serializer("test", DEADLOCK);
    start("SerializerDeadlockSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup))
  });
  assert!(text.contains("SerializationExtension from its constructor"));
}

struct FooActor;

impl Actor for FooActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    sender.forward(message, context);
    Ok(())
  }
}

// Stands for the `ActorSystem` that the original sends: nothing can serialize
// it, and its name starts with `org.apache.pekko.`.
struct SystemHandle(Arc<()>);

// `SerializationTests.verifySerializabilityConf`.
fn verifying_spec() -> FraktorSpec {
  let types = SerializationSetup::new(|cx| {
    cx.types().register::<Object>("java.lang.Object");
    cx.types().register::<SystemHandle>("org.apache.pekko.actor.ActorSystemImpl");
    Vec::new()
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_serialize_creators(true);
  FraktorSpec::with_setup("VerifySerializabilitySpec", ActorSystemSetup::empty().with_setup(settings).with_setup(types))
}

fn answer_limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

// VerifySerializabilitySpec: verify config
#[test]
fn a_system_has_the_configured_verification_settings() {
  let mut spec = verifying_spec();
  let settings = spec.system().setup().get::<SerializationSettings>().expect("the settings of the system");
  assert!(settings.serialize_creators());
  assert!(settings.serialize_messages());
  spec.terminate();
}

// Not in the original: `reference.conf:131-140`.
#[test]
fn the_reference_configuration_verifies_nothing() {
  let reference = SerializationSettings::default();
  assert!(!reference.serialize_messages());
  assert!(!reference.serialize_creators());
  assert_eq!(reference.no_verification_prefixes(), ["org.apache.pekko.", "fraktor_"]);
}

// VerifySerializabilitySpec: verify messages
#[test]
fn verifies_messages() {
  let mut spec = verifying_spec();
  let a = spec.system_mut().actor_of(Props::new(|| FooActor));
  let answer = a.ask(String::from("pigdog")).await_result(answer_limit());
  assert_eq!(answer.downcast_ref::<String>().map(String::as_str), Some("pigdog"));

  let filter = EventFilter::of::<SerializationCheckFailed>()
    .start("Failed to serialize and deserialize message of type java.lang.Object")
    .with_occurrences(1);
  spec.intercept(&filter, |_| a.tell(Object, a.no_sender()));
  spec.system_mut().stop(&a);
  spec.terminate();
}

// VerifySerializabilitySpec: not verify akka messages
#[test]
fn does_not_verify_messages_of_the_library() {
  let mut spec = verifying_spec();
  let a = spec.system_mut().actor_of(Props::new(|| FooActor));
  let filter = EventFilter::warning().start("ok").with_occurrences(1);
  spec.intercept(&filter, |spec| {
    let handle = Arc::new(());
    let answer = a.ask(SystemHandle(Arc::clone(&handle))).await_result(answer_limit());
    let same = answer.downcast_ref::<SystemHandle>().is_some_and(|answer| Arc::ptr_eq(&answer.0, &handle));
    assert!(same, "the actor gets the message that was sent");
    spec.system().event_stream().publish(Warning::new(String::from("SerializeSpec"), 0, "ok"));
  });
  spec.system_mut().stop(&a);
  spec.terminate();
}
