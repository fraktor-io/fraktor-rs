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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/serialization/PrimitivesSerializationSpec.scala
//
// One test per `in` of the original. A case that the original generates for
// each value of a `Seq` runs the same values in order in one test. As in the
// original, the whole spec shares one actor system, one 4096-byte
// little-endian buffer, and the values of each `Seq`.

use std::{
  any::{Any, TypeId},
  fmt::Debug,
  sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::{byte_iterator::ByteOrder, byte_string::ByteString, ByteBuffer},
  message::Message,
  serialization::{Serialization, SerializationExtension, Serializer},
};

const LONG: &str = "org.apache.pekko.serialization.LongSerializer";
const INT: &str = "org.apache.pekko.serialization.IntSerializer";
const BOOLEAN: &str = "org.apache.pekko.serialization.BooleanSerializer";
const STRING: &str = "org.apache.pekko.serialization.StringSerializer";
const BYTE_STRING: &str = "org.apache.pekko.serialization.ByteStringSerializer";

const LONGS: [i64; 7] = [0, 1, -1, i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1];
const INTS: [i32; 7] = [0, 1, -1, i32::MIN, i32::MIN + 1, i32::MAX, i32::MAX - 1];
// `false`, `true`, `java.lang.Boolean.FALSE` and `java.lang.Boolean.TRUE`:
// Rust has one boxed form, so the last two repeat the first two.
const BOOLEANS: [bool; 4] = [false, true, false, true];
const TWO_PART: usize = 2;

struct Spec {
  _system: ActorSystem,
  serialization: Arc<Serialization>,
  buffer: Mutex<ByteBuffer>,
  strings: Vec<(&'static str, String)>,
  byte_strings: Vec<(&'static str, ByteString)>,
}

impl Spec {
  fn new() -> Self {
    let system = ActorSystem::with_setup(
      "PrimitivesSerializationSpec",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty(),
    );
    let serialization = system.extension(&SerializationExtension).expect("the library extension is loaded at startup");
    let buffer = Mutex::new(ByteBuffer::allocate(4096).with_order(ByteOrder::LittleEndian));
    let strings = vec![
      ("empty string", String::new()),
      ("hello", String::from("hello")),
      ("árvíztűrőütvefúrógép", String::from("árvíztűrőütvefúrógép")),
      ("random", random_string(256)),
    ];
    let two_part = ByteString::from_array(&[1, 2], 0, 2).concat(&ByteString::from_array(&[3, 4, 5], 0, 3));
    assert_eq!(two_part.as_byte_slices().count(), 2, "Expected ByteString2");
    let byte_strings = vec![
      ("empty string", ByteString::empty()),
      ("simple content", ByteString::from_string("hello")),
      ("two-part content", two_part),
      ("concatenated content", ByteString::from_string("hello").concat(&ByteString::from_string("world"))),
      ("sliced content", ByteString::from_string("helloabc").take(5)),
      (
        "large concatenated",
        ByteString::from_array(&[1; 1000], 0, 1000).concat(&ByteString::from_array(&[2; 1000], 0, 1000)),
      ),
    ];
    Self { _system: system, serialization, buffer, strings, byte_strings }
  }

  fn two_part(&self) -> &ByteString {
    &self.byte_strings[TWO_PART].1
  }

  // `serialization.serializerFor(item.getClass)`.
  fn serializer_for<T: Any>(&self) -> Arc<dyn Serializer> {
    let ty = self.serialization.types().by_type_id(TypeId::of::<T>()).expect("the type has a reference name");
    self.serialization.serializer_for(ty).expect("the type has a reference binding")
  }

  fn buffer(&self) -> MutexGuard<'_, ByteBuffer> {
    self.buffer.lock().unwrap_or_else(PoisonError::into_inner)
  }

  // `verifySerialization(msg)`.
  fn verify_serialization<T: Any + Clone + Debug + PartialEq + Send + Sync>(&self, item: &T) {
    let serializer = self.serializer_for::<T>();
    let bytes = serializer.to_binary(&Message::new(item.clone())).unwrap();
    let restored = self.serialization.deserialize(&bytes, serializer.identifier(), "").unwrap();
    assert_eq!(restored.downcast_ref::<T>(), Some(item));
  }

  // `verifySerializationByteBuffer(msg)`.
  fn verify_serialization_byte_buffer<T: Any + Clone + Debug + PartialEq + Send + Sync>(&self, item: &T) {
    let serializer = self.serializer_for::<T>();
    let message = Message::new(item.clone());
    let mut buffer = self.buffer();
    buffer.clear();
    serializer.as_byte_buffer().expect("a ByteBufferSerializer").to_binary_into(&message, &mut buffer).unwrap();
    buffer.flip();

    // Also make sure that the array and buffer formats are equal, given little-endian order.
    let array1 = buffer.take_remaining().to_vec();
    let array2 = serializer.to_binary(&message).unwrap();
    assert_eq!(array1, array2);

    buffer.rewind();
    let restored = self.serialization.deserialize_buffer(&mut buffer, serializer.identifier(), "").unwrap();
    assert_eq!(restored.downcast_ref::<T>(), Some(item));
  }
}

static SPEC: LazyLock<Spec> = LazyLock::new(Spec::new);

// `Random.nextString(256)`: characters drawn from U+0001 to U+D7FF, here from a
// fixed seed.
fn random_string(length: usize) -> String {
  let mut state = 0x5EED_u64;
  (0..length)
    .map(|_| {
      state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
      let code = u32::try_from((state >> 33) % 0xD7FF).unwrap() + 1;
      char::from_u32(code).expect("a code point below the surrogates")
    })
    .collect()
}

// LongSerializer: resolve serializer for value $item
#[test]
fn long_serializer_resolves_serializer_for_each_value() {
  for item in LONGS {
    assert_eq!(SPEC.serializer_for::<i64>().class_name(), LONG, "value {item}");
  }
}

// LongSerializer: serialize and de-serialize value $item
#[test]
fn long_serializer_serializes_and_deserializes_each_value() {
  for item in LONGS {
    SPEC.verify_serialization(&item);
  }
}

// LongSerializer: serialize and de-serialize value $item using ByteBuffers
#[test]
fn long_serializer_serializes_and_deserializes_each_value_using_byte_buffers() {
  for item in LONGS {
    SPEC.verify_serialization_byte_buffer(&item);
  }
}

// LongSerializer: have right serializer id. The original discards the
// comparison with 18, so only the lookup is checked.
#[test]
fn long_serializer_has_right_serializer_id() {
  SPEC.serializer_for::<i64>().identifier();
}

// IntSerializer: resolve serializer for value $item
#[test]
fn int_serializer_resolves_serializer_for_each_value() {
  for item in INTS {
    assert_eq!(SPEC.serializer_for::<i32>().class_name(), INT, "value {item}");
  }
}

// IntSerializer: serialize and de-serialize value $item
#[test]
fn int_serializer_serializes_and_deserializes_each_value() {
  for item in INTS {
    SPEC.verify_serialization(&item);
  }
}

// IntSerializer: serialize and de-serialize value $item using ByteBuffers
#[test]
fn int_serializer_serializes_and_deserializes_each_value_using_byte_buffers() {
  for item in INTS {
    SPEC.verify_serialization_byte_buffer(&item);
  }
}

// IntSerializer: have right serializer id. The original looks up the
// serializer of `1L` and discards the comparison with 19.
#[test]
fn int_serializer_has_right_serializer_id() {
  SPEC.serializer_for::<i64>().identifier();
}

// Boolean: resolve serializer for value $item ($i)
#[test]
fn boolean_serializer_resolves_serializer_for_each_value() {
  for (i, item) in BOOLEANS.into_iter().enumerate() {
    assert_eq!(SPEC.serializer_for::<bool>().class_name(), BOOLEAN, "value {item} ({i})");
  }
}

// Boolean: serialize and de-serialize value $item ($i)
#[test]
fn boolean_serializer_serializes_and_deserializes_each_value() {
  for item in BOOLEANS {
    SPEC.verify_serialization(&item);
  }
}

// Boolean: serialize and de-serialize value $item ($i) using ByteBuffers
#[test]
fn boolean_serializer_serializes_and_deserializes_each_value_using_byte_buffers() {
  for item in BOOLEANS {
    SPEC.verify_serialization_byte_buffer(&item);
  }
}

// Boolean: have right serializer id ($i). The original discards the
// comparison with 35, so only the lookup is checked.
#[test]
fn boolean_serializer_has_right_serializer_id() {
  SPEC.serializer_for::<bool>().identifier();
}

// StringSerializer: resolve serializer for [$scenario]
#[test]
fn string_serializer_resolves_serializer_for_each_scenario() {
  for (scenario, _) in &SPEC.strings {
    assert_eq!(SPEC.serializer_for::<String>().class_name(), STRING, "[{scenario}]");
  }
}

// StringSerializer: serialize and de-serialize [$scenario]
#[test]
fn string_serializer_serializes_and_deserializes_each_scenario() {
  for (_, item) in &SPEC.strings {
    SPEC.verify_serialization(item);
  }
}

// StringSerializer: serialize and de-serialize value [$scenario] using ByteBuffers
#[test]
fn string_serializer_serializes_and_deserializes_each_scenario_using_byte_buffers() {
  for (_, item) in &SPEC.strings {
    SPEC.verify_serialization_byte_buffer(item);
  }
}

// StringSerializer: have right serializer id. The original looks up the
// serializer of `1L` and discards the comparison with 20.
#[test]
fn string_serializer_has_right_serializer_id() {
  SPEC.serializer_for::<i64>().identifier();
}

// ByteStringSerializer: resolve serializer for [$scenario]
#[test]
fn byte_string_serializer_resolves_serializer_for_each_scenario() {
  for (scenario, _) in &SPEC.byte_strings {
    assert_eq!(SPEC.serializer_for::<ByteString>().class_name(), BYTE_STRING, "[{scenario}]");
  }
}

// ByteStringSerializer: serialize and de-serialize [$scenario]
#[test]
fn byte_string_serializer_serializes_and_deserializes_each_scenario() {
  for (_, item) in &SPEC.byte_strings {
    SPEC.verify_serialization(item);
  }
}

// ByteStringSerializer: serialize and de-serialize value [$scenario] using ByteBuffers
#[test]
fn byte_string_serializer_serializes_and_deserializes_each_scenario_using_byte_buffers() {
  for (_, item) in &SPEC.byte_strings {
    SPEC.verify_serialization_byte_buffer(item);
  }
}

// ByteStringSerializer: serialize ByteString2 as contiguous bytes
#[test]
fn byte_string_serializer_serializes_byte_string2_as_contiguous_bytes() {
  let serializer = SPEC.serializer_for::<ByteString>();
  let bytes = serializer.to_binary(&Message::new(SPEC.two_part().clone())).unwrap();
  assert_eq!(ByteString::from_array(&bytes, 0, bytes.len()), ByteString::from_array(&[1, 2, 3, 4, 5], 0, 5));
}

// ByteStringSerializer: de-serialize bytes to an equal ByteString
#[test]
fn byte_string_serializer_deserializes_bytes_to_an_equal_byte_string() {
  let serializer = SPEC.serializer_for::<ByteString>();
  let restored = SPEC.serialization.deserialize(&[1, 2, 3, 4, 5], serializer.identifier(), "").unwrap();
  assert_eq!(restored.downcast_ref::<ByteString>(), Some(SPEC.two_part()));
}

// ByteStringSerializer: serialize and de-serialize ByteString2 using ByteBuffers
#[test]
fn byte_string_serializer_serializes_and_deserializes_byte_string2_using_byte_buffers() {
  let serializer = SPEC.serializer_for::<ByteString>();
  let mut buffer = SPEC.buffer();
  buffer.clear();
  let byte_buffer_serializer = serializer.as_byte_buffer().expect("a ByteBufferSerializer");
  byte_buffer_serializer.to_binary_into(&Message::new(SPEC.two_part().clone()), &mut buffer).unwrap();
  buffer.flip();
  let restored = SPEC.serialization.deserialize_buffer(&mut buffer, serializer.identifier(), "").unwrap();
  assert_eq!(restored.downcast_ref::<ByteString>(), Some(SPEC.two_part()));
}

// ByteStringSerializer: have right serializer id. The original looks up the
// serializer of `1L` and discards the comparison with 21.
#[test]
fn byte_string_serializer_has_right_serializer_id() {
  SPEC.serializer_for::<i64>().identifier();
}
