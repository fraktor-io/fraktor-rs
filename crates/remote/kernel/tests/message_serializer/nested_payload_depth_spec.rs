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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/NestedPayloadDepthSpec.scala`.

use fraktor_actor_kernel::kernel::{
  actor::Status,
  message::Message,
  serialization::{SerializationError, SerializationErrorKind},
  Done,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{MiscMessageSerializer, SerializedMessage, ThrowableNotSerializableError},
};

use crate::{assert_replaced, Fixture, TestError};

fn nested_option(depth: usize) -> SerializedMessage {
  let id = MiscMessageSerializer::DEFAULT_ID;
  (0..depth).fold(SerializedMessage::new(Vec::new(), id, String::from("DONE")), |inner, _| {
    let mut payload = ProtoWriter::new();
    payload.bytes::<1>(inner.message());
    payload.varint::<2>(16);
    payload.bytes::<4>(inner.manifest().as_bytes());
    let mut option = ProtoWriter::new();
    option.bytes::<1>(&payload.finish());
    SerializedMessage::new(option.finish(), id, String::from("C"))
  })
}

fn deserialize(fixture: &Fixture, depth: usize) -> Result<Message, SerializationError> {
  let nested = nested_option(depth);
  fixture.serialization.deserialize(nested.message(), nested.serializer_id(), nested.manifest())
}

fn assert_depth(message: &Message, depth: usize) {
  let mut message = message.clone();
  for _ in 0..depth {
    let inner = message.downcast_ref::<Option<Message>>().expect("an option").clone();
    message = inner.expect("a value");
  }
  assert!(message.is::<Done>());
}

/// Lines 67-70. The bound itself is `NestedDeserialization.scala:51-61`.
#[test]
fn accept_nesting_within_the_configured_depth() {
  let fixture = Fixture::new();
  assert_eq!(fixture.serialization.max_nesting_depth(), 32);
  // The innermost message is a level of its own.
  for depth in [4, 31] {
    assert_depth(&deserialize(&fixture, depth).expect("within the bound"), depth);
  }
}

fn assert_refused(fixture: &Fixture, depth: usize) {
  let error = deserialize(fixture, depth).expect_err("beyond the bound");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{depth}");
  assert!(error.message().contains("nesting depth"), "{error}");
}

/// Lines 72-79.
#[test]
fn reject_nesting_beyond_the_configured_depth() {
  let fixture = Fixture::new();
  for depth in [32, 200] {
    assert_refused(&fixture, depth);
  }
}

/// Lines 81-88.
#[test]
fn reject_deep_nesting_that_would_otherwise_exhaust_the_stack() {
  assert_refused(&Fixture::new(), 20_000);
}

/// Lines 90-94.
#[test]
fn not_leak_depth_between_messages() {
  let fixture = Fixture::new();
  assert_refused(&fixture, 200);
  assert_depth(&deserialize(&fixture, 4).expect("a later message"), 4);
}

/// Lines 96-106.
#[test]
fn still_deserialize_ordinary_wrapped_messages() {
  let fixture = Fixture::new();
  let read = fixture.round_trip(MiscMessageSerializer::NAME, &Message::new(Status::failure(TestError("boom"))));
  let status = read.downcast_ref::<Status>().expect("a status");
  let cause = status.cause().expect("a failure").downcast_ref::<ThrowableNotSerializableError>();
  assert_replaced(cause.expect("the replacement"), "boom");
}
