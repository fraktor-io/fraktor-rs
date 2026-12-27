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

//! Replays the boundary and null traces of the primitive serializers.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::ByteBuffer,
  serialization::{
    NullSerializer, Serialization, SerializationError, SerializationErrorKind, SerializationExtension, SerializerId,
  },
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  short_array_returns_array_underflow_test: Vec<Step>,
  boolean_flag_byte_boundary_test: Vec<Step>,
  null_encoding_by_serializer_test: Vec<Step>,
  mutant_short_array_as_buffer_underflow_test: Vec<Step>,
  mutant_lenient_boolean_flag_test: Vec<Step>,
  mutant_null_string_as_empty_test: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  last_check: Check,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Check {
  kind: String,
  fixed_ser: String,
  null_ser: String,
  carrier: String,
  len: usize,
  first_byte: u8,
  outcome: String,
}

fn runs() -> Runs {
  itf::from_str(include_str!("primitive_serializer_bounds_and_null_traces.json")).unwrap()
}

fn decode(api: &Serialization, check: &Check) -> Result<&'static str, SerializationError> {
  let id = match check.fixed_ser.as_str() {
    | "LongSer" => SerializerId::PRIMITIVE_LONG,
    | "IntSer" => SerializerId::PRIMITIVE_INT,
    | "BoolSer" => SerializerId::PRIMITIVE_BOOLEAN,
    | other => panic!("unexpected serializer {other}"),
  };
  let mut bytes = vec![0; check.len];
  if let Some(first) = bytes.first_mut() {
    *first = check.first_byte;
  }
  match check.carrier.as_str() {
    | "ArrayCarrier" => api.deserialize(&bytes, id, "")?,
    | "BufferCarrier" => {
      let mut buffer = ByteBuffer::allocate(bytes.len());
      buffer.put_slice(&bytes).unwrap();
      buffer.flip();
      api.deserialize_buffer(&mut buffer, id, "")?
    },
    | other => panic!("unexpected carrier {other}"),
  };
  Ok("Ok")
}

fn encode_null(api: &Serialization, check: &Check) -> Result<&'static str, SerializationError> {
  let id = match check.null_ser.as_str() {
    | "LongNull" => SerializerId::PRIMITIVE_LONG,
    | "IntNull" => SerializerId::PRIMITIVE_INT,
    | "BoolNull" => SerializerId::PRIMITIVE_BOOLEAN,
    | "ByteArrayNull" => SerializerId::BYTES,
    | "ByteStringNull" => SerializerId::PRIMITIVE_BYTESTRING,
    | "StringNull" => SerializerId::PRIMITIVE_STRING,
    | other => panic!("unexpected serializer {other}"),
  };
  let serializer = api.serializer_by_identity(id).unwrap();
  let null = NullSerializer::null_message();
  let bytes = match check.carrier.as_str() {
    | "ArrayCarrier" => serializer.to_binary(&null)?,
    | "BufferCarrier" => {
      let mut buffer = ByteBuffer::allocate(8);
      serializer.as_byte_buffer().unwrap().to_binary_into(&null, &mut buffer)?;
      buffer.flip();
      buffer.take_remaining().to_vec()
    },
    | other => panic!("unexpected carrier {other}"),
  };
  match bytes.as_slice() {
    | [] => Ok("OkEmpty"),
    | [0, 0, 0, 0] if id == SerializerId::PRIMITIVE_INT => Ok("OkZero"),
    | [0, 0, 0, 0, 0, 0, 0, 0] if id == SerializerId::PRIMITIVE_LONG => Ok("OkZero"),
    | other => panic!("unexpected null encoding {other:?}"),
  }
}

fn replay(steps: &[Step]) -> Result<(), (&str, &str, &str)> {
  let system = ActorSystem::with_setup("PrimitiveBounds", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let api = system.extension(&SerializationExtension).unwrap();
  assert_eq!(steps[0].action, "init");
  assert_eq!(steps[0].last_check.kind, "IdleCheck");
  assert!(steps.len() > 1);
  for step in &steps[1..] {
    let check = &step.last_check;
    let observed = match check.kind.as_str() {
      | "FixedDecode" => decode(&api, check),
      | "NullEncode" => encode_null(&api, check),
      | other => panic!("unexpected check {other}"),
    }
    .unwrap_or_else(|error| match error.kind() {
      | SerializationErrorKind::ArrayUnderflow => "ArrayUnderflow",
      | SerializationErrorKind::BufferUnderflow => "BufferUnderflow",
      | SerializationErrorKind::IllegalArgument => "IllegalArgument",
      | SerializationErrorKind::NullPointer => "NullPointer",
      | other => panic!("unexpected error {other:?}"),
    });
    if observed != check.outcome {
      return Err((&step.action, &check.outcome, observed));
    }
  }
  Ok(())
}

#[test]
fn serializer_boundaries_follow_quint() {
  let runs = runs();
  replay(&runs.short_array_returns_array_underflow_test).unwrap();
  replay(&runs.boolean_flag_byte_boundary_test).unwrap();
  replay(&runs.null_encoding_by_serializer_test).unwrap();
}

#[test]
fn rejects_wrong_carrier_flag_and_null_outcomes() {
  let runs = runs();
  assert_eq!(
    replay(&runs.mutant_short_array_as_buffer_underflow_test),
    Err(("mutantShortArrayAsBufferUnderflow", "BufferUnderflow", "ArrayUnderflow"))
  );
  assert_eq!(
    replay(&runs.mutant_lenient_boolean_flag_test),
    Err(("mutantLenientBooleanFlag", "Ok", "IllegalArgument"))
  );
  assert_eq!(
    replay(&runs.mutant_null_string_as_empty_test),
    Err(("mutantNullStringAsEmpty", "OkEmpty", "NullPointer"))
  );
}
