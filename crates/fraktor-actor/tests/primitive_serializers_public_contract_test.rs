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

mod serialization_support {
  #[allow(dead_code, reason = "this test uses only start from the shared fixture")]
  mod fixture;

  pub(super) use fixture::start;
}

use std::{fmt::Write as _, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::{byte_iterator::ByteOrder, byte_string::ByteString, ByteBuffer},
  message::Message,
  serialization::{
    NullSerializer, Serialization, SerializationError, SerializationErrorKind, SerializationExtension,
    SerializationSettings, Serializer, SerializerId,
  },
};
use serialization_support::start;

const CASES: &str = include_str!("serialization_tables/cases.tsv");
const BOUNDS: &str = include_str!("serialization_tables/serialization-bounds.tsv");
const VECTORS: &str = include_str!("serialization_tables/vectors.tsv");
const WRONG_TYPE: &str = include_str!("serialization_tables/wrong-type.tsv");
const NULL_VALUE: &str = include_str!("serialization_tables/null-value.tsv");

const CASES_HEADER: &str = "type\toperation\tinput\tresult\toutput";
const BOUNDS_HEADER: &str = "type\toperation\tcarrier\tinput\tbuffer_capacity\tresult\toutput_or_error\tposition_before\tposition_after\tremaining_after";
const VECTOR_HEADER: &str = "type\tserializer_id\tapi\tvalue\tfragments_hex\tbefore_position_remaining_hex\tafter_position_remaining_hex\tpublic_result\tsettled_rust_kind";

/// Pekko exception name, settled Rust kind name, product kind.
const ERROR_KINDS: [(&str, &str, SerializationErrorKind); 6] = [
  ("IllegalArgumentException", "IllegalArgument", SerializationErrorKind::IllegalArgument),
  ("ClassCastException", "ClassCast", SerializationErrorKind::ClassCast),
  ("NullPointerException", "NullPointer", SerializationErrorKind::NullPointer),
  ("BufferOverflowException", "BufferOverflow", SerializationErrorKind::BufferOverflow),
  ("BufferUnderflowException", "BufferUnderflow", SerializationErrorKind::BufferUnderflow),
  ("ArrayIndexOutOfBoundsException", "ArrayUnderflow", SerializationErrorKind::ArrayUnderflow),
];

#[test]
fn cases_tsv_rows_match_builtin_serializers_with_buffers_built_by_allocate_put_slice_flip() {
  let (_system, serialization) = serialization();
  let run = run_table("cases.tsv", CASES, CASES_HEADER, |fields| {
    let &[kind, operation, input, result, output] = fields else {
      return Row::Checked(Err(format!("expected 5 columns, got {}", fields.len())));
    };
    if kind == "AddressFromUriString" {
      return Row::Skipped;
    }
    Row::Checked(check_case(&serialization, kind, operation, input, result, output))
  });
  run.assert_counts(155, 9);
}

#[test]
fn serialization_bounds_tsv_rows_match_arrays_and_little_endian_buffers_built_by_allocate_put_slice_flip() {
  let (_system, serialization) = serialization();
  let run = run_table("serialization-bounds.tsv", BOUNDS, BOUNDS_HEADER, |fields| {
    Row::Checked(check_bound(&serialization, fields))
  });
  run.assert_counts(23, 0);
}

#[test]
fn vectors_tsv_rows_match_buffer_writes_up_to_the_limit_including_fragmented_byte_strings() {
  let (_system, serialization) = serialization();
  let run =
    run_table("vectors.tsv", VECTORS, VECTOR_HEADER, |fields| Row::Checked(check_vector(&serialization, fields)));
  run.assert_counts(14, 0);
}

#[test]
fn wrong_type_tsv_rows_reject_a_foreign_value_and_leave_the_buffer_up_to_the_limit_unchanged() {
  let (_system, serialization) = serialization();
  let run =
    run_table("wrong-type.tsv", WRONG_TYPE, VECTOR_HEADER, |fields| Row::Checked(check_vector(&serialization, fields)));
  run.assert_counts(6, 0);
}

#[test]
fn null_value_tsv_rows_match_the_null_message_given_to_builtin_and_null_serializers() {
  let (_system, serialization) = serialization();
  let run = run_table("null-value.tsv", NULL_VALUE, VECTOR_HEADER, |fields| {
    Row::Checked(check_null_value(&serialization, fields))
  });
  run.assert_counts(16, 0);
}

/// Empty bytes stand for both the null message (id 0) and the empty string (id 20); the id alone tells them apart.
#[test]
fn null_and_empty_string_share_empty_bytes_and_are_told_apart_by_serializer_id() {
  let (_system, serialization) = serialization();
  let null_row = |api: &str| table_row(NULL_VALUE, |fields| fields[0] == "null" && fields[2] == api);
  let empty_string_row = |operation: &str| table_row(CASES, |fields| fields[..3] == ["String", operation, ""]);

  let null_id = returned(&null_row("Serialization.findSerializerFor(Object)")[7], "serializer-id=", "");
  let null_bytes = returned(&null_row("Serialization.serialize(Object)")[7], "Success(byte[]:", ")");
  let null_round_trip = &null_row("Serialization.deserialize(byte[],int,String)");
  let empty_id = empty_string_row("identify")[4].split(';').next().unwrap().to_owned();
  let empty_bytes = empty_string_row("encode")[4].clone();
  let empty_decoded = empty_string_row("decode")[4].clone();
  assert_ne!(null_id, empty_id, "tables: the null message and the empty string have different serializer ids");
  assert_eq!(null_bytes, empty_bytes, "tables: both serialize to the same bytes");
  assert_eq!(null_round_trip[7], "return:Success(null)", "tables: id 0 turns the empty bytes back into null");

  let null_message = NullSerializer::null_message();
  let empty_string = Message::new(parse_code_points(&empty_decoded).unwrap());
  let id_of = |message: &Message| {
    must(serialization.find_serializer_for(message), "find_serializer_for").identifier().value().to_string()
  };
  assert_eq!(id_of(&null_message), null_id, "find_serializer_for(null_message())");
  assert_eq!(id_of(&empty_string), empty_id, "find_serializer_for(empty string)");
  let bytes = parse_hex(&empty_bytes).unwrap();
  assert_eq!(must(serialization.serialize(&null_message), "serialize"), bytes, "serialize(null_message())");
  assert_eq!(must(serialization.serialize(&empty_string), "serialize"), bytes, "serialize(empty string)");

  let as_null = must(serialization.deserialize(&bytes, SerializerId::new(null_id.parse().unwrap()), ""), "deserialize");
  assert!(NullSerializer::is_null_message(&as_null), "deserialize(empty bytes, null id) is the null message");
  let as_string =
    must(serialization.deserialize(&bytes, SerializerId::new(empty_id.parse().unwrap()), ""), "deserialize");
  assert!(!NullSerializer::is_null_message(&as_string), "deserialize(empty bytes, string id) is not the null message");
  assert_eq!(Primitive::String.render(&as_string).unwrap(), empty_decoded, "deserialize(empty bytes, string id)");
}

/// SCN-SER-014: every leading flag byte `0x00..=0xff` is checked for both array and buffer decoding,
/// including the signed-byte diagnostic for bytes other than 0 and 1.
#[test]
fn boolean_flag_bytes_cover_all_256_values_with_signed_byte_diagnostics_for_arrays_and_buffers() {
  let (_system, serialization) = serialization();
  let id = SerializerId::PRIMITIVE_BOOLEAN;

  for byte in 0..=u8::MAX {
    let expected = match byte {
      | 0 => Ok(false),
      | 1 => Ok(true),
      | other => {
        Err((SerializationErrorKind::IllegalArgument, format!("Non boolean flag byte: {}", i8::from_ne_bytes([other]))))
      },
    };

    let from_array = serialization
      .deserialize(&[byte], id, "")
      .map(|message| *message.downcast_ref::<bool>().expect("decoded boolean payload"))
      .map_err(|error| (error.kind(), error.message().to_owned()));
    assert_eq!(from_array, expected, "array decode for flag byte 0x{byte:02x}");

    let mut buffer = prepared_buffer(None, &[byte], 0).unwrap();
    let from_buffer = serialization
      .deserialize_buffer(&mut buffer, id, "")
      .map(|message| *message.downcast_ref::<bool>().expect("decoded boolean payload"))
      .map_err(|error| (error.kind(), error.message().to_owned()));
    assert_eq!(from_buffer, expected, "buffer decode for flag byte 0x{byte:02x}");
    assert_eq!(buffer.position(), 1, "buffer position after reading flag byte 0x{byte:02x}");
    assert_eq!(buffer.remaining(), 0, "buffer remaining after reading flag byte 0x{byte:02x}");
  }
}

/// SCN-SER-022: binding the abstract `org.apache.pekko.util.ByteString` name selects that serializer
/// once the concrete representation bindings are cleared, while concrete bindings still take precedence.
#[test]
fn abstract_byte_string_binding_selects_configured_serializer_when_concrete_bindings_are_cleared() {
  const ABSTRACT: &str = "org.apache.pekko.util.ByteString";
  let message = Message::new(ByteString::from_string("hello"));

  let (_default_system, defaults) = serialization();
  let abstract_type = defaults.types().by_name(ABSTRACT).expect("abstract ByteString name is registered");
  let concrete_type =
    defaults.types().by_name("org.apache.pekko.util.ByteString$ByteString1C").expect("concrete ByteString1C name");
  assert!(Arc::ptr_eq(
    &must(defaults.serializer_for(abstract_type), "serializer_for(abstract)"),
    &must(defaults.serializer_for(concrete_type), "serializer_for(concrete)"),
  ));

  let both_settings = SerializationSettings::default().with_binding(ABSTRACT, "primitive-string");
  let _both_system = start("AbstractAndConcreteByteString", ActorSystemSetup::empty().with_setup(both_settings));
  let both = _both_system.extension(&SerializationExtension).unwrap();
  assert_eq!(
    must(both.find_serializer_for(&message), "find_serializer_for(both)").identifier(),
    SerializerId::PRIMITIVE_BYTESTRING,
  );

  let mut only_abstract_settings = SerializationSettings::default().with_binding(ABSTRACT, "primitive-string");
  for representation in ["ByteString1C", "ByteString1", "ByteString2", "ByteStrings"] {
    only_abstract_settings = only_abstract_settings.with_binding(&format!("{ABSTRACT}${representation}"), "none");
  }
  let _only_abstract_system =
    start("AbstractOnlyByteString", ActorSystemSetup::empty().with_setup(only_abstract_settings));
  let only_abstract = _only_abstract_system.extension(&SerializationExtension).unwrap();
  assert_eq!(
    must(only_abstract.find_serializer_for(&message), "find_serializer_for(only_abstract)").identifier(),
    SerializerId::PRIMITIVE_STRING,
  );
}

/// A value that no built-in serializer handles; the tables call it `Object` and `new Object()`.
struct Object;

fn serialization() -> (ActorSystem, Arc<Serialization>) {
  let system = start("PrimitiveSerializers", ActorSystemSetup::empty());
  let serialization = system.extension(&SerializationExtension).unwrap();
  (system, serialization)
}

enum Row {
  Checked(Result<(), String>),
  Skipped,
}

struct TableRun {
  table: &'static str,
  checked: usize,
  skipped: usize,
  failures: Vec<String>,
}

impl TableRun {
  fn assert_counts(&self, checked: usize, skipped: usize) {
    assert!(
      self.failures.is_empty() && self.checked == checked && self.skipped == skipped,
      "{}: checked {} rows (contract {checked}), skipped {} rows (contract {skipped}), {} mismatched\n{}",
      self.table,
      self.checked,
      self.skipped,
      self.failures.len(),
      self.failures.join("\n"),
    );
  }
}

fn run_table(table: &'static str, text: &str, header: &str, mut check: impl FnMut(&[&str]) -> Row) -> TableRun {
  let mut lines = text.lines();
  assert_eq!(lines.next(), Some(header), "{table}: header");
  let mut run = TableRun { table, checked: 0, skipped: 0, failures: Vec::new() };
  for (index, line) in lines.enumerate() {
    let fields: Vec<&str> = line.split('\t').collect();
    match check(&fields) {
      | Row::Skipped => run.skipped += 1,
      | Row::Checked(outcome) => {
        run.checked += 1;
        if let Err(mismatch) = outcome {
          run.failures.push(format!("{table}:{} {line:?}\n    {mismatch}", index + 2));
        }
      },
    }
  }
  run
}

#[derive(Clone, Copy)]
enum Primitive {
  Integer,
  Long,
  Boolean,
  String,
  Bytes,
  ByteString,
}

impl Primitive {
  fn parse(name: &str) -> Result<Self, String> {
    match name {
      | "Integer" => Ok(Self::Integer),
      | "Long" => Ok(Self::Long),
      | "Boolean" => Ok(Self::Boolean),
      | "String" => Ok(Self::String),
      | "byte[]" => Ok(Self::Bytes),
      | "ByteString" => Ok(Self::ByteString),
      | _ => Err(format!("unknown type {name:?}")),
    }
  }

  const fn id(self) -> SerializerId {
    match self {
      | Self::Integer => SerializerId::PRIMITIVE_INT,
      | Self::Long => SerializerId::PRIMITIVE_LONG,
      | Self::Boolean => SerializerId::PRIMITIVE_BOOLEAN,
      | Self::String => SerializerId::PRIMITIVE_STRING,
      | Self::Bytes => SerializerId::BYTES,
      | Self::ByteString => SerializerId::PRIMITIVE_BYTESTRING,
    }
  }

  fn message(self, input: &str) -> Result<Message, String> {
    let message = match self {
      | Self::Integer => Message::new(input.parse::<i32>().map_err(|error| format!("{input:?}: {error}"))?),
      | Self::Long => Message::new(input.parse::<i64>().map_err(|error| format!("{input:?}: {error}"))?),
      | Self::Boolean => Message::new(input.parse::<bool>().map_err(|error| format!("{input:?}: {error}"))?),
      | Self::String => Message::new(parse_code_points(input)?),
      | Self::Bytes => Message::new(parse_hex(input)?),
      | Self::ByteString => Message::new(byte_string(&parse_hex(input)?)),
    };
    Ok(message)
  }

  fn render(self, message: &Message) -> Result<String, String> {
    let rendered = match self {
      | Self::Integer => message.downcast_ref::<i32>().map(i32::to_string),
      | Self::Long => message.downcast_ref::<i64>().map(i64::to_string),
      | Self::Boolean => message.downcast_ref::<bool>().map(bool::to_string),
      | Self::String => message.downcast_ref::<String>().map(|value| code_points(value)),
      | Self::Bytes => message.downcast_ref::<Vec<u8>>().map(|value| hex(value)),
      | Self::ByteString => message.downcast_ref::<ByteString>().map(|value| hex(&value.to_vec())),
    };
    rendered.ok_or_else(|| format!("decoded payload has type {}", message.payload_type_name()))
  }
}

#[derive(PartialEq)]
enum Outcome {
  Value(String),
  Error(SerializationErrorKind),
}

impl Outcome {
  fn of(actual: Result<String, SerializationError>) -> Self {
    actual.map_or_else(|error| Self::Error(error.kind()), Self::Value)
  }

  fn expected(result: &str, output: &str) -> Result<Self, String> {
    match result {
      | "ok" => Ok(Self::Value(output.to_owned())),
      | "error" => exception_kind(output).map(Self::Error),
      | _ => Err(format!("unknown result {result:?}")),
    }
  }

  fn describe(&self) -> String {
    match self {
      | Self::Value(value) => format!("ok {value:?}"),
      | Self::Error(kind) => format!("error {}", kind_name(*kind)),
    }
  }
}

fn compare_outcome(expected: &Outcome, actual: &Outcome) -> Result<(), String> {
  if expected == actual {
    Ok(())
  } else {
    Err(format!("expected {}, actual {}", expected.describe(), actual.describe()))
  }
}

fn compare_text(what: &str, expected: &str, actual: &str) -> Result<(), String> {
  if expected == actual {
    Ok(())
  } else {
    Err(format!("{what}: expected {expected:?}, actual {actual:?}"))
  }
}

fn exception_kind(exception: &str) -> Result<SerializationErrorKind, String> {
  ERROR_KINDS
    .iter()
    .find(|(name, ..)| *name == exception)
    .map(|&(.., kind)| kind)
    .ok_or_else(|| format!("unmapped exception {exception:?}"))
}

fn settled_kind(name: &str) -> Result<SerializationErrorKind, String> {
  ERROR_KINDS
    .iter()
    .find(|(_, settled, _)| *settled == name)
    .map(|&(.., kind)| kind)
    .ok_or_else(|| format!("unmapped Rust kind {name:?}"))
}

fn kind_name(kind: SerializationErrorKind) -> &'static str {
  ERROR_KINDS.iter().find(|entry| entry.2 == kind).map_or("a kind outside the tables", |entry| entry.1)
}

fn check_case(
  serialization: &Serialization,
  kind: &str,
  operation: &str,
  input: &str,
  result: &str,
  output: &str,
) -> Result<(), String> {
  let primitive = Primitive::parse(kind)?;
  let expected = Outcome::expected(result, output)?;
  let actual = match operation {
    | "identify" => {
      let message = primitive.message(input)?;
      Outcome::of(
        serialization
          .find_serializer_for(&message)
          .map(|serializer| format!("{};manifest={}", serializer.identifier().value(), serializer.include_manifest())),
      )
    },
    | "encode" => encode_array(serialization, &primitive.message(input)?),
    | "decode" => decode_array(serialization, primitive, input)?,
    | "encode-wrong-type" => {
      compare_text("encode-wrong-type input", "Object", input)?;
      let serializer = serializer_by_id(serialization, primitive.id())?;
      Outcome::of(serializer.to_binary(&Message::new(Object)).map(|bytes| hex(&bytes)))
    },
    | "encode-buffer-BIG_ENDIAN" | "encode-buffer-LITTLE_ENDIAN" => {
      let order = if operation.ends_with("BIG_ENDIAN") { ByteOrder::BigEndian } else { ByteOrder::LittleEndian };
      let mut buffer = prepared_buffer(Some(order), &[0; 64], 1)?;
      match encode_into(serialization, &primitive.message(input)?, &mut buffer)? {
        | Outcome::Value(written) => Outcome::Value(format!("{written};pos={}", buffer.position())),
        | error => error,
      }
    },
    | "encode-buffer-capacity-0" => {
      let mut buffer = prepared_buffer(None, &[], 0)?;
      match encode_into(serialization, &primitive.message(input)?, &mut buffer)? {
        | Outcome::Value(_) => Outcome::Value(format!("pos={}", buffer.position())),
        | error => error,
      }
    },
    | "decode-buffer-BIG_ENDIAN" | "decode-buffer-LITTLE_ENDIAN" => {
      let order = if operation.ends_with("BIG_ENDIAN") { ByteOrder::BigEndian } else { ByteOrder::LittleEndian };
      let mut content = vec![0];
      content.extend(parse_hex(input)?);
      let mut buffer = prepared_buffer(Some(order), &content, 1)?;
      match decode_from(serialization, primitive, &mut buffer)? {
        | Outcome::Value(value) => Outcome::Value(format!("{value};pos={}", buffer.position())),
        | error => error,
      }
    },
    | _ => return Err(format!("unknown operation {operation:?}")),
  };
  compare_outcome(&expected, &actual)
}

fn check_bound(serialization: &Serialization, fields: &[&str]) -> Result<(), String> {
  let &[kind, operation, carrier, input, capacity, result, output, before, after, remaining] = fields else {
    return Err(format!("expected 10 columns, got {}", fields.len()));
  };
  let primitive = Primitive::parse(kind)?;
  let expected = Outcome::expected(result, output)?;
  match carrier {
    | "array" => {
      compare_text("array row buffer columns", "-\t-\t-\t-", &[capacity, before, after, remaining].join("\t"))?;
      let actual = match operation {
        | "encode" => encode_array(serialization, &primitive.message(input)?),
        | "decode" => decode_array(serialization, primitive, input)?,
        | _ => return Err(format!("unknown operation {operation:?}")),
      };
      compare_outcome(&expected, &actual)
    },
    | "buffer" => {
      let capacity = parse_usize(capacity)?;
      let position = parse_usize(before)?;
      let mut content = vec![0; position];
      match operation {
        | "encode" => content.resize(position + capacity, 0),
        | "decode" => content.extend(parse_hex(input)?),
        | _ => return Err(format!("unknown operation {operation:?}")),
      }
      let mut buffer = prepared_buffer(Some(ByteOrder::LittleEndian), &content, position)?;
      compare_text("remaining before (buffer_capacity)", &capacity.to_string(), &buffer.remaining().to_string())?;
      let actual = match operation {
        | "encode" => encode_into(serialization, &primitive.message(input)?, &mut buffer)?,
        | _ => decode_from(serialization, primitive, &mut buffer)?,
      };
      let outcome = compare_outcome(&expected, &actual);
      let state = compare_text(
        "buffer after",
        &format!("position {before} -> {after}, remaining {remaining}"),
        &format!("position {position} -> {}, remaining {}", buffer.position(), buffer.remaining()),
      );
      join_mismatches([outcome, state])
    },
    | _ => Err(format!("unknown carrier {carrier:?}")),
  }
}

/// Rows of `vectors.tsv` and `wrong-type.tsv`; both tables share one header.
fn check_vector(serialization: &Serialization, fields: &[&str]) -> Result<(), String> {
  let &[_, id, api, value, fragments, before, after, public_result, settled] = fields else {
    return Err(format!("expected 9 columns, got {}", fields.len()));
  };
  let expected = expected_vector_outcome(public_result, settled)?;
  let id = SerializerId::new(id.parse::<i32>().map_err(|error| format!("serializer_id {id:?}: {error}"))?);
  let serializer = serializer_by_id(serialization, id)?;
  let message = || -> Result<Message, String> {
    match (value, fragments) {
      | ("new Object()", "-") => Ok(Message::new(Object)),
      | (_, "-") => Err(format!("value {value:?} has no fragments")),
      | _ => Ok(Message::new(fragmented_byte_string(fragments)?)),
    }
  };
  match api {
    | "Serializer.toBinary(Object)" => {
      compare_text("array row buffer columns", "-\t-", &[before, after].join("\t"))?;
      let actual = serializer.to_binary(&message()?).map(|_| VectorOutcome::Returned);
      compare_vector(&expected, &VectorOutcome::of(actual))
    },
    | "ByteBufferSerializer.toBinary(Object,ByteBuffer)" => {
      let (position, content) = state_up_to_limit(before)?;
      let expected_after = state_up_to_limit(after)
        .map(|(after_position, bytes)| format!("{after_position},{},{}", bytes.len() - after_position, hex(&bytes)))?;
      let actual = write_vector(&*serializer, &message()?, &content, position)?;
      let fragmented = fragments.contains('+');
      let flat_agrees = if fragmented {
        let flat = Message::new(byte_string(&parse_hex(&fragments.replace('+', ""))?));
        let flat_actual = write_vector(&*serializer, &flat, &content, position)?;
        compare_text("fragmented vs unfragmented ByteString", &flat_actual.describe(), &actual.describe())
      } else {
        Ok(())
      };
      join_mismatches([
        compare_vector(&expected, &actual.outcome),
        compare_text("buffer after (position,remaining,bytes up to the limit)", &expected_after, &actual.state),
        flat_agrees,
      ])
    },
    | _ => Err(format!("unknown api {api:?}")),
  }
}

#[derive(PartialEq)]
enum VectorOutcome {
  Returned,
  Threw(SerializationErrorKind),
}

impl VectorOutcome {
  fn of(actual: Result<Self, SerializationError>) -> Self {
    actual.unwrap_or_else(|error| Self::Threw(error.kind()))
  }

  fn describe(&self) -> String {
    match self {
      | Self::Returned => "return".to_owned(),
      | Self::Threw(kind) => format!("throw {}", kind_name(*kind)),
    }
  }
}

struct VectorWrite {
  outcome: VectorOutcome,
  state: String,
}

impl VectorWrite {
  fn describe(&self) -> String {
    format!("{} with buffer {}", self.outcome.describe(), self.state)
  }
}

fn expected_vector_outcome(public_result: &str, settled: &str) -> Result<VectorOutcome, String> {
  match public_result.split_once(':') {
    | Some(("return", "void")) => {
      compare_text("settled_rust_kind of a returning row", "-", settled)?;
      Ok(VectorOutcome::Returned)
    },
    | Some(("throw", class)) => {
      let exception = class.rsplit('.').next().unwrap_or(class);
      let from_exception = exception_kind(exception)?;
      let from_settled = settled_kind(settled)?;
      if from_exception == from_settled {
        Ok(VectorOutcome::Threw(from_settled))
      } else {
        Err(format!("public_result {public_result:?} and settled_rust_kind {settled:?} disagree"))
      }
    },
    | _ => Err(format!("unknown public_result {public_result:?}")),
  }
}

fn compare_vector(expected: &VectorOutcome, actual: &VectorOutcome) -> Result<(), String> {
  if expected == actual {
    Ok(())
  } else {
    Err(format!("expected {}, actual {}", expected.describe(), actual.describe()))
  }
}

fn write_vector(
  serializer: &dyn Serializer,
  message: &Message,
  content: &[u8],
  position: usize,
) -> Result<VectorWrite, String> {
  let buffer_serializer = serializer
    .as_byte_buffer()
    .ok_or_else(|| format!("serializer {} has no buffer API", serializer.identifier().value()))?;
  let mut buffer = prepared_buffer(None, content, position)?;
  let outcome =
    VectorOutcome::of(buffer_serializer.to_binary_into(message, &mut buffer).map(|()| VectorOutcome::Returned));
  let (after_position, after_remaining) = (buffer.position(), buffer.remaining());
  let state = format!("{after_position},{after_remaining},{}", hex(&bytes_up_to_limit(&mut buffer)));
  Ok(VectorWrite { outcome, state })
}

/// Reads a `position,remaining,hex` cell as the position and the bytes up to the limit (`position + remaining`).
/// Bytes past the limit stay unchecked: the product buffer is built by `allocate` and `flip`, which cannot hold them.
fn state_up_to_limit(state: &str) -> Result<(usize, Vec<u8>), String> {
  let mut parts = state.splitn(3, ',');
  let (Some(position), Some(remaining), Some(bytes)) = (parts.next(), parts.next(), parts.next()) else {
    return Err(format!("buffer state {state:?} is not position,remaining,hex"));
  };
  let (position, limit) = (parse_usize(position)?, parse_usize(position)? + parse_usize(remaining)?);
  let mut bytes = parse_hex(bytes)?;
  if bytes.len() < limit {
    return Err(format!("buffer state {state:?} has fewer than {limit} bytes"));
  }
  bytes.truncate(limit);
  Ok((position, bytes))
}

fn serializer_by_id(serialization: &Serialization, id: SerializerId) -> Result<Arc<dyn Serializer>, String> {
  serialization.serializer_by_identity(id).ok_or_else(|| format!("no serializer with id {}", id.value()))
}

fn encode_array(serialization: &Serialization, message: &Message) -> Outcome {
  Outcome::of(
    serialization
      .find_serializer_for(message)
      .and_then(|serializer| serializer.to_binary(message))
      .map(|bytes| hex(&bytes)),
  )
}

fn decode_array(serialization: &Serialization, primitive: Primitive, input: &str) -> Result<Outcome, String> {
  let bytes = parse_hex(input)?;
  match serialization.deserialize(&bytes, primitive.id(), "") {
    | Ok(message) => primitive.render(&message).map(Outcome::Value),
    | Err(error) => Ok(Outcome::Error(error.kind())),
  }
}

/// Encodes through `to_binary_into` and renders the bytes between the starting position and the final position.
fn encode_into(serialization: &Serialization, message: &Message, buffer: &mut ByteBuffer) -> Result<Outcome, String> {
  let serializer = match serialization.find_serializer_for(message) {
    | Ok(serializer) => serializer,
    | Err(error) => return Ok(Outcome::Error(error.kind())),
  };
  let buffer_serializer = serializer
    .as_byte_buffer()
    .ok_or_else(|| format!("serializer {} has no buffer API", serializer.identifier().value()))?;
  let start = buffer.position();
  if let Err(error) = buffer_serializer.to_binary_into(message, buffer) {
    return Ok(Outcome::Error(error.kind()));
  }
  let end = buffer.position();
  let remaining = buffer.remaining();
  let written = bytes_up_to_limit(buffer)
    .get(start..end)
    .map(hex)
    .ok_or_else(|| format!("position moved from {start} to {end}"))?;
  restore_position(buffer, end, remaining)?;
  Ok(Outcome::Value(written))
}

fn decode_from(
  serialization: &Serialization,
  primitive: Primitive,
  buffer: &mut ByteBuffer,
) -> Result<Outcome, String> {
  match serialization.deserialize_buffer(buffer, primitive.id(), "") {
    | Ok(message) => primitive.render(&message).map(Outcome::Value),
    | Err(error) => Ok(Outcome::Error(error.kind())),
  }
}

/// Builds the "before" state: `allocate(content.len())`, `put_slice(content)`, `flip` (limit = content.len()),
/// then `get_u8` up to `position`. The state is read back before any serializer runs.
fn prepared_buffer(order: Option<ByteOrder>, content: &[u8], position: usize) -> Result<ByteBuffer, String> {
  let allocated = ByteBuffer::allocate(content.len());
  let mut buffer = match order {
    | Some(order) => allocated.with_order(order),
    | None => allocated,
  };
  buffer.put_slice(content).map_err(|_| format!("setup: put_slice of {} bytes failed", content.len()))?;
  buffer.flip();
  restore_position(&mut buffer, position, content.len() - position)?;
  Ok(buffer)
}

/// Rewinds, moves forward with `get_u8`, then checks `position()` and `remaining()`.
fn restore_position(buffer: &mut ByteBuffer, position: usize, remaining: usize) -> Result<(), String> {
  buffer.rewind();
  for _ in 0..position {
    buffer.get_u8().map_err(|_| format!("setup: get_u8 failed before position {position}"))?;
  }
  compare_text(
    "buffer state rebuilt with rewind and get_u8",
    &format!("position {position}, remaining {remaining}"),
    &format!("position {}, remaining {}", buffer.position(), buffer.remaining()),
  )
}

/// Reads every byte up to the limit with `rewind` and `take_remaining`; the position ends at the limit.
fn bytes_up_to_limit(buffer: &mut ByteBuffer) -> Vec<u8> {
  buffer.rewind();
  buffer.take_remaining().to_vec()
}

fn byte_string(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

/// `1122+334455` becomes `ByteString(1122).concat(ByteString(334455))`, which keeps one slice per fragment.
fn fragmented_byte_string(fragments: &str) -> Result<ByteString, String> {
  let parts = fragments.split('+').map(parse_hex).collect::<Result<Vec<_>, _>>()?;
  let value = parts
    .iter()
    .map(|part| byte_string(part))
    .reduce(|joined, part| joined.concat(&part))
    .unwrap_or_else(ByteString::empty);
  let slices = value.as_non_empty_byte_slices().count();
  if parts.len() > 1 && slices != parts.len() {
    return Err(format!("setup: {fragments:?} built {slices} slices, not {}", parts.len()));
  }
  Ok(value)
}

fn join_mismatches<const N: usize>(checks: [Result<(), String>; N]) -> Result<(), String> {
  let mismatches: Vec<String> = checks.into_iter().filter_map(Result::err).collect();
  if mismatches.is_empty() {
    Ok(())
  } else {
    Err(mismatches.join("\n    "))
  }
}

fn parse_usize(text: &str) -> Result<usize, String> {
  text.parse().map_err(|error| format!("{text:?}: {error}"))
}

fn parse_hex(text: &str) -> Result<Vec<u8>, String> {
  if !text.len().is_multiple_of(2) || !text.is_ascii() {
    return Err(format!("{text:?} is not hex bytes"));
  }
  (0..text.len())
    .step_by(2)
    .map(|at| u8::from_str_radix(&text[at..at + 2], 16).map_err(|error| format!("{text:?}: {error}")))
    .collect()
}

fn hex(bytes: &[u8]) -> String {
  bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
    let _ = write!(out, "{byte:02x}");
    out
  })
}

fn parse_code_points(text: &str) -> Result<String, String> {
  text
    .split_terminator(',')
    .map(|code| {
      code
        .strip_prefix("U+")
        .and_then(|digits| u32::from_str_radix(digits, 16).ok())
        .and_then(char::from_u32)
        .ok_or_else(|| format!("{code:?} is not a U+ code point"))
    })
    .collect()
}

fn code_points(text: &str) -> String {
  text.chars().map(|ch| format!("U+{:04X}", u32::from(ch))).collect::<Vec<_>>().join(",")
}

/// A `public_result` of `null-value.tsv`: the text after `return:`, or the kind a `throw:` row settles on.
#[derive(PartialEq)]
enum NullOutcome {
  Returned(String),
  Threw(SerializationErrorKind),
}

impl NullOutcome {
  fn expected(public_result: &str, settled: &str) -> Result<Self, String> {
    match public_result.strip_prefix("return:") {
      | Some(returned) => {
        compare_text("settled_rust_kind of a returning row", "-", settled)?;
        Ok(Self::Returned(returned.to_owned()))
      },
      | None => match expected_vector_outcome(public_result, settled)? {
        | VectorOutcome::Threw(kind) => Ok(Self::Threw(kind)),
        | VectorOutcome::Returned => Err(format!("unknown public_result {public_result:?}")),
      },
    }
  }

  fn of(actual: Result<String, SerializationError>) -> Self {
    actual.map_or_else(|error| Self::Threw(error.kind()), Self::Returned)
  }

  fn describe(&self) -> String {
    match self {
      | Self::Returned(value) => format!("return:{value}"),
      | Self::Threw(kind) => format!("throw {}", kind_name(*kind)),
    }
  }
}

fn check_null_value(serialization: &Serialization, fields: &[&str]) -> Result<(), String> {
  let &[_, id, api, value, fragments, before, after, public_result, settled] = fields else {
    return Err(format!("expected 9 columns, got {}", fields.len()));
  };
  compare_text("fragments_hex", "-", fragments)?;
  let expected = NullOutcome::expected(public_result, settled)?;
  let message = || -> Result<Message, String> {
    match value {
      | "null" => Ok(NullSerializer::null_message()),
      | "new Object()" => Ok(Message::new(Object)),
      | _ => Err(format!("unknown value {value:?}")),
    }
  };
  let serializer_id =
    || id.parse::<i32>().map(SerializerId::new).map_err(|error| format!("serializer_id {id:?}: {error}"));
  if api != "ByteBufferSerializer.toBinary(Object,ByteBuffer)" {
    compare_text("array row buffer columns", "-\t-", &[before, after].join("\t"))?;
  }
  let actual = match api {
    | "Serializer.toBinary(Object)" => {
      let serializer = serializer_by_id(serialization, serializer_id()?)?;
      NullOutcome::of(serializer.to_binary(&message()?).map(|bytes| format!("byte[]:{}", hex(&bytes))))
    },
    | "ByteBufferSerializer.toBinary(Object,ByteBuffer)" => {
      let serializer = serializer_by_id(serialization, serializer_id()?)?;
      let (position, content) = state_up_to_limit(before)?;
      let expected_after = state_up_to_limit(after)
        .map(|(after_position, bytes)| format!("{after_position},{},{}", bytes.len() - after_position, hex(&bytes)))?;
      let write = write_vector(&*serializer, &message()?, &content, position)?;
      let outcome = match write.outcome {
        | VectorOutcome::Returned => NullOutcome::Returned("void".to_owned()),
        | VectorOutcome::Threw(kind) => NullOutcome::Threw(kind),
      };
      return join_mismatches([
        compare_null(&expected, &outcome),
        compare_text("buffer after (position,remaining,bytes up to the limit)", &expected_after, &write.state),
      ]);
    },
    | "Serialization.findSerializerFor(Object)" => NullOutcome::of(
      serialization
        .find_serializer_for(&message()?)
        .map(|serializer| format!("serializer-id={}", serializer.identifier().value())),
    ),
    | "Serialization.serialize(Object)" => {
      NullOutcome::of(serialization.serialize(&message()?).map(|bytes| format!("Success(byte[]:{})", hex(&bytes))))
    },
    | "Serialization.deserialize(byte[],int,String)" => {
      compare_text("deserialize arguments", "array=empty;manifest=empty", value)?;
      NullOutcome::of(serialization.deserialize(&[], serializer_id()?, "").map(|message| {
        if NullSerializer::is_null_message(&message) {
          "Success(null)".to_owned()
        } else {
          format!("Success({})", message.payload_type_name())
        }
      }))
    },
    | _ => return Err(format!("unknown api {api:?}")),
  };
  compare_null(&expected, &actual)
}

fn compare_null(expected: &NullOutcome, actual: &NullOutcome) -> Result<(), String> {
  if expected == actual {
    Ok(())
  } else {
    Err(format!("expected {}, actual {}", expected.describe(), actual.describe()))
  }
}

/// The one row of `table` that `select` picks, as owned cells.
fn table_row(table: &str, select: impl Fn(&[&str]) -> bool) -> Vec<String> {
  let rows: Vec<Vec<&str>> =
    table.lines().skip(1).map(|line| line.split('\t').collect::<Vec<_>>()).filter(|fields| select(fields)).collect();
  assert_eq!(rows.len(), 1, "expected exactly one matching table row, got {rows:?}");
  rows[0].iter().map(|cell| (*cell).to_owned()).collect()
}

/// `return:<prefix><value><suffix>` to `<value>`.
fn returned(public_result: &str, prefix: &str, suffix: &str) -> String {
  public_result
    .strip_prefix("return:")
    .and_then(|rest| rest.strip_prefix(prefix))
    .and_then(|rest| rest.strip_suffix(suffix))
    .unwrap_or_else(|| panic!("{public_result:?} is not return:{prefix}…{suffix}"))
    .to_owned()
}

fn must<T>(result: Result<T, SerializationError>, call: &str) -> T {
  result.unwrap_or_else(|error| panic!("{call} failed with {}: {}", kind_name(error.kind()), error.message()))
}
