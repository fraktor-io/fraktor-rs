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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_envelope_contract.qnt` against
//! `EnvelopeDecoder` (#2404). Each `acquire` builds the wire from the action argument.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::iter::repeat_n;

use fraktor_remote_kernel::kernel::envelope::{DecodeResult, DecoderPhase, EnvelopeDecoder};
use fraktor_remote_kernel_domain::envelope_header::{FixedHeader, Varint};
use serde::Deserialize;
use support::{call, load, mismatch};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Tag {
  tag: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Keys {
  #[serde(rename = "#set")]
  keys: Vec<u64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Fields {
  outer: Keys,
  from: Keys,
  from_address: Keys,
  to: Keys,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Payload {
  Opaque(serde_json::Value),
  Proto(Fields),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Wire {
  fixed: Vec<u8>,
  available: usize,
  metadata_width: usize,
  literal_width: usize,
  longest_literal: usize,
  manifest: String,
  payload: Payload,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Header {
  version: u8,
  flags: u8,
  actor_table: u8,
  manifest_table: u8,
  origin_uid: u64,
  serializer: u32,
  sender: u32,
  recipient: u32,
  manifest: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Unread(serde_json::Value),
  Rejected(serde_json::Value),
  Decoded(Header),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Decoder {
  phase: Tag,
  owns_buffer: bool,
  in_callback: bool,
  wire: Wire,
  result: Outcome,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct State {
  decoder: Decoder,
}

fn input_wire(arg: &str) -> Wire {
  let mut wire = Wire {
    fixed: vec![0, 0, 127, 255, 1, 2, 3, 4, 5, 6, 7, 8, 2, 1, 0, 0, 7, 0, 0, 255, 28, 0, 0, 0, 33, 0, 0, 0],
    available: 39,
    metadata_width: 0,
    literal_width: 8,
    longest_literal: 3,
    manifest: "app".into(),
    payload: Payload::Opaque(serde_json::json!({ "#tup": [] })),
  };
  match arg {
    | "exampleWire" => {},
    | "shortWire" => wire.available = 27,
    | "futureWire" => wire.fixed[0] = 1,
    | "metadataWire" | "{ ...metadataWire, available: 34 }" => {
      wire.fixed[1] = 1;
      wire.fixed[20] = 35;
      wire.fixed[24] = 40;
      wire.metadata_width = 3;
      wire.available = if arg == "metadataWire" { 46 } else { 34 };
    },
    | "maxLiteralWire" | "longLiteralWire" => {
      wire.fixed[24..].copy_from_slice(&[1, 0, 0, 255]);
      wire.longest_literal = if arg == "maxLiteralWire" { 32767 } else { 32768 };
      wire.literal_width = wire.longest_literal + 2;
      wire.available = 28 + wire.literal_width + 3;
    },
    | _ => return control_wire(arg),
  }
  wire
}

fn control_wire(arg: &str) -> Wire {
  let (manifest, outer) = match arg {
    | "invalidRequest" => ("d", vec![10, 16]),
    | "controlWire(\"d\", request)" => ("d", vec![10, 18]),
    | "controlWire(\"?\", request)" => ("?", vec![10, 18]),
    | "controlWire(\"e\", { ...request, outer: Set(10), to: Set() })" => ("e", vec![10]),
    | "controlWire(\"f\", { ...request, outer: Set(10, 16, 24, 34, 40) })" => ("f", vec![10, 16, 24, 34, 40]),
    | "controlWire(\"i\", { ...request, outer: Set(10, 16) })" => ("i", vec![10, 16]),
    | _ => panic!("unknown wire {arg}"),
  };
  let address = Keys { keys: vec![10, 18, 26, 32] };
  Wire {
    fixed: vec![0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 17, 0, 0, 0, 28, 0, 0, 0, 30, 0, 0, 0, 32, 0, 0, 0],
    available: 100,
    metadata_width: 0,
    literal_width: 7,
    longest_literal: 1,
    manifest: manifest.into(),
    payload: Payload::Proto(Fields {
      outer: Keys { keys: outer },
      from: Keys { keys: vec![10, 16] },
      from_address: address.clone(),
      to: if manifest == "e" { Keys { keys: vec![] } } else { address },
    }),
  }
}

fn word(bytes: &[u8], offset: usize) -> u32 {
  u32::from_le_bytes([bytes[offset], bytes[offset + 1], bytes[offset + 2], bytes[offset + 3]])
}

fn append_varint(out: &mut Vec<u8>, value: u64) {
  let mut encoded = [0; Varint::MAX_WIDTH];
  let width = Varint::encode(value, &mut encoded);
  out.extend_from_slice(&encoded[..width]);
}

fn message(keys: &[u64], nested: impl Fn(u32) -> Vec<u8>) -> Vec<u8> {
  let mut out = Vec::new();
  for key in keys {
    append_varint(&mut out, *key);
    match key % 8 {
      | 0 => append_varint(&mut out, 1),
      | 2 => {
        let bytes = nested(u32::try_from(key / 8).expect("field number"));
        append_varint(&mut out, bytes.len() as u64);
        out.extend_from_slice(&bytes);
      },
      | other => panic!("unexpected wire type {other}"),
    }
  }
  out
}

fn payload(manifest: &str, fields: &Fields) -> Vec<u8> {
  let address = |keys: &Keys| message(&keys.keys, |_| b"x".to_vec());
  message(&fields.outer.keys, |field| match field {
    | 1 => message(&fields.from.keys, |inner| if inner == 1 { address(&fields.from_address) } else { b"x".to_vec() }),
    | 2 if manifest == "d" => address(&fields.to),
    | _ => b"x".to_vec(),
  })
}

/// The bytes of a model wire: the fixed header, the metadata container, literals that fill the
/// literal section in order, and the payload, cut at `available` when the sections do not fit.
fn bytes(wire: &Wire) -> Vec<u8> {
  let mut out = wire.fixed.clone();
  if wire.fixed[1] % 2 == 1 {
    out.extend_from_slice(&u32::try_from(wire.metadata_width).expect("width").to_le_bytes());
    out.extend(repeat_n(0xEE, wire.metadata_width));
  }
  let section_end = out.len() + wire.literal_width;
  let tags = [word(&wire.fixed, 16), word(&wire.fixed, 20), word(&wire.fixed, 24)];
  let literals: Vec<(usize, usize)> =
    tags.iter().enumerate().filter(|(_, tag)| **tag < 0x0100_0000).map(|(slot, tag)| (slot, *tag as usize)).collect();
  for (position, (slot, start)) in literals.iter().enumerate() {
    let end = literals.get(position + 1).map_or(section_end, |(_, next)| *next);
    let length = end - start - 2;
    out.extend_from_slice(&u16::try_from(length).expect("literal length").to_le_bytes());
    if *slot == 2 && length == wire.manifest.len() {
      out.extend_from_slice(wire.manifest.as_bytes());
    } else {
      out.extend(repeat_n(b'a', length));
    }
  }
  let sections = out.len();
  match &wire.payload {
    | Payload::Opaque(_) => out.extend((0..wire.available.saturating_sub(sections)).map(|byte| 7 + byte as u8)),
    | Payload::Proto(fields) => out.extend(payload(&wire.manifest, fields)),
  }
  if wire.available < sections {
    out.truncate(wire.available);
  }
  out
}

struct Harness {
  decoder: EnvelopeDecoder,
  wire: Wire,
  /// The bytes handed to `acquire`, which delivery must give back unchanged.
  held: Option<Vec<u8>>,
}

impl Harness {
  fn new() -> Self {
    Self { decoder: EnvelopeDecoder::new(), held: None, wire: input_wire("exampleWire") }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" | "reopen" => *self = Self::new(),
      | "acquire" => {
        self.wire = input_wire(args[0]);
        let buffer = bytes(&self.wire);
        self.held = Some(buffer.clone());
        self.decoder.acquire(buffer).expect("an idle stage takes the buffer");
      },
      | "decode" | "decodeWith" => {
        let _rejection_is_observed_in_the_result = self.decoder.decode();
      },
      | "finishDelivery" => {
        let returned = self.decoder.finish_delivery();
        assert!(returned.is_some(), "{action}: the buffer returns");
        assert_eq!(returned, self.held.take(), "{action}: delivery returns the bytes it acquired");
      },
      | "closeDecoder" => self.decoder.close(),
      | "callbackInput" | "callbackInputWith" => {
        // Input offered from the callback differs from the held buffer, so a stage that took it
        // would return the wrong bytes at delivery.
        let mut other = self.held.clone().unwrap_or_default();
        other.push(0xFF);
        let refused = self.decoder.acquire(other.clone());
        assert_eq!(refused, Err(other), "{action}: a publishing stage defers new input");
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe()
  }

  fn observe(&self) -> State {
    let phase = match self.decoder.phase() {
      | DecoderPhase::Idle => "Idle",
      | DecoderPhase::Decoding => "Decoding",
      | DecoderPhase::Publishing => "Publishing",
      | DecoderPhase::Stopped => "Stopped",
    };
    let unit = serde_json::json!({ "#tup": [] });
    let result = match self.decoder.result() {
      | DecodeResult::Unread => Outcome::Unread(unit),
      | DecodeResult::Rejected(_) => Outcome::Rejected(unit),
      | DecodeResult::Decoded(fixed) => Outcome::Decoded(header(&fixed)),
    };
    State {
      decoder: Decoder {
        phase: Tag { tag: phase.into() },
        owns_buffer: self.decoder.owns_buffer(),
        in_callback: self.decoder.phase() == DecoderPhase::Publishing,
        wire: self.wire.clone(),
        result,
      },
    }
  }
}

const fn header(fixed: &FixedHeader) -> Header {
  Header {
    version: fixed.version,
    flags: fixed.flags,
    actor_table: fixed.actor_ref_table_version,
    manifest_table: fixed.manifest_table_version,
    origin_uid: fixed.origin_uid,
    serializer: fixed.serializer,
    sender: fixed.sender_tag,
    recipient: fixed.recipient_tag,
    manifest: fixed.manifest_tag,
  }
}

#[test]
fn remote_envelope_runs_replay() {
  for (run, rows) in load::<State>(include_str!("remote_envelope_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

fn divergence(fixture: &str, run: &str) -> (usize, String, Decoder, Decoder) {
  let traces = load::<State>(fixture);
  let mut harness = Harness::new();
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("the mutant diverges");
  (diff.step, diff.action, diff.actual.decoder, diff.expected.decoder)
}

#[test]
fn remote_envelope_rejects_each_mutant() {
  let mut traces = load::<State>(include_str!("remote_envelope_traces.json"));
  let rows = traces.get_mut("fixedOffsetsAndMixedTagsTest").unwrap();
  rows[1].state.decoder.wire.longest_literal = 4;
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("wire mutant must diverge");
  assert_eq!((diff.step, diff.action.as_str()), (1, "acquire(exampleWire)"));
  assert_eq!((diff.actual.decoder.wire.longest_literal, diff.expected.decoder.wire.longest_literal), (3, 4));

  for (fixture, run, broken) in [
    (
      include_str!("remote_envelope_bug_decode_short_header_traces.json"),
      "bugDecodeShortHeaderTest",
      "decodeWith(false, false, true)",
    ),
    (
      include_str!("remote_envelope_bug_decode_wrong_wire_type_traces.json"),
      "bugDecodeWrongWireTypeTest",
      "decodeWith(true, false, true)",
    ),
  ] {
    let (step, action, actual, expected) = divergence(fixture, run);
    assert_eq!(
      (step, action.as_str(), actual.phase.tag.as_str(), expected.phase.tag.as_str()),
      (2, broken, "Idle", "Publishing")
    );
  }

  let (step, action, actual, expected) = divergence(
    include_str!("remote_envelope_bug_replace_input_during_callback_traces.json"),
    "bugReplaceInputDuringCallbackTest",
  );
  assert_eq!(
    (step, action.as_str(), actual.phase.tag.as_str(), expected.phase.tag.as_str()),
    (3, "callbackInputWith(false, metadataWire)", "Publishing", "Decoding")
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_envelope_accept_future_version_traces.json"), "rejectShortOrFutureHeaderTest");
  assert_eq!((step, action.as_str(), actual.phase.tag.as_str()), (4, "decode", "Idle"));
  assert!(matches!(expected.result, Outcome::Decoded(Header { version: 1, .. })), "{expected:?}");

  let (step, action, actual, expected) =
    divergence(include_str!("remote_envelope_truncate_uid_traces.json"), "fixedOffsetsAndMixedTagsTest");
  assert_eq!((step, action.as_str()), (2, "decode"));
  let Outcome::Decoded(observed) = &actual.result else { panic!("the stage decodes the envelope") };
  assert_eq!(
    expected.result,
    Outcome::Decoded(Header { origin_uid: observed.origin_uid % 4_294_967_296, ..observed.clone() })
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_envelope_accept_negative_literal_traces.json"), "rejectNegativeLiteralLengthTest");
  assert_eq!((step, action.as_str(), actual.phase.tag.as_str()), (5, "decode", "Idle"));
  assert!(matches!(expected.result, Outcome::Decoded(_)), "{expected:?}");

  let (step, action, actual, expected) =
    divergence(include_str!("remote_envelope_wrong_ack_layout_traces.json"), "protobufControlLayoutsTest");
  assert_eq!(
    (step, action.as_str(), actual.phase.tag.as_str(), expected.phase.tag.as_str()),
    (11, "decode", "Publishing", "Idle")
  );
  assert!(matches!(expected.result, Outcome::Rejected(_)), "{expected:?}");

  let (step, action, actual, expected) =
    divergence(include_str!("remote_envelope_keep_buffer_traces.json"), "closeInFlightTest");
  assert_eq!((step, action.as_str(), actual.owns_buffer), (2, "closeDecoder", false));
  assert_eq!(expected, Decoder { owns_buffer: true, ..actual });
}
