// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Property-based tests for DNS resource record decoding and record type code
// lookup (#1320). Each property compares `RecordTypeCode::record_type` and
// `ResourceRecord::parse` (reached through `Message::parse`) against
// independent reference models of Apache Pekko v2.0.0 `RecordType` and
// `ResourceRecord.parse`, with mutated models as negative controls.
//
// The records of the four types whose data the original reads have a property
// of their own. The other properties leave those types out.

use core::net::Ipv6Addr;
use core::slice;
use core::time::Duration;

use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord as DecodedRecord;
use fraktor_actor_kernel::kernel::io::dns::settings::Ttl;
use fraktor_actor_kernel::kernel::io::dns::{
  Message, RecordClassCode, RecordType, RecordTypeCode, ResourceRecord, WireFormatError,
};

const ROUND_TRIP_CASES: usize = 1024;
const WIRE_CASES: usize = 512;
const LARGEST_DATA_LENGTH: u16 = 0x7FFF;
const TC_FLAG: u16 = 0x0200;
/// `A`, `CNAME`, `AAAA` and `SRV`.
const DECODED_TYPES: [u16; 4] = [1, 5, 28, 33];

const REGISTERED_RECORD_TYPES: [(u16, RecordType); 22] = [
  (1, RecordType::A),
  (2, RecordType::NS),
  (3, RecordType::MD),
  (4, RecordType::MF),
  (5, RecordType::CNAME),
  (6, RecordType::SOA),
  (7, RecordType::MB),
  (8, RecordType::MG),
  (9, RecordType::MR),
  (10, RecordType::NULL),
  (11, RecordType::WKS),
  (12, RecordType::PTR),
  (13, RecordType::HINFO),
  (14, RecordType::MINFO),
  (15, RecordType::MX),
  (16, RecordType::TXT),
  (28, RecordType::AAAA),
  (33, RecordType::SRV),
  (252, RecordType::AXFR),
  (253, RecordType::MAILB),
  (254, RecordType::MAILA),
  (255, RecordType::WILDCARD),
];

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: usize) -> usize {
    (self.next_u64() % bound as u64) as usize
  }

  fn next_u16(&mut self) -> u16 {
    self.next_u64() as u16
  }

  fn next_u8(&mut self) -> u8 {
    self.next_u64() as u8
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EncodedRecord {
  labels: Vec<String>,
  type_code: u16,
  class_code: u16,
  ttl: i32,
  declared_len: u16,
  data: Vec<u8>,
}

impl EncodedRecord {
  fn dotted_name(&self) -> String {
    self.labels.join(".")
  }

  fn wire_name_len(&self) -> usize {
    self.labels.iter().map(|label| 1 + label.len()).sum::<usize>() + 1
  }

  fn append_to(&self, out: &mut Vec<u8>) {
    for label in &self.labels {
      out.push(label.len() as u8);
      out.extend_from_slice(label.as_bytes());
    }
    out.push(0);
    out.extend_from_slice(&self.type_code.to_be_bytes());
    out.extend_from_slice(&self.class_code.to_be_bytes());
    out.extend_from_slice(&self.ttl.to_be_bytes());
    out.extend_from_slice(&self.declared_len.to_be_bytes());
    out.extend_from_slice(&self.data);
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExpectedRecord {
  name: String,
  type_code: RecordTypeCode,
  class_code: RecordClassCode,
  ttl: Duration,
  data: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
enum Section {
  Answer,
  Authority,
  Additional,
}

#[derive(Debug, Clone, Copy)]
enum TypeMutant {
  DropsAaaa,
  DropsWildcard,
  RegistersUnknownCode,
  SwapsAAndNs,
}

#[derive(Debug, Clone, Copy)]
enum RecordMutant {
  None,
  AcceptsNegativeTtlAsUnsigned,
  TreatsHighBitDataLengthAsUnsigned,
  RejectsDataOverrunAsTruncated,
  IgnoresFixedFieldTruncation,
  SwapsTypeAndClass,
}

fn random_label(rng: &mut SplitMix64) -> String {
  const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-";
  let len = 1 + rng.below(16);
  (0..len).map(|_| ALPHABET[rng.below(ALPHABET.len())] as char).collect()
}

fn random_labels(rng: &mut SplitMix64) -> Vec<String> {
  let count = rng.below(5);
  (0..count).map(|_| random_label(rng)).collect()
}

/// Returns the code of a type whose data is kept as it is.
fn random_type_code(rng: &mut SplitMix64) -> u16 {
  loop {
    let code = if rng.below(3) == 0 {
      REGISTERED_RECORD_TYPES[rng.below(REGISTERED_RECORD_TYPES.len())].0
    } else {
      rng.next_u16()
    };
    if !DECODED_TYPES.contains(&code) {
      return code;
    }
  }
}

fn random_non_negative_ttl(rng: &mut SplitMix64) -> i32 {
  match rng.below(8) {
    | 0 => 0,
    | 1 => 1,
    | 2 => i32::MAX,
    | _ => (rng.next_u64() as u32 & 0x7FFF_FFFF) as i32,
  }
}

fn random_negative_ttl(rng: &mut SplitMix64) -> i32 {
  match rng.below(4) {
    | 0 => -1,
    | 1 => i32::MIN,
    | _ => -1 - ((rng.next_u64() as u32 & 0x7FFF_FFFF) as i32),
  }
}

fn random_valid_record(rng: &mut SplitMix64) -> EncodedRecord {
  let data_len = rng.below(65);
  let data: Vec<u8> = (0..data_len).map(|_| rng.next_u8()).collect();
  EncodedRecord {
    labels: random_labels(rng),
    type_code: random_type_code(rng),
    class_code: rng.next_u16(),
    ttl: random_non_negative_ttl(rng),
    declared_len: data_len as u16,
    data,
  }
}

fn encode_message(id: u16, flags: u16, section: Section, declared_count: u16, records: &[EncodedRecord]) -> Vec<u8> {
  let (ancount, nscount, arcount) = match section {
    | Section::Answer => (declared_count, 0_u16, 0_u16),
    | Section::Authority => (0_u16, declared_count, 0_u16),
    | Section::Additional => (0_u16, 0_u16, declared_count),
  };
  let mut wire = Vec::with_capacity(64);
  wire.extend_from_slice(&id.to_be_bytes());
  wire.extend_from_slice(&flags.to_be_bytes());
  wire.extend_from_slice(&0_u16.to_be_bytes());
  wire.extend_from_slice(&ancount.to_be_bytes());
  wire.extend_from_slice(&nscount.to_be_bytes());
  wire.extend_from_slice(&arcount.to_be_bytes());
  for record in records {
    record.append_to(&mut wire);
  }
  wire
}

fn model_record_type(code: u16, mutant: Option<TypeMutant>) -> Option<RecordType> {
  match mutant {
    | Some(TypeMutant::DropsAaaa) if code == 28 => return None,
    | Some(TypeMutant::DropsWildcard) if code == 255 => return None,
    | Some(TypeMutant::RegistersUnknownCode) if code == 99 => return Some(RecordType::A),
    | Some(TypeMutant::SwapsAAndNs) if code == 1 => return Some(RecordType::NS),
    | _ => {},
  }
  REGISTERED_RECORD_TYPES.iter().find_map(|&(registered, ty)| (registered == code).then_some(ty))
}

fn model_parse_single_record(wire: &[u8], mutant: RecordMutant) -> Result<ExpectedRecord, WireFormatError> {
  if wire.len() < 12 {
    return Err(WireFormatError::Truncated);
  }
  let mut pos = 12_usize;
  let mut labels = Vec::new();
  loop {
    let len = *wire.get(pos).ok_or(WireFormatError::Truncated)? as usize;
    pos += 1;
    if len == 0 {
      break;
    }
    let end = pos.saturating_add(len).min(wire.len());
    labels.push(String::from_utf8_lossy(&wire[pos..end]).into_owned());
    pos = end;
  }
  if pos + 10 > wire.len() {
    return if matches!(mutant, RecordMutant::IgnoresFixedFieldTruncation) {
      Ok(ExpectedRecord {
        name: labels.join("."),
        type_code: RecordTypeCode::new(0),
        class_code: RecordClassCode::new(0),
        ttl: Duration::ZERO,
        data: Vec::new(),
      })
    } else {
      Err(WireFormatError::Truncated)
    };
  }
  let raw_type = u16::from_be_bytes([wire[pos], wire[pos + 1]]);
  let raw_class = u16::from_be_bytes([wire[pos + 2], wire[pos + 3]]);
  let raw_ttl = i32::from_be_bytes([wire[pos + 4], wire[pos + 5], wire[pos + 6], wire[pos + 7]]);
  let declared_len = u16::from_be_bytes([wire[pos + 8], wire[pos + 9]]);
  pos += 10;

  let ttl = if raw_ttl < 0 {
    if matches!(mutant, RecordMutant::AcceptsNegativeTtlAsUnsigned) {
      Duration::from_secs(u64::from(raw_ttl as u32))
    } else {
      return Err(WireFormatError::NegativeTtl(raw_ttl));
    }
  } else {
    Duration::from_secs(raw_ttl as u64)
  };

  let remaining = &wire[pos..];
  let data = if declared_len > LARGEST_DATA_LENGTH {
    if matches!(mutant, RecordMutant::TreatsHighBitDataLengthAsUnsigned) {
      remaining[..usize::from(declared_len).min(remaining.len())].to_vec()
    } else {
      Vec::new()
    }
  } else if usize::from(declared_len) > remaining.len() {
    if matches!(mutant, RecordMutant::RejectsDataOverrunAsTruncated) {
      return Err(WireFormatError::Truncated);
    }
    remaining.to_vec()
  } else {
    remaining[..usize::from(declared_len)].to_vec()
  };

  let (type_code, class_code) = if matches!(mutant, RecordMutant::SwapsTypeAndClass) {
    (RecordTypeCode::new(raw_class), RecordClassCode::new(raw_type))
  } else {
    (RecordTypeCode::new(raw_type), RecordClassCode::new(raw_class))
  };

  Ok(ExpectedRecord { name: labels.join("."), type_code, class_code, ttl, data })
}

fn production_single_record(wire: &[u8]) -> Result<ExpectedRecord, WireFormatError> {
  let message = Message::parse(wire)?;
  let record = &message.answer_records()[0];
  Ok(ExpectedRecord {
    name: record.name().as_str().to_owned(),
    type_code: record.record_type_code(),
    class_code: record.record_class_code(),
    ttl: record.ttl(),
    data: record.data().to_vec(),
  })
}

fn assert_record_matches(actual: &ResourceRecord, encoded: &EncodedRecord) {
  assert_eq!(actual.name().as_str(), encoded.dotted_name());
  assert_eq!(actual.record_type_code(), RecordTypeCode::new(encoded.type_code));
  assert_eq!(actual.record_class_code(), RecordClassCode::new(encoded.class_code));
  assert_eq!(actual.ttl(), Duration::from_secs(encoded.ttl as u64));
  assert_eq!(actual.data(), encoded.data.as_slice());
}

#[test]
fn record_type_code_matches_pekko_registry_for_every_u16() {
  let mut registered_count = 0_usize;
  for code in 0_u16..=u16::MAX {
    let wrapped = RecordTypeCode::new(code);
    assert_eq!(wrapped.value(), code);
    let expected = model_record_type(code, None);
    let actual = wrapped.record_type();
    assert_eq!(actual, expected, "mismatch for u16 code {code}");
    if let Some(record_type) = actual {
      assert_eq!(record_type.code(), code);
      assert_eq!(RecordTypeCode::from(record_type), wrapped);
      registered_count += 1;
    }
  }
  assert_eq!(registered_count, REGISTERED_RECORD_TYPES.len());
}

#[test]
fn mutated_record_type_models_are_rejected_across_u16_codes() {
  let controls = [
    (TypeMutant::DropsAaaa, 28_u16),
    (TypeMutant::DropsWildcard, 255_u16),
    (TypeMutant::RegistersUnknownCode, 99_u16),
    (TypeMutant::SwapsAAndNs, 1_u16),
  ];
  for (mutant, expected_code) in controls {
    let first_diff =
      (0_u16..=u16::MAX).find(|&code| RecordTypeCode::new(code).record_type() != model_record_type(code, Some(mutant)));
    assert_eq!(first_diff, Some(expected_code), "{mutant:?} should diverge at code {expected_code}");
  }
}

#[test]
fn random_resource_records_round_trip_through_message_parse() {
  let mut rng = SplitMix64::new(0x1320_0001);
  let sections = [Section::Answer, Section::Authority, Section::Additional];
  for case in 0..ROUND_TRIP_CASES {
    let section = sections[case % sections.len()];
    let count = 1 + rng.below(3);
    let records: Vec<EncodedRecord> = (0..count).map(|_| random_valid_record(&mut rng)).collect();
    let wire = encode_message(rng.next_u16(), 0x8180, section, count as u16, &records);
    let parsed = Message::parse(&wire).unwrap_or_else(|err| panic!("case {case}: unexpected error {err:?}"));
    let actual_records = match section {
      | Section::Answer => parsed.answer_records(),
      | Section::Authority => parsed.authority_records(),
      | Section::Additional => parsed.additional_records(),
    };
    assert_eq!(actual_records.len(), records.len(), "case {case}: section length");
    for (actual, encoded) in actual_records.iter().zip(&records) {
      assert_record_matches(actual, encoded);
    }
  }
}

#[test]
fn truncated_overrunning_and_negative_ttl_records_match_pekko_wire_model() {
  let mut rng = SplitMix64::new(0x1320_0002);
  for case in 0..WIRE_CASES {
    let record = random_valid_record(&mut rng);
    let wire = encode_message(case as u16, 0x8180, Section::Answer, 1, slice::from_ref(&record));
    let rdata_start = 12 + record.wire_name_len() + 10;

    for cut in 0..wire.len() {
      let slice = &wire[..cut];
      let actual = production_single_record(slice);
      let expected = model_parse_single_record(slice, RecordMutant::None);
      assert_eq!(actual, expected, "case {case} cut={cut} rdata_start={rdata_start}");
      if cut < rdata_start {
        assert_eq!(actual, Err(WireFormatError::Truncated), "case {case} cut={cut} inside fixed fields");
      }
    }

    // Data length <= 0x7FFF that overruns the buffer clamps in Pekko; a
    // following declared record then hits WireFormatError::Truncated.
    let mut overrun = record.clone();
    overrun.declared_len = (overrun.data.len() as u16 + 1 + rng.below(32) as u16).min(LARGEST_DATA_LENGTH);
    let overrun_one = encode_message(case as u16, 0x8180, Section::Answer, 1, slice::from_ref(&overrun));
    assert_eq!(
      production_single_record(&overrun_one),
      model_parse_single_record(&overrun_one, RecordMutant::None),
      "case {case}: single overrunning record"
    );
    let overrun_two = encode_message(case as u16, 0x8180, Section::Answer, 2, slice::from_ref(&overrun));
    assert_eq!(Message::parse(&overrun_two), Err(WireFormatError::Truncated), "case {case}: overrun starves next");

    // Data length >= 0x8000 is a negative Short in Pekko: reads 0 bytes and
    // leaves the reader right after the length so the next record parses intact.
    let next_record = random_valid_record(&mut rng);
    let mut high_bit = record.clone();
    high_bit.declared_len = 0x8000 | rng.next_u16();
    high_bit.data.clear();
    let high_bit_wire = encode_message(case as u16, 0x8180, Section::Answer, 2, &[high_bit, next_record.clone()]);
    let parsed_high = Message::parse(&high_bit_wire).unwrap_or_else(|err| panic!("case {case}: {err:?}"));
    assert_eq!(parsed_high.answer_records().len(), 2, "case {case}: high-bit record count");
    assert!(parsed_high.answer_records()[0].data().is_empty(), "case {case}: high-bit reads no data");
    assert_record_matches(&parsed_high.answer_records()[1], &next_record);

    // Negative TTL fails without TC and is omitted with TC.
    let mut neg_ttl = record;
    neg_ttl.ttl = random_negative_ttl(&mut rng);
    let neg_wire = encode_message(case as u16, 0x8180, Section::Answer, 1, slice::from_ref(&neg_ttl));
    assert_eq!(Message::parse(&neg_wire), Err(WireFormatError::NegativeTtl(neg_ttl.ttl)), "case {case}: negative TTL");
    let tc_wire = encode_message(case as u16, 0x8180 | TC_FLAG, Section::Answer, 1, slice::from_ref(&neg_ttl));
    let tc_msg = Message::parse(&tc_wire).unwrap_or_else(|err| panic!("case {case}: TC error {err:?}"));
    assert!(tc_msg.answer_records().is_empty(), "case {case}: TC omits negative-TTL record");
  }
}

fn wire_mutant_corpus() -> Vec<Vec<u8>> {
  let mut rng = SplitMix64::new(0x1320_0003);
  let mut corpus = Vec::new();
  for case in 0..64 {
    let mut record = random_valid_record(&mut rng);
    if record.type_code == record.class_code {
      record.class_code = record.class_code.wrapping_add(1);
    }
    let valid_wire = encode_message(case, 0x8180, Section::Answer, 1, slice::from_ref(&record));
    let rdata_start = 12 + record.wire_name_len() + 10;
    corpus.push(valid_wire[..rdata_start - 1].to_vec());
    corpus.push(valid_wire);

    let mut neg = record.clone();
    neg.ttl = random_negative_ttl(&mut rng);
    corpus.push(encode_message(case, 0x8180, Section::Answer, 1, slice::from_ref(&neg)));

    let mut high = record.clone();
    high.declared_len = 0x8000 | (rng.next_u16() & 0x00FF);
    if high.data.is_empty() {
      high.data.push(0xAA);
    }
    corpus.push(encode_message(case, 0x8180, Section::Answer, 1, slice::from_ref(&high)));

    let mut overrun = record;
    overrun.declared_len = (overrun.data.len() as u16 + 4).min(LARGEST_DATA_LENGTH);
    corpus.push(encode_message(case, 0x8180, Section::Answer, 1, slice::from_ref(&overrun)));
  }
  corpus
}

#[test]
fn mutated_resource_record_models_are_rejected_by_random_wire_cases() {
  let corpus = wire_mutant_corpus();
  let mutants = [
    RecordMutant::AcceptsNegativeTtlAsUnsigned,
    RecordMutant::TreatsHighBitDataLengthAsUnsigned,
    RecordMutant::RejectsDataOverrunAsTruncated,
    RecordMutant::IgnoresFixedFieldTruncation,
    RecordMutant::SwapsTypeAndClass,
  ];
  for mutant in mutants {
    let divergence = corpus.iter().enumerate().find_map(|(index, wire)| {
      let actual = production_single_record(wire);
      let mutated = model_parse_single_record(wire, mutant);
      (actual != mutated).then_some((index, actual, mutated))
    });
    assert!(divergence.is_some(), "{mutant:?}: expected at least one wire case to distinguish mutant from production");
  }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum DataMutant {
  None,
  ReadsPastTheDataLength,
  AcceptsMappedAddress,
  SwapsPriorityAndWeight,
  PointsIntoTheData,
}

/// The name at `at`, whose labels end at `end`. A pointer in the data leads to a place counted from `base`.
fn model_name(wire: &[u8], mut at: usize, mut end: usize, mut base: usize) -> Result<String, WireFormatError> {
  let mut labels = Vec::new();
  loop {
    let length = usize::from(*wire[..end].get(at).ok_or(WireFormatError::Truncated)?);
    if length == 0 {
      return Ok(labels.join("."));
    }
    if length >= 0xC0 {
      let low = usize::from(*wire[..end].get(at + 1).ok_or(WireFormatError::Truncated)?);
      at = (base + ((length & 0x3F) << 8 | low)).min(wire.len());
      (end, base) = (wire.len(), 0);
      continue;
    }
    let after = end.min(at + 1 + length);
    labels.push(String::from_utf8_lossy(&wire[at + 1..after]).into_owned());
    at = after;
  }
}

/// What `DnsResourceRecords.scala` makes of the data at `start` of a message.
fn model_decode(
  wire: &[u8],
  record: &EncodedRecord,
  start: usize,
  mutant: DataMutant,
) -> Result<DecodedRecord, WireFormatError> {
  let end = if mutant == DataMutant::ReadsPastTheDataLength {
    wire.len()
  } else {
    wire.len().min(start + usize::from(record.declared_len))
  };
  let data = &wire[start..end];
  let field = |at: usize| {
    data.get(at..at + 2).map(|bytes| u16::from_be_bytes([bytes[0], bytes[1]])).ok_or(WireFormatError::Truncated)
  };
  let base = if mutant == DataMutant::PointsIntoTheData { start } else { 0 };
  let ttl = Ttl::from_positive(Duration::from_secs(record.ttl as u64)).unwrap_or(Ttl::never());
  let name = record.dotted_name();
  Ok(match record.type_code {
    | 1 => {
      let ip: [u8; 4] = *data.first_chunk().ok_or(WireFormatError::Truncated)?;
      DecodedRecord::A { name, ttl, ip: ip.into() }
    },
    | 5 => DecodedRecord::CName { name, ttl, canonical_name: model_name(wire, start, end, base)? },
    | 28 => {
      let ip = Ipv6Addr::from(*data.first_chunk::<16>().ok_or(WireFormatError::Truncated)?);
      if ip.to_ipv4_mapped().is_some() && mutant != DataMutant::AcceptsMappedAddress {
        return Err(WireFormatError::MappedIpv4Address);
      }
      DecodedRecord::Aaaa { name, ttl, ip, scope_id: None }
    },
    | _ => {
      let [first, second, port] = [field(0)?, field(2)?, field(4)?];
      let (priority, weight) =
        if mutant == DataMutant::SwapsPriorityAndWeight { (second, first) } else { (first, second) };
      DecodedRecord::Srv { name, ttl, priority, weight, port, target: model_name(wire, start + 6, end, base)? }
    },
  })
}

fn random_wire_name(rng: &mut SplitMix64) -> Vec<u8> {
  let mut bytes = Vec::new();
  for label in random_labels(rng) {
    bytes.push(label.len() as u8);
    bytes.extend_from_slice(label.as_bytes());
  }
  // The owner name of the record is at offset 12.
  if rng.below(2) == 0 {
    bytes.extend([0xC0, 12])
  } else {
    bytes.push(0)
  }
  bytes
}

fn random_decoded_record(rng: &mut SplitMix64) -> EncodedRecord {
  let mut record = random_valid_record(rng);
  record.type_code = DECODED_TYPES[rng.below(DECODED_TYPES.len())];
  record.data = match record.type_code {
    | 5 => random_wire_name(rng),
    | 28 if rng.below(4) == 0 => [vec![0; 10], vec![0xFF; 2], vec![rng.next_u8(); 4]].concat(),
    | 33 => [(0..6).map(|_| rng.next_u8()).collect(), random_wire_name(rng)].concat(),
    | _ => (0..16).map(|_| rng.next_u8()).collect(),
  };
  // The data length may be shorter or longer than what the type needs.
  record.declared_len = match rng.below(3) {
    | 0 => rng.below(record.data.len()) as u16,
    | 1 => (record.data.len() + rng.below(8)) as u16,
    | _ => record.data.len() as u16,
  };
  record
}

#[test]
fn typed_record_data_matches_pekko_and_leaves_each_mutated_model() {
  use DataMutant::{AcceptsMappedAddress, PointsIntoTheData, ReadsPastTheDataLength, SwapsPriorityAndWeight};
  let mut rng = SplitMix64::new(0x1320_0004);
  let mutants = [ReadsPastTheDataLength, AcceptsMappedAddress, SwapsPriorityAndWeight, PointsIntoTheData];
  let mut left = [0_usize; 4];
  for case in 0..WIRE_CASES * 4 {
    let record = random_decoded_record(&mut rng);
    let wire = encode_message(case as u16, 0x8180, Section::Answer, 1, slice::from_ref(&record));
    let start = 12 + record.wire_name_len() + 10;
    let actual = Message::parse(&wire).map(|message| message.answer_records()[0].decoded().clone());
    let model = |mutant| model_decode(&wire, &record, start, mutant);
    assert_eq!(actual, model(DataMutant::None), "case {case}: {record:?}");
    for (mutant, left) in mutants.into_iter().zip(&mut left) {
      *left += usize::from(actual != model(mutant));
    }
  }
  assert!(left.iter().all(|cases| *cases > 0), "the parser leaves each of {mutants:?}: {left:?}");
}
