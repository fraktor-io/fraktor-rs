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

//! Unit tests for [`ResourceRecord`](super::ResourceRecord).

use alloc::string::String;
use alloc::vec::Vec;
use core::net::Ipv4Addr;
use core::time::Duration;

use super::{DecodedRecord, ResourceRecord};
use crate::kernel::bytes::byte_string::ByteString;
use crate::kernel::io::dns::settings::Ttl;
use crate::kernel::io::dns::{RecordClass, RecordClassCode, RecordType, RecordTypeCode, WireFormatError, WireReader};

fn record_bytes(record_type: u16, ttl: i32, data_length: u16, data: &[u8]) -> Vec<u8> {
  let mut bytes = Vec::from([3, b'w', b'w', b'w', 0]);
  bytes.extend_from_slice(&record_type.to_be_bytes());
  bytes.extend_from_slice(&1_u16.to_be_bytes());
  bytes.extend_from_slice(&ttl.to_be_bytes());
  bytes.extend_from_slice(&data_length.to_be_bytes());
  bytes.extend_from_slice(data);
  bytes
}

#[test]
fn a_record_keeps_its_envelope_and_data() {
  let bytes = record_bytes(1, 300, 4, &[192, 0, 2, 1]);
  let mut reader = WireReader::new(&bytes);
  let record = ResourceRecord::parse(&mut reader).unwrap();
  assert_eq!(record.name().as_str(), "www");
  assert_eq!(record.record_type_code(), RecordTypeCode::from(RecordType::A));
  assert_eq!(record.record_class_code(), RecordClassCode::from(RecordClass::IN));
  assert_eq!(record.ttl(), Duration::from_secs(300));
  assert_eq!(record.data(), [192, 0, 2, 1]);
  assert_eq!(reader.position(), bytes.len());
}

#[test]
fn a_record_of_a_type_without_a_constant_is_kept() {
  let record = ResourceRecord::parse(&mut WireReader::new(&record_bytes(99, 1, 1, &[7]))).unwrap();
  assert_eq!(record.record_type_code(), RecordTypeCode::new(99));
  assert_eq!(record.record_type_code().record_type(), None);
  assert_eq!(record.data(), [7]);
}

// The original reads a zero time to live as `Ttl.never`.
#[test]
fn a_zero_time_to_live_is_zero() {
  let record = ResourceRecord::parse(&mut WireReader::new(&record_bytes(1, 0, 4, &[192, 0, 2, 1]))).unwrap();
  assert_eq!(record.ttl(), Duration::ZERO);
  let DecodedRecord::A { ttl, .. } = record.decoded() else {
    panic!("an A record");
  };
  assert_eq!(*ttl, Ttl::never());
}

// The original's `Ttl.fromPositive` throws for a negative time to live.
#[test]
fn a_negative_time_to_live_is_rejected() {
  assert_eq!(
    ResourceRecord::parse(&mut WireReader::new(&record_bytes(1, -1, 0, &[]))),
    Err(WireFormatError::NegativeTtl(-1))
  );
}

// The original's `take` and `drop` stop at the end of the message.
#[test]
fn data_that_runs_past_the_end_is_cut_at_the_end() {
  let bytes = record_bytes(99, 1, 10, &[1, 2, 3]);
  let mut reader = WireReader::new(&bytes);
  let record = ResourceRecord::parse(&mut reader).unwrap();
  assert_eq!(record.data(), [1, 2, 3]);
  assert_eq!(reader.position(), bytes.len());
}

// The original's data length is a `Short`; from `0x8000` up it is negative,
// and `take` and `drop` then read nothing.
#[test]
fn a_data_length_from_0x8000_up_reads_no_data() {
  let bytes = record_bytes(99, 1, 0x8000, &[1, 2, 3]);
  let mut reader = WireReader::new(&bytes);
  let record = ResourceRecord::parse(&mut reader).unwrap();
  assert!(record.data().is_empty());
  assert_eq!(reader.position(), bytes.len() - 3);
}

#[test]
fn a_record_cut_inside_its_fixed_fields_is_truncated() {
  let bytes = record_bytes(1, 300, 4, &[]);
  assert_eq!(ResourceRecord::parse(&mut WireReader::new(&bytes[..12])), Err(WireFormatError::Truncated));
}

fn decoded(record_type: u16, data: &[u8]) -> Result<DecodedRecord, WireFormatError> {
  let bytes = record_bytes(record_type, 60, data.len() as u16, data);
  ResourceRecord::parse(&mut WireReader::new(&bytes)).map(|record| record.decoded().clone())
}

fn minute() -> Ttl {
  Ttl::from_positive(Duration::from_secs(60)).unwrap()
}

#[test]
fn the_data_of_each_known_type_is_decoded() {
  let name = || String::from("www");
  let ip = [0x20, 1, 0x0D, 0xB8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
  assert_eq!(
    decoded(1, &[192, 0, 2, 1]),
    Ok(DecodedRecord::A { name: name(), ttl: minute(), ip: [192, 0, 2, 1].into() })
  );
  assert_eq!(decoded(28, &ip), Ok(DecodedRecord::Aaaa { name: name(), ttl: minute(), ip: ip.into(), scope_id: None }));
  assert_eq!(
    decoded(5, &[1, b'c', 0]),
    Ok(DecodedRecord::CName { name: name(), ttl: minute(), canonical_name: "c".into() })
  );
  assert_eq!(
    decoded(33, &[0, 1, 0x80, 0, 0xFF, 0xFF, 1, b'h', 0]),
    Ok(DecodedRecord::Srv {
      name: name(),
      ttl: minute(),
      priority: 1,
      weight: 0x8000,
      port: 0xFFFF,
      target: "h".into()
    })
  );
  assert_eq!(
    decoded(16, &[1, b't']),
    Ok(DecodedRecord::Unknown {
      name: name(),
      ttl: minute(),
      record_type_code: RecordType::TXT.into(),
      record_class_code: RecordClass::IN.into(),
      data: ByteString::from(Vec::from([1, b't'])),
    })
  );
}

// The name in the data starts at offset 0 of the message, before the data.
#[test]
fn a_compression_pointer_in_the_data_leads_out_of_the_data() {
  let Ok(DecodedRecord::CName { canonical_name, .. }) = decoded(5, &[1, b'c', 0xC0, 0]) else {
    panic!("a CNAME record");
  };
  assert_eq!(canonical_name, "c.www");
}

#[test]
fn data_after_what_the_type_needs_is_ignored() {
  assert_eq!(decoded(1, &[192, 0, 2, 1, 9]), decoded(1, &[192, 0, 2, 1]));
  assert_eq!(decoded(5, &[1, b'c', 0, 9]), decoded(5, &[1, b'c', 0]));
}

// The bytes after the data belong to the next record, so they do not help a record that is too short.
#[test]
fn data_that_is_too_short_for_its_type_rejects_the_record() {
  for (record_type, needed) in [(1, 4), (28, 16), (33, 7), (5, 1)] {
    let bytes = record_bytes(record_type, 60, needed - 1, &[0; 32]);
    let parsed = ResourceRecord::parse(&mut WireReader::new(&bytes));
    assert_eq!(parsed, Err(WireFormatError::Truncated), "type {record_type}");
    let bytes = record_bytes(record_type, 60, needed, &[0; 32]);
    assert!(ResourceRecord::parse(&mut WireReader::new(&bytes)).is_ok(), "type {record_type}");
  }
}

#[test]
fn an_ipv4_mapped_address_rejects_an_aaaa_record() {
  assert_eq!(decoded(28, &Ipv4Addr::LOCALHOST.to_ipv6_mapped().octets()), Err(WireFormatError::MappedIpv4Address));
}
