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

//! A resource record in a DNS message.

use alloc::string::ToString;
use alloc::vec::Vec;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use core::time::Duration;

use super::dns_resource_records::ResourceRecord as DecodedRecord;
use super::settings::Ttl;
use super::{DomainName, RecordClassCode, RecordType, RecordTypeCode, WireFormatError, WireReader};
use crate::kernel::bytes::byte_string::ByteString;

#[cfg(test)]
#[path = "resource_record_test.rs"]
mod tests;

// A record data length of `0x8000` or more is a negative `Short` in the
// original, for which `take` and `drop` read nothing and stay in place.
const LARGEST_DATA_LENGTH: u16 = 0x7FFF;

/// A resource record: an owner name, a type and class code, a time to live and
/// the record data, kept as the bytes the message holds.
///
/// Mirrors the envelope that `org.apache.pekko.io.dns.ResourceRecord.parse`
/// reads before it hands the data to a record type. The record that the
/// original makes of it is [`decoded`](Self::decoded).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceRecord {
  name: DomainName,
  record_type_code: RecordTypeCode,
  record_class_code: RecordClassCode,
  ttl: Duration,
  data: Vec<u8>,
  decoded: DecodedRecord,
}

impl ResourceRecord {
  /// Reads a resource record at the reader's position.
  ///
  /// Mirrors `ResourceRecord.parse(it, msg)`: a domain name, a 16-bit type
  /// code, a 16-bit class code, a 32-bit time to live in seconds, a 16-bit
  /// data length and that many bytes of data. As in the original, data that
  /// runs past the end of the message is cut at the end, and a data length of
  /// `0x8000` or more reads no data. The data of an `A`, `CNAME`, `AAAA` or
  /// `SRV` record is then read as its type says, and the record is rejected
  /// when that fails. Data after what the type needs is ignored.
  ///
  /// # Errors
  ///
  /// - The errors of [`DomainName::parse`] for the owner name.
  /// - [`WireFormatError::Truncated`] when the message ends inside the fixed
  ///   fields, or the data is shorter than the record type needs.
  /// - [`WireFormatError::NegativeTtl`] when the time to live is negative, as
  ///   the original's `Ttl.fromPositive` rejects it.
  /// - [`WireFormatError::MappedIpv4Address`] when the data of an `AAAA` record
  ///   is an IPv4-mapped address.
  /// - The errors of [`DomainName::parse`] for a name in the data.
  pub(crate) fn parse(reader: &mut WireReader<'_>) -> Result<Self, WireFormatError> {
    let name = DomainName::parse(reader)?;
    let record_type_code = RecordTypeCode::new(reader.read_u16()?);
    let record_class_code = RecordClassCode::new(reader.read_u16()?);
    let ttl_seconds = reader.read_i32()?;
    let ttl =
      u64::try_from(ttl_seconds).map(Duration::from_secs).map_err(|_| WireFormatError::NegativeTtl(ttl_seconds))?;
    let data_length = match reader.read_u16()? {
      | length @ 0..=LARGEST_DATA_LENGTH => usize::from(length),
      | _ => 0,
    };
    let mut data_reader = reader.limited_to(data_length);
    let data = reader.read_up_to(data_length).to_vec();
    let cache_ttl = Ttl::from_positive(ttl).unwrap_or(Ttl::never());
    let decoded = match record_type_code.record_type() {
      | Some(RecordType::A) => {
        DecodedRecord::A { name: name.to_string(), ttl: cache_ttl, ip: read_ipv4(&mut data_reader)? }
      },
      | Some(RecordType::CNAME) => DecodedRecord::CName {
        name: name.to_string(),
        ttl: cache_ttl,
        canonical_name: DomainName::parse(&mut data_reader)?.to_string(),
      },
      | Some(RecordType::AAAA) => {
        DecodedRecord::Aaaa { name: name.to_string(), ttl: cache_ttl, ip: read_ipv6(&mut data_reader)?, scope_id: None }
      },
      | Some(RecordType::SRV) => DecodedRecord::Srv {
        name: name.to_string(),
        ttl: cache_ttl,
        priority: data_reader.read_u16()?,
        weight: data_reader.read_u16()?,
        port: data_reader.read_u16()?,
        target: DomainName::parse(&mut data_reader)?.to_string(),
      },
      | _ => DecodedRecord::Unknown {
        name: name.to_string(),
        ttl: cache_ttl,
        record_type_code,
        record_class_code,
        data: ByteString::from(data.clone()),
      },
    };
    Ok(Self { name, record_type_code, record_class_code, ttl, data, decoded })
  }

  /// Returns the name the record belongs to.
  #[must_use]
  pub const fn name(&self) -> &DomainName {
    &self.name
  }

  /// Returns the record type code.
  #[must_use]
  pub const fn record_type_code(&self) -> RecordTypeCode {
    self.record_type_code
  }

  /// Returns the record class code.
  #[must_use]
  pub const fn record_class_code(&self) -> RecordClassCode {
    self.record_class_code
  }

  /// Returns how long the record may be cached. Zero means it must not be
  /// cached, which the original calls `Ttl.never`.
  #[must_use]
  pub const fn ttl(&self) -> Duration {
    self.ttl
  }

  /// Returns the record data as the message holds it.
  #[must_use]
  pub fn data(&self) -> &[u8] {
    &self.data
  }

  /// Returns the record with its data read as its type says.
  #[must_use]
  pub const fn decoded(&self) -> &DecodedRecord {
    &self.decoded
  }
}

fn read_ipv4(data: &mut WireReader<'_>) -> Result<IpAddr, WireFormatError> {
  Ok(Ipv4Addr::from(read_address(data)?).into())
}

fn read_ipv6(data: &mut WireReader<'_>) -> Result<Ipv6Addr, WireFormatError> {
  let ip = Ipv6Addr::from(read_address::<16>(data)?);
  if ip.to_ipv4_mapped().is_some() {
    return Err(WireFormatError::MappedIpv4Address);
  }
  Ok(ip)
}

fn read_address<const LENGTH: usize>(data: &mut WireReader<'_>) -> Result<[u8; LENGTH], WireFormatError> {
  data.read_up_to(LENGTH).try_into().map_err(|_| WireFormatError::Truncated)
}
