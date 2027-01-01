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

//! A resource record with its data read.

use alloc::string::String;
use core::net::{IpAddr, Ipv6Addr};

use crate::kernel::bytes::byte_string::ByteString;
use crate::kernel::io::dns::settings::Ttl;
use crate::kernel::io::dns::{RecordClassCode, RecordTypeCode};

/// A record of a name, by its type.
///
/// Mirrors `org.apache.pekko.io.dns.ResourceRecord` with its cases `ARecord`, `AAAARecord`, `CNameRecord`,
/// `SRVRecord` and `UnknownRecord`. The record as a message holds it is
/// [`dns::ResourceRecord`](crate::kernel::io::dns::ResourceRecord).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResourceRecord {
  /// An address. As in the original, a resolver may answer `localhost` with an IPv6 address in it.
  A {
    /// The name that the record belongs to.
    name: String,
    /// How long the record may be cached.
    ttl: Ttl,
    /// The address.
    ip: IpAddr,
  },
  /// An IPv6 address.
  Aaaa {
    /// The name that the record belongs to.
    name: String,
    /// How long the record may be cached.
    ttl: Ttl,
    /// The address.
    ip: Ipv6Addr,
    /// The number of the zone of the address, when it was given one, as in `fe80::1%1`, or the scope id of the
    /// network interface that the zone names, as in `fe80::1%eth0`. A name server never gives one.
    scope_id: Option<u32>,
  },
  /// Another name for the name.
  CName {
    /// The name that the record belongs to.
    name: String,
    /// How long the record may be cached.
    ttl: Ttl,
    /// The name that the record stands for.
    canonical_name: String,
  },
  /// Where a service is.
  Srv {
    /// The name that the record belongs to.
    name: String,
    /// How long the record may be cached.
    ttl: Ttl,
    /// The priority of the target. A smaller one comes first.
    priority: u16,
    /// The share of the target among those of the same priority.
    weight: u16,
    /// The port of the service.
    port: u16,
    /// The name of the host of the service.
    target: String,
  },
  /// A record of a type that has no case here.
  Unknown {
    /// The name that the record belongs to.
    name: String,
    /// How long the record may be cached.
    ttl: Ttl,
    /// The type of the record.
    record_type_code: RecordTypeCode,
    /// The class of the record.
    record_class_code: RecordClassCode,
    /// The data as the message holds it.
    data: ByteString,
  },
}

impl ResourceRecord {
  /// Returns how long the record may be cached.
  #[must_use]
  pub const fn ttl(&self) -> Ttl {
    match self {
      | Self::A { ttl, .. }
      | Self::Aaaa { ttl, .. }
      | Self::CName { ttl, .. }
      | Self::Srv { ttl, .. }
      | Self::Unknown { ttl, .. } => *ttl,
    }
  }
}
