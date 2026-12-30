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

//! Unit tests for [`Resolved`](super::Resolved).

use alloc::{string::ToString, vec, vec::Vec};
use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use super::Resolved;
use crate::kernel::io::dns::{dns_resource_records::ResourceRecord, settings::Ttl};

fn ipv4(last: u8) -> ResourceRecord {
  let ip = Ipv4Addr::new(192, 0, 2, last).into();
  ResourceRecord::A { name: "host".to_string(), ttl: Ttl::effectively_forever(), ip }
}

fn ipv6(scope_id: Option<u32>) -> ResourceRecord {
  ResourceRecord::Aaaa { name: "host".to_string(), ttl: Ttl::effectively_forever(), ip: Ipv6Addr::LOCALHOST, scope_id }
}

/// `DnsProtocol.scala:105-109`: the first IPv4 address comes before an IPv6 address.
#[test]
fn an_answer_gives_one_address() {
  let v4 = |last| Some(SocketAddr::from((Ipv4Addr::new(192, 0, 2, last), 53)));
  let v6 = |scope| Some(SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 53, 0, scope)));
  for (records, address) in [
    (Vec::new(), None),
    (vec![ipv4(1), ipv4(2)], v4(1)),
    (vec![ipv6(None), ipv4(2)], v4(2)),
    (vec![ipv6(None)], v6(0)),
    (vec![ipv6(Some(3))], v6(3)),
  ] {
    assert_eq!(Resolved::new("host", records.clone()).socket_address(53), address, "{records:?}");
  }
}
