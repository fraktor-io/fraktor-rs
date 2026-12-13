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

use alloc::vec;
use core::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use super::WindowsAdapter;

#[test]
fn ignores_down_adapters_and_selects_only_operational_ones() {
  let down_server = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 53));
  let up_server = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53));

  let adapters = vec![WindowsAdapter::new(false, vec![down_server]), WindowsAdapter::new(true, vec![up_server])];

  assert_eq!(WindowsAdapter::name_servers(&adapters), Some(vec![up_server]));
}

#[test]
fn preserves_order_across_adapters_and_deduplicates_servers() {
  let primary = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53));
  let primary_zero_port = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 0));
  let secondary = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 53, 0, 0));
  let tertiary = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 5353));

  let adapters = vec![
    WindowsAdapter::new(true, vec![primary_zero_port, secondary]),
    WindowsAdapter::new(true, vec![primary, tertiary, secondary]),
  ];

  assert_eq!(WindowsAdapter::name_servers(&adapters), Some(vec![primary, secondary, tertiary]));
}

#[test]
fn maps_zero_port_to_default_and_preserves_explicit_ports() {
  let v4_zero = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 0));
  let v4_explicit = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 11), 5353));
  let v6_zero = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 0, 7, 3));
  let v6_explicit = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2), 8053, 0, 0));

  let adapters = vec![WindowsAdapter::new(true, vec![v4_zero, v4_explicit, v6_zero, v6_explicit])];

  assert_eq!(
    WindowsAdapter::name_servers(&adapters),
    Some(vec![
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 53)),
      v4_explicit,
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 53, 7, 3,)),
      v6_explicit,
    ])
  );
}

#[test]
fn returns_none_when_no_up_adapters_or_no_servers() {
  assert_eq!(WindowsAdapter::name_servers(&[]), None);

  let only_down =
    vec![WindowsAdapter::new(false, vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53))])];
  assert_eq!(WindowsAdapter::name_servers(&only_down), None);

  let up_without_dns = vec![WindowsAdapter::new(true, vec![])];
  assert_eq!(WindowsAdapter::name_servers(&up_without_dns), None);
}

#[test]
fn down_adapter_entries_do_not_affect_ordering_or_deduplication() {
  let addr_a_zero = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 0));
  let addr_a_53 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53));
  let addr_b_53 = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 53));

  let adapters = vec![
    WindowsAdapter::new(false, vec![addr_a_zero]),
    WindowsAdapter::new(true, vec![addr_b_53]),
    WindowsAdapter::new(true, vec![addr_a_53]),
  ];

  assert_eq!(WindowsAdapter::name_servers(&adapters), Some(vec![addr_b_53, addr_a_53]));
}
