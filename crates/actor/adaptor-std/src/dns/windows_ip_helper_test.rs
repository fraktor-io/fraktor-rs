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

//! Unit tests for the Windows IP Helper reader.
//!
//! Every test builds the native structures `GetAdaptersAddresses` writes, with
//! known addresses, so the conversion is checked without the host's network
//! configuration.

use alloc::vec;
use alloc::vec::Vec;
use core::{
  net::{Ipv6Addr, SocketAddr},
  ptr,
};

use windows_sys::Win32::{
  NetworkManagement::{
    IpHelper::{IP_ADAPTER_ADDRESSES_LH, IP_ADAPTER_DNS_SERVER_ADDRESS_XP, IP_ADAPTER_UNICAST_ADDRESS_LH},
    Ndis::{IfOperStatusDown, IfOperStatusUp},
  },
  Networking::WinSock::{
    AF_INET, AF_INET6, AF_UNSPEC, IN6_ADDR, IN6_ADDR_0, IN_ADDR, IN_ADDR_0, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6,
    SOCKADDR_IN6_0, SOCKET_ADDRESS,
  },
};

use super::{adapters, ipv6_addresses, socket_address};
use crate::dns::windows_adapter::WindowsAdapter;

fn addr(text: &str) -> SocketAddr {
  text.parse().expect("a socket address literal")
}

fn ipv4(octets: [u8; 4], port: u16) -> SOCKADDR_IN {
  SOCKADDR_IN {
    sin_family: AF_INET,
    sin_port: port.to_be(),
    sin_addr: IN_ADDR { S_un: IN_ADDR_0 { S_addr: u32::from_ne_bytes(octets) } },
    ..Default::default()
  }
}

fn ipv6(text: &str, port: u16, scope_id: u32) -> SOCKADDR_IN6 {
  SOCKADDR_IN6 {
    sin6_family: AF_INET6,
    sin6_port: port.to_be(),
    sin6_addr: IN6_ADDR { u: IN6_ADDR_0 { Byte: text.parse::<Ipv6Addr>().expect("an IPv6 literal").octets() } },
    Anonymous: SOCKADDR_IN6_0 { sin6_scope_id: scope_id },
    ..Default::default()
  }
}

fn dns_server(sockaddr: *mut SOCKADDR, length: usize) -> IP_ADAPTER_DNS_SERVER_ADDRESS_XP {
  IP_ADAPTER_DNS_SERVER_ADDRESS_XP {
    Address: SOCKET_ADDRESS {
      lpSockaddr: sockaddr,
      iSockaddrLength: i32::try_from(length).expect("a socket address length"),
    },
    ..Default::default()
  }
}

// The address and port are in network byte order in `SOCKADDR_IN`.
#[test]
fn an_ipv4_socket_address_is_read_in_network_byte_order() {
  let mut sockaddr = ipv4([192, 0, 2, 1], 53);
  let read = unsafe { socket_address(ptr::from_mut(&mut sockaddr).cast(), size_of::<SOCKADDR_IN>()) };
  assert_eq!(read, Some(addr("192.0.2.1:53")));
}

// An IPv6 address keeps its port and scope ID, which `WindowsAdapter` needs.
#[test]
fn an_ipv6_socket_address_keeps_its_port_and_scope_id() {
  let mut sockaddr = ipv6("fe80::1", 5353, 7);
  let read = unsafe { socket_address(ptr::from_mut(&mut sockaddr).cast(), size_of::<SOCKADDR_IN6>()) };
  let SocketAddr::V6(read) = read.expect("an IPv6 address") else {
    panic!("not an IPv6 address");
  };
  assert_eq!(read.ip(), &"fe80::1".parse::<Ipv6Addr>().expect("an IPv6 literal"));
  assert_eq!(read.port(), 5353);
  assert_eq!(read.scope_id(), 7);
}

// Another family, and a missing address, are not read.
#[test]
fn another_family_or_no_address_is_none() {
  let mut sockaddr = SOCKADDR { sa_family: AF_UNSPEC, ..Default::default() };
  assert_eq!(unsafe { socket_address(ptr::from_mut(&mut sockaddr), size_of::<SOCKADDR>()) }, None);
  assert_eq!(unsafe { socket_address(ptr::null(), size_of::<SOCKADDR>()) }, None);
  assert_eq!(unsafe { socket_address(ptr::null(), 0) }, None);
}

// A reported length shorter than the family's socket address is skipped,
// for a length of 0, a length one byte short, and a length that would fit
// the other family but not this one. The exact length is read.
#[test]
fn a_socket_address_whose_reported_length_is_too_short_is_none() {
  let mut v4 = ipv4([192, 0, 2, 1], 53);
  let v4_ptr = ptr::from_mut(&mut v4).cast::<SOCKADDR>();
  assert_eq!(unsafe { socket_address(v4_ptr, 0) }, None);
  assert_eq!(unsafe { socket_address(v4_ptr, 1) }, None);
  assert_eq!(unsafe { socket_address(v4_ptr, size_of::<SOCKADDR_IN>() - 1) }, None);
  assert_eq!(unsafe { socket_address(v4_ptr, size_of::<SOCKADDR_IN>()) }, Some(addr("192.0.2.1:53")));

  let mut v6 = ipv6("2001:db8::1", 53, 0);
  let v6_ptr = ptr::from_mut(&mut v6).cast::<SOCKADDR>();
  assert_eq!(unsafe { socket_address(v6_ptr, 0) }, None);
  assert_eq!(unsafe { socket_address(v6_ptr, size_of::<SOCKADDR_IN>()) }, None);
  assert_eq!(unsafe { socket_address(v6_ptr, size_of::<SOCKADDR_IN6>() - 1) }, None);
  assert_eq!(unsafe { socket_address(v6_ptr, size_of::<SOCKADDR_IN6>()) }, Some(addr("[2001:db8::1]:53")));
}

// The adapter list and each DNS server list are read in order, with each
// adapter's state.
#[test]
fn the_adapter_list_is_read_in_order() {
  let mut first_v4 = ipv4([192, 0, 2, 1], 0);
  let mut first_v6 = ipv6("2001:db8::1", 0, 0);
  let mut second_v4 = ipv4([192, 0, 2, 2], 0);
  let mut first_v6_node = dns_server(ptr::from_mut(&mut first_v6).cast(), size_of::<SOCKADDR_IN6>());
  let mut first_v4_node = dns_server(ptr::from_mut(&mut first_v4).cast(), size_of::<SOCKADDR_IN>());
  first_v4_node.Next = ptr::from_mut(&mut first_v6_node);
  let mut second_v4_node = dns_server(ptr::from_mut(&mut second_v4).cast(), size_of::<SOCKADDR_IN>());

  let mut second = IP_ADAPTER_ADDRESSES_LH {
    OperStatus: IfOperStatusDown,
    FirstDnsServerAddress: ptr::from_mut(&mut second_v4_node),
    ..Default::default()
  };
  let first = IP_ADAPTER_ADDRESSES_LH {
    OperStatus: IfOperStatusUp,
    FirstDnsServerAddress: ptr::from_mut(&mut first_v4_node),
    Next: ptr::from_mut(&mut second),
    ..Default::default()
  };

  assert_eq!(
    unsafe { adapters(ptr::from_ref(&first)) },
    vec![
      WindowsAdapter::new(true, vec![addr("192.0.2.1:0"), addr("[2001:db8::1]:0")]),
      WindowsAdapter::new(false, vec![addr("192.0.2.2:0")]),
    ]
  );
}

// The list walk passes each node's reported length on: a node whose
// reported length is too short is skipped, and the walk goes on to the
// next node.
#[test]
fn a_dns_server_whose_reported_length_is_too_short_is_skipped_in_the_list() {
  let mut short_v4 = ipv4([192, 0, 2, 1], 0);
  let mut valid_v4 = ipv4([192, 0, 2, 2], 0);
  let mut valid_node = dns_server(ptr::from_mut(&mut valid_v4).cast(), size_of::<SOCKADDR_IN>());
  let mut short_node = dns_server(ptr::from_mut(&mut short_v4).cast(), size_of::<SOCKADDR_IN>() - 1);
  short_node.Next = ptr::from_mut(&mut valid_node);
  let first = IP_ADAPTER_ADDRESSES_LH {
    OperStatus: IfOperStatusUp,
    FirstDnsServerAddress: ptr::from_mut(&mut short_node),
    ..Default::default()
  };

  assert_eq!(unsafe { adapters(ptr::from_ref(&first)) }, vec![WindowsAdapter::new(true, vec![addr("192.0.2.2:0")])]);
}

#[test]
fn an_empty_adapter_list_has_no_adapters() {
  assert_eq!(unsafe { adapters(ptr::null()) }, vec![]);
}

// Only the IPv6 addresses of the interface with the index are read, in order.
#[test]
fn the_ipv6_addresses_of_one_interface_are_read_in_order() {
  let mut first_v6 = ipv6("fe80::1", 0, 7);
  let mut second_v6 = ipv6("2001:db8::1", 0, 0);
  let mut other_v6 = ipv6("fe80::2", 0, 8);
  let unicast = |address: &mut SOCKADDR_IN6, next| IP_ADAPTER_UNICAST_ADDRESS_LH {
    Address: SOCKET_ADDRESS {
      lpSockaddr: ptr::from_mut(address).cast(),
      iSockaddrLength: i32::try_from(size_of::<SOCKADDR_IN6>()).expect("a socket address length"),
    },
    Next: next,
    ..Default::default()
  };
  let mut second_node = unicast(&mut second_v6, ptr::null_mut());
  let mut first_node = unicast(&mut first_v6, ptr::from_mut(&mut second_node));
  let mut other_node = unicast(&mut other_v6, ptr::null_mut());
  let mut wanted = IP_ADAPTER_ADDRESSES_LH {
    Ipv6IfIndex: 7,
    FirstUnicastAddress: ptr::from_mut(&mut first_node),
    ..Default::default()
  };
  let other = IP_ADAPTER_ADDRESSES_LH {
    Ipv6IfIndex: 8,
    FirstUnicastAddress: ptr::from_mut(&mut other_node),
    Next: ptr::from_mut(&mut wanted),
    ..Default::default()
  };

  let expected = ["fe80::1", "2001:db8::1"].map(|text| text.parse::<Ipv6Addr>().expect("an IPv6 literal"));
  assert_eq!(unsafe { ipv6_addresses(ptr::from_ref(&other), 7) }, expected);
  assert_eq!(unsafe { ipv6_addresses(ptr::from_ref(&other), 9) }, Vec::<Ipv6Addr>::new());
}
