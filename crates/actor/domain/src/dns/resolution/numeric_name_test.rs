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

//! Unit tests for [`NumericName`](super::NumericName).
//!
//! The examples cover Pekko v2.0.0 observations and the boundaries of the address patterns in
//! `AsyncDnsResolver.scala:161-175`.

use core::net::{Ipv4Addr, Ipv6Addr};

use super::NumericName;

fn v4(text: &str) -> NumericName {
  NumericName::V4(text.parse::<Ipv4Addr>().expect("an IPv4 address").octets())
}

fn v6(text: &str, scope_id: Option<u32>) -> NumericName {
  NumericName::V6(text.parse::<Ipv6Addr>().expect("an IPv6 address").octets(), scope_id)
}

const MALFORMED: Option<NumericName> = Some(NumericName::Malformed);

fn named_zone(text: &str) -> NumericName {
  NumericName::NamedZone(text.parse::<Ipv6Addr>().expect("an IPv6 address").octets())
}

#[test]
fn an_ipv4_address_is_read_in_decimal() {
  assert_eq!(NumericName::parse("127.0.0.1"), Some(v4("127.0.0.1")));
  assert_eq!(NumericName::parse("010.001.1.1"), Some(v4("10.1.1.1")));
  assert_eq!(NumericName::parse("08.09.1.1"), Some(v4("8.9.1.1")));
}

#[test]
fn a_name_like_an_ipv4_address_is_malformed() {
  for name in ["256.1.1.1", "999.999.999.999", "1.2.3.4\r", "1.2.3.4\n", "1.2.3.4\r\n", "1.2.3.4\u{85}"] {
    assert_eq!(NumericName::parse(name), MALFORMED, "{name:?}");
  }
}

#[test]
fn other_names_with_dots_are_looked_up() {
  for name in
    ["1.2.3", "1.2.3.4 ", " 1.2.3.4", "1.2.3.4.", "1.2.3.4.5", "1.2.3.0004", "1.2..4", "\u{660}.0.0.1", "a.b.c.d", ""]
  {
    assert_eq!(NumericName::parse(name), None, "{name:?}");
  }
}

#[test]
fn an_ipv6_address_is_read() {
  for name in ["::1", "::", "1:2:3:0:0:0:0:0", "::1.2.3.4", "1:2:3:4:5:6:7::", "::2:3:4:5:6:7:8", "ABCD::ef"] {
    assert_eq!(NumericName::parse(name), Some(v6(name, None)), "{name:?}");
  }
}

#[test]
fn a_mapped_address_is_an_ipv4_address() {
  assert_eq!(NumericName::parse("::ffff:1.2.3.4"), Some(v4("1.2.3.4")));
  assert_eq!(NumericName::parse("::ffff:102:304"), Some(v4("1.2.3.4")));
  assert_eq!(NumericName::parse("::ffff:1.2.3.4%1"), MALFORMED);
}

#[test]
fn the_number_of_a_zone_is_kept() {
  for (zone, scope_id) in [("0", 0), ("1", 1), ("01", 1), ("2147483647", 2_147_483_647)] {
    assert_eq!(NumericName::parse(&alloc::format!("fe80::1%{zone}")), Some(v6("fe80::1", Some(scope_id))), "{zone}");
  }
  assert_eq!(NumericName::parse("::1.2.3.4%3"), Some(v6("::1.2.3.4", Some(3))));
}

/// Pekko looks each of these zones up as the name of a network interface.
#[test]
fn any_other_zone_is_a_name() {
  let names = ["+1", "-1", "2147483648", "4294967296", "1a", "1 ", " 1", "0x1", "a b", "1%2", "nosuch", "lo0", "eth0"];
  for zone in names {
    assert_eq!(NumericName::parse(&alloc::format!("fe80::1%{zone}")), Some(named_zone("fe80::1")), "{zone:?}");
  }
  assert_eq!(NumericName::parse("fe80::1%1\n"), MALFORMED);
  assert_eq!(NumericName::parse("fe80::1%lo0\n"), MALFORMED);
  assert_eq!(NumericName::parse("fe80::1%Å"), Some(named_zone("fe80::1")));
  assert_eq!(NumericName::parse("fe80::1%Å\u{85}"), MALFORMED);
  assert_eq!(NumericName::parse("fe80::1%Å\u{2028}1"), None);
}

#[test]
fn white_space_around_an_ipv6_address_is_malformed() {
  for name in [" ::1", "::1 ", "::1\n", "\t::1\r\n", "::1\u{85}", " fe80::1%1"] {
    assert_eq!(NumericName::parse(name), MALFORMED, "{name:?}");
  }
}

#[test]
fn other_names_with_colons_are_looked_up() {
  let names = [
    "fe80::1%",
    "1:2:3:4:5:6:7:8:9",
    "12345::1",
    "1::2::3",
    "[::1]",
    "::ffff:01.2.3.4",
    "::ffff:256.2.3.4",
    "::1\u{a0}",
    "fe80::1%\n1",
  ];
  for name in names {
    assert_eq!(NumericName::parse(name), None, "{name:?}");
  }
}

#[test]
fn the_entire_pattern_must_match_before_address_validation() {
  for name in ["256.0.0.1x", "256.0.0.1.2", "256.0.0.0000", "+1.0.0.1", "1.2.3.4\n\r", "fe80::1%\n", "fe80::1%1\n2"] {
    assert_eq!(NumericName::parse(name), None, "{name:?}");
  }
  for name in ["0.0.0.0\u{2028}", "255.255.255.255\u{2029}", "fe80::1%lo0\r\n", "::ffff:192.0.2.1%lo0"] {
    assert_eq!(NumericName::parse(name), MALFORMED, "{name:?}");
  }
  assert_eq!(NumericName::parse("255.255.255.255"), Some(v4("255.255.255.255")));
  assert_eq!(NumericName::parse("fe80::1%00000000000000000000000001"), Some(v6("fe80::1", Some(1))));
}
