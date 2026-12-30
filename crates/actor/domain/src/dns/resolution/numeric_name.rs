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

//! Names that are written as addresses.

use core::net::Ipv6Addr;

use super::zone::Zone;

#[cfg(test)]
#[path = "numeric_name_test.rs"]
mod tests;

/// What a name that is written like an address stands for.
///
/// Mirrors `isInetAddress` of `AsyncDnsResolver` together with `InetAddress.getByName`: the two patterns
/// decide whether a name is taken for an address at all, and they let some names pass that are none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericName {
  /// An IPv4 address, also one that is written as an IPv4-mapped IPv6 address.
  V4([u8; 4]),
  /// An IPv6 address and the number of its zone.
  V6([u8; 16], Option<u32>),
  /// An IPv6 address whose zone is no number. It may be the name of a network interface, which the kernel
  /// cannot look up.
  NamedZone,
  /// No address, such as `256.1.1.1`.
  Malformed,
}

impl NumericName {
  /// Reads a literal in network byte order. Returns `None` for a name that needs a DNS lookup.
  #[must_use]
  pub fn parse(name: &str) -> Option<Self> {
    let numbers = name.strip_suffix("\r\n").or_else(|| name.strip_suffix(|c| is_line_end(c as u32))).unwrap_or(name);
    let mut parts = numbers.split('.').map(|part| {
      let decimal = part.bytes().all(|digit| digit.is_ascii_digit());
      field(part.len(), decimal, part.parse().ok())
    });
    let fields = (parts.next().flatten(), parts.next().flatten(), parts.next().flatten(), parts.next().flatten());
    Self::ipv4(fields, parts.next().is_some(), numbers.len() == name.len()).or_else(|| Self::parse_v6(name))
  }

  /// Test the complete pattern before checking the octet range. For example, `256.0.0.1.test` needs DNS.
  const fn ipv4(
    fields: (Option<u16>, Option<u16>, Option<u16>, Option<u16>),
    extra: bool,
    whole: bool,
  ) -> Option<Self> {
    let (Some(a), Some(b), Some(c), Some(d)) = fields else {
      return None;
    };
    if extra {
      None
    } else if !whole || a > 255 || b > 255 || c > 255 || d > 255 {
      Some(Self::Malformed)
    } else {
      Some(Self::V4([a as u8, b as u8, c as u8, d as u8]))
    }
  }

  fn parse_v6(name: &str) -> Option<Self> {
    let text = name.trim_start_matches(|c| is_white_space(c as u32));
    let end = text.find(|c: char| !c.is_ascii_hexdigit() && c != ':' && c != '.').unwrap_or(text.len());
    let (address, rest) = text.split_at(end);
    let address = address.parse::<Ipv6Addr>().ok();
    let (zone, rest) = match rest.strip_prefix('%') {
      | Some(rest) => {
        let (zone, tail) = rest.split_at(rest.find(|c| is_line_end(c as u32)).unwrap_or(rest.len()));
        let decimal = zone.bytes().all(|digit| digit.is_ascii_digit());
        (Zone::after_percent(zone.len(), decimal, zone.parse().ok()), tail)
      },
      | None => (Zone::Absent, rest),
    };
    let mut suffix = rest.trim_start_matches(|c| is_white_space(c as u32)).chars();
    Self::ipv6(
      address.map(|ip| ip.octets()),
      address.and_then(|ip| ip.to_ipv4_mapped()).map(|ip| ip.octets()),
      zone,
      valid_suffix(suffix.next().map(u32::from), suffix.next().is_some()),
      text.len() == name.len() && rest.is_empty(),
    )
  }

  const fn ipv6(
    address: Option<[u8; 16]>,
    mapped: Option<[u8; 4]>,
    zone: Zone,
    suffix_matches: bool,
    whole: bool,
  ) -> Option<Self> {
    let Some(ip) = address else {
      return None;
    };
    match (zone, mapped) {
      | (Zone::Empty, _) => None,
      | _ if !suffix_matches => None,
      | _ if !whole => Some(Self::Malformed),
      | (Zone::Absent, Some(v4)) => Some(Self::V4(v4)),
      | (Zone::Absent, None) => Some(Self::V6(ip, None)),
      | (_, Some(_)) => Some(Self::Malformed),
      | (Zone::Named, None) => Some(Self::NamedZone),
      | (Zone::Number(number), None) => Some(Self::V6(ip, Some(number))),
    }
  }
}

const fn field(len: usize, decimal: bool, value: Option<u16>) -> Option<u16> {
  if decimal && len > 0 && len <= 3 {
    value
  } else {
    None
  }
}

/// After ASCII white space the pattern end accepts one final line terminator.
const fn valid_suffix(first: Option<u32>, more: bool) -> bool {
  !more && matches!(first, None | Some(0x85 | 0x2028 | 0x2029))
}

/// The characters that `.` of a pattern does not match.
const fn is_line_end(c: u32) -> bool {
  matches!(c, 10 | 13 | 0x85 | 0x2028 | 0x2029)
}

/// The characters that `\s` of a pattern matches.
const fn is_white_space(c: u32) -> bool {
  matches!(c, 9..=13 | 32)
}
