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

use core::{net::Ipv6Addr, str::FromStr};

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
  /// An IPv6 address whose zone is no number. The text after the percent sign may be the name of a network
  /// interface.
  NamedZone([u8; 16]),
  /// No address, such as `256.1.1.1`.
  Malformed,
}

impl NumericName {
  /// Reads a literal in network byte order. Returns `None` for a name that needs a DNS lookup.
  #[must_use]
  pub fn parse(name: &str) -> Option<Self> {
    match Self::parse_v4(name) {
      | Some(address) => Some(address),
      | None => Self::parse_v6(name),
    }
  }

  fn parse_v4(name: &str) -> Option<Self> {
    let mut rest = name;
    let mut fields = [None; 4];
    let mut index = 0;
    while index < fields.len() {
      let bytes = rest.as_bytes();
      let mut end = 0;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      let (part, tail) = rest.split_at(end);
      fields[index] = field(end, end != 0, u16::from_str(part).ok());
      index += 1;
      rest = tail;
      if index == fields.len() || end == bytes.len() || bytes[end] != b'.' {
        break;
      }
      rest = tail.split_at(1).1;
    }
    Self::ipv4((fields[0], fields[1], fields[2], fields[3]), extra_after_ipv4(rest), rest.is_empty())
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
    let text = skip_white_space(name);
    let bytes = text.as_bytes();
    let mut end = 0;
    while end < bytes.len() && (bytes[end].is_ascii_hexdigit() || matches!(bytes[end], b':' | b'.')) {
      end += 1;
    }
    let (address, tail) = text.split_at(end);
    let Ok(address) = Ipv6Addr::from_str(address) else {
      return None;
    };
    let (zone, rest) = parse_zone(tail);
    let mut suffix = skip_white_space(rest).chars();
    let first = suffix.next().map(u32::from);
    Self::ipv6(
      Some(address.octets()),
      address.to_ipv4_mapped().map(|ip| ip.octets()),
      zone,
      valid_suffix(first, suffix.next().is_some()),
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
      | (Zone::Named, None) => Some(Self::NamedZone(ip)),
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

fn skip_white_space(text: &str) -> &str {
  let bytes = text.as_bytes();
  let mut index = 0;
  while index < bytes.len() && is_white_space(bytes[index] as u32) {
    index += 1;
  }
  text.split_at(index).1
}

fn parse_zone(text: &str) -> (Zone, &str) {
  let bytes = text.as_bytes();
  if bytes.is_empty() || bytes[0] != b'%' {
    return (Zone::Absent, text);
  }
  let mut end = 1;
  while end < bytes.len() && !line_end_at(text, end) {
    end += 1;
  }
  let (head, tail) = text.split_at(end);
  let zone = head.split_at(1).1;
  (Zone::after_percent(end - 1, decimal(zone.as_bytes()), u32::from_str(zone).ok()), tail)
}

fn line_end_at(text: &str, index: usize) -> bool {
  if !text.is_char_boundary(index) {
    return false;
  }
  match text.split_at(index).1.chars().next() {
    | Some(c) => is_line_end(u32::from(c)),
    | None => false,
  }
}

fn decimal(bytes: &[u8]) -> bool {
  let mut index = 0;
  while index < bytes.len() {
    if !bytes[index].is_ascii_digit() {
      return false;
    }
    index += 1;
  }
  true
}

fn extra_after_ipv4(text: &str) -> bool {
  let mut chars = text.chars();
  let Some(first) = chars.next() else {
    return false;
  };
  !is_line_end(u32::from(first)) || (chars.next().is_some() && text != "\r\n")
}
