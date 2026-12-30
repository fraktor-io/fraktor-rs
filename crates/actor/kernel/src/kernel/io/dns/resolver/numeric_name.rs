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

use core::net::{Ipv4Addr, Ipv6Addr};

#[cfg(test)]
#[path = "numeric_name_test.rs"]
mod tests;

/// What a name that is written like an address stands for.
///
/// Mirrors `isInetAddress` of `AsyncDnsResolver` together with `InetAddress.getByName`: the two patterns
/// decide whether a name is taken for an address at all, and they let some names pass that are none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NumericName {
  /// An IPv4 address, also one that is written as an IPv4-mapped IPv6 address.
  V4(Ipv4Addr),
  /// An IPv6 address and the number of its zone.
  V6(Ipv6Addr, Option<u32>),
  /// An IPv6 address whose zone is no number. It may be the name of a network interface, which the kernel
  /// cannot look up.
  NamedZone,
  /// No address, such as `256.1.1.1`.
  Malformed,
}

impl NumericName {
  /// Reads `name`, or returns `None` when it has to be looked up.
  pub(super) fn parse(name: &str) -> Option<Self> {
    Self::parse_v4(name).or_else(|| Self::parse_v6(name))
  }

  /// Four numbers of up to three digits. They are decimal, also with leading zeros.
  fn parse_v4(name: &str) -> Option<Self> {
    let numbers = without_line_end(name);
    let mut parts = numbers.split('.').map(up_to_three_digits);
    let octets = [parts.next()??, parts.next()??, parts.next()??, parts.next()??];
    if parts.next().is_some() {
      return None;
    }
    let [Ok(first), Ok(second), Ok(third), Ok(fourth)] = octets.map(u8::try_from) else {
      return Some(Self::Malformed);
    };
    let is_whole = numbers.len() == name.len();
    Some(if is_whole { Self::V4(Ipv4Addr::new(first, second, third, fourth)) } else { Self::Malformed })
  }

  /// An IPv6 address with an optional zone. White space around it makes it no address.
  fn parse_v6(name: &str) -> Option<Self> {
    let text = name.trim_start_matches(is_white_space);
    let address_end = text.find(|c: char| !c.is_ascii_hexdigit() && c != ':' && c != '.').unwrap_or(text.len());
    let (address, rest) = text.split_at(address_end);
    let address: Ipv6Addr = address.parse().ok()?;
    let (zone, rest) = match rest.strip_prefix('%') {
      | Some(rest) => {
        let (zone, rest) = rest.split_at(rest.find(is_line_end).unwrap_or(rest.len()));
        if zone.is_empty() {
          return None;
        }
        (Some(zone), rest)
      },
      | None => (None, rest),
    };
    if !matches!(rest.trim_start_matches(is_white_space), "" | "\u{85}" | "\u{2028}" | "\u{2029}") {
      return None;
    }
    let is_whole = text.len() == name.len() && rest.is_empty();
    Some(match (zone, address.to_ipv4_mapped()) {
      | _ if !is_whole => Self::Malformed,
      | (None, Some(mapped)) => Self::V4(mapped),
      | (None, None) => Self::V6(address, None),
      | (Some(_), Some(_)) => Self::Malformed,
      | (Some(zone), None) => zone_number(zone).map_or(Self::NamedZone, |zone| Self::V6(address, Some(zone))),
    })
  }
}

fn up_to_three_digits(part: &str) -> Option<u16> {
  let is_number = matches!(part.len(), 1..=3) && part.bytes().all(|digit| digit.is_ascii_digit());
  is_number.then(|| part.parse().ok())?
}

/// The number of a zone is an `Int` in the original.
fn zone_number(zone: &str) -> Option<u32> {
  let is_number = zone.bytes().all(|digit| digit.is_ascii_digit());
  let number = is_number.then(|| zone.parse::<i32>().ok())??;
  u32::try_from(number).ok()
}

/// `$` of a pattern matches at the end of a text and before a line end there.
fn without_line_end(text: &str) -> &str {
  text.strip_suffix("\r\n").or_else(|| text.strip_suffix(is_line_end)).unwrap_or(text)
}

/// The characters that `.` of a pattern does not match.
const fn is_line_end(c: char) -> bool {
  matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
}

/// The characters that `\s` of a pattern matches.
const fn is_white_space(c: char) -> bool {
  matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r')
}
