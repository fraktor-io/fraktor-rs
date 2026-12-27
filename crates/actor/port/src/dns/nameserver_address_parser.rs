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
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A name server address parser.

use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use super::NameserverAddressError;

#[cfg(test)]
#[path = "nameserver_address_parser_test.rs"]
mod tests;

// The original's `DnsFallbackPort`.
const FALLBACK_PORT: u16 = 53;

/// Parses a name server address of the form `host` or `host:port`.
///
/// Mirrors `org.apache.pekko.io.dns.DnsSettings.parseNameserverAddress`, which
/// matches `(.*?)(?::(\d+))?` across the whole text. A bracketed host is read as
/// IPv6. An unbracketed host can be IPv4 or IPv6. A host name is reported as
/// [`NameserverAddressError::UnsupportedHost`].
///
/// If one or more ASCII digits follow the last `:`, the parser reads those
/// digits as the port and the prefix as the host. Otherwise it reads the whole
/// text as the host and uses port 53. A port outside the `u16` range returns
/// [`NameserverAddressError::InvalidPort`].
///
/// An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) is returned as the IPv4
/// address, as Java's `InetAddress` does for the original's
/// `InetSocketAddress`. An IPv4 address may pad its four parts with leading
/// zeros (`008.008.008.008` is `8.8.8.8`), as Java's `InetAddress` reads each
/// part as a decimal number.
///
/// A line terminator (`\n`, `\r`, `U+0085`, `U+2028` or `U+2029`) produces
/// [`NameserverAddressError::Unparseable`]. The original throws
/// `IllegalArgumentException` because the regular expression's `.` excludes
/// line terminators.
///
/// # Errors
///
/// Returns [`NameserverAddressError::Unparseable`] when `text` contains a line
/// terminator, [`NameserverAddressError::InvalidPort`] when the digits after the
/// last `:` are not a `u16`, and [`NameserverAddressError::UnsupportedHost`]
/// when the host is not a numeric IP address.
pub fn parse_nameserver_address(text: &str) -> Result<SocketAddr, NameserverAddressError> {
  if text.contains(['\n', '\r', '\u{0085}', '\u{2028}', '\u{2029}']) {
    return Err(NameserverAddressError::Unparseable);
  }
  let (host, port) = split_host_and_port(text)?;
  let ip = parse_host(host)?;
  Ok(SocketAddr::new(ip.to_canonical(), port))
}

// Splits at the last `:` when the suffix is a non-empty run of ASCII digits.
fn split_host_and_port(text: &str) -> Result<(&str, u16), NameserverAddressError> {
  match text.rfind(':') {
    | Some(index) => {
      let (host, rest) = text.split_at(index);
      let port = &rest[1..];
      if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()) {
        let port = port.parse::<u16>().map_err(|_| NameserverAddressError::InvalidPort)?;
        return Ok((host, port));
      }
      Ok((text, FALLBACK_PORT))
    },
    | None => Ok((text, FALLBACK_PORT)),
  }
}

// Reads a bracketed host as IPv6, anything else as an IPv4 or IPv6 literal.
fn parse_host(host: &str) -> Result<IpAddr, NameserverAddressError> {
  if let Some(inner) = host.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) {
    return inner.parse::<Ipv6Addr>().map(IpAddr::V6).map_err(|_| NameserverAddressError::UnsupportedHost);
  }
  if let Some(ipv4) = parse_dotted_decimal_ipv4(host) {
    return Ok(IpAddr::V4(ipv4));
  }
  host.parse::<IpAddr>().map_err(|_| NameserverAddressError::UnsupportedHost)
}

// Java's four-part IPv4 literal: four non-empty runs of ASCII digits separated
// by `.`, each read as a decimal number up to 255. Unlike `Ipv4Addr::from_str`,
// a part may have leading zeros.
fn parse_dotted_decimal_ipv4(host: &str) -> Option<Ipv4Addr> {
  let mut octets = [0_u8; 4];
  let mut parts = host.split('.');
  for octet in &mut octets {
    *octet = parse_decimal_octet(parts.next()?)?;
  }
  if parts.next().is_some() {
    return None;
  }
  Some(Ipv4Addr::from(octets))
}

// One part of a four-part IPv4 literal: one or more ASCII digits, at most 255.
fn parse_decimal_octet(part: &str) -> Option<u8> {
  if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let digits = part.trim_start_matches('0');
  if digits.is_empty() {
    return Some(0);
  }
  digits.parse::<u8>().ok()
}
