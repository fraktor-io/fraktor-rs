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

//! Parsed components of an absolute or relative URI as understood by
//! `java.net.URI`.

use alloc::borrow::Cow;
use alloc::vec::Vec;

use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::text::decode_utf8;

#[cfg(test)]
#[path = "uri_parts_test.rs"]
mod tests;

/// A URI split into the parts an address is read from: scheme, user info, host, port, path, and fragment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UriParts<'a> {
  scheme: &'a str,
  user_info: Option<Cow<'a, str>>,
  host: Option<&'a str>,
  port: Option<u16>,
  raw_path: &'a str,
  raw_fragment: Option<&'a str>,
}

impl<'a> UriParts<'a> {
  /// Reads `scheme:` followed by `//`, an authority, and a path, or by a path without `//`. A query (`?`) and a
  /// fragment (`#`) may follow.
  ///
  /// The scheme starts with an ASCII letter and holds only letters, digits, `+`, `-`, and `.` (`a+b.c-d` is accepted,
  /// `1x` and `a_b` are rejected). The authority is `user-info@host:port` or `host`, and it ends before `/`, `?`, or
  /// `#`. An empty authority is rejected (`pekko://`, `pekko:///system`, `pekko://:2552`). User info that holds a
  /// character it may not hold or a malformed %-escape is rejected (`sys%2Gtem`, `sys]tem`). The host must read as an
  /// IPv4 address, an IPv6 address in square brackets, or a host name, and anything else is rejected (`sys_tem`,
  /// `sys%41tem`, `host.1a`, `256.1.1.1`, `[::1`). A port after `:` is ASCII digits from 0 to 65535. An empty, signed,
  /// or larger port is rejected. The path, query, and fragment are rejected when they hold a control character, a space
  /// or separator character, one of `{}|^"<>`, `` ` ``, or `\`, or a malformed %-escape (`?%4`, `?%zz`). A `#` inside
  /// the fragment is also rejected (`#f#g`).
  pub(crate) fn parse(input: &'a str) -> Option<Self> {
    let (scheme, rest) = input.split_once(':')?;
    let (rest, fragment) = strip_valid_query_and_fragment(rest)?;
    let (user_info, host, port, path) = match rest.strip_prefix("//") {
      | Some(rest) => {
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let (user_info, host_port) = match authority.split_once('@') {
          | Some((user_info, host_port)) => (Some(decode_user_info(user_info)?), host_port),
          | None => (None, authority),
        };
        let (host, port) = split_host_port(host_port)?;
        if !is_host(host) {
          return None;
        }
        (user_info, Some(host), port, path)
      },
      | None => (None, None, None, rest),
    };
    (is_scheme(scheme) && is_raw_path(path)).then_some(Self {
      scheme,
      user_info,
      host,
      port,
      raw_path: path,
      raw_fragment: fragment,
    })
  }

  /// Returns the address of the URI, keeping the scheme as written (`PEKKO` stays `PEKKO`).
  ///
  /// Only two forms are accepted. The form `pekko://system` uses the host as the system name and has no host or port.
  /// The form `pekko://system@host:2552` uses the user info, with its %-escapes decoded, as the system name and has a
  /// host and a port. A URI without an authority (`pekko:system`), a port on the form without `@`
  /// (`pekko://system:2552`), and a missing port on the form with `@` (`pekko://system@host`) are rejected.
  pub(crate) fn address(&self) -> Option<Address> {
    Address::from_authority(self.scheme, self.host?, self.user_info.as_deref(), self.port)
  }

  /// Returns the raw path beginning with `/`, or an empty string.
  pub(crate) fn raw_path(&self) -> &'a str {
    self.raw_path
  }

  /// Returns the raw fragment, which is not percent-decoded, if present.
  pub(crate) fn raw_fragment(&self) -> Option<&'a str> {
    self.raw_fragment
  }
}

/// Returns `rest` without its query and fragment, and the fragment, or `None`
/// when either of them holds a character `java.net.URI` refuses there (it
/// checks both against `uric`).
fn strip_valid_query_and_fragment(rest: &str) -> Option<(&str, Option<&str>)> {
  let (before_fragment, fragment) = match rest.find('#') {
    | Some(index) => (&rest[..index], Some(&rest[index + 1..])),
    | None => (rest, None),
  };
  let (hierarchical, query) = match before_fragment.find('?') {
    | Some(index) => (&before_fragment[..index], Some(&before_fragment[index + 1..])),
    | None => (before_fragment, None),
  };
  if query.is_some_and(|query| !is_uric(query)) || fragment.is_some_and(|fragment| !is_uric(fragment)) {
    return None;
  }
  Some((hierarchical, fragment))
}

/// The raw path and fragment of a relative URI reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RelativeUriParts<'a> {
  raw_path: &'a str,
  raw_fragment: Option<&'a str>,
}

impl<'a> RelativeUriParts<'a> {
  /// Parses a relative URI reference or returns `None`.
  ///
  /// Returns `None` for inputs carrying a scheme, for network-path
  /// references starting with `//`, and for inputs that violate the
  /// RFC 2396 character rules.
  pub(crate) fn parse(input: &'a str) -> Option<Self> {
    let scheme_end = input.find(['/', '?', '#']).unwrap_or(input.len());
    if input[..scheme_end].contains(':') {
      return None;
    }
    if input.starts_with("//") {
      return None;
    }
    let (before_fragment, raw_fragment) = match input.find('#') {
      | Some(index) => (&input[..index], Some(&input[index + 1..])),
      | None => (input, None),
    };
    let raw_path = match before_fragment.find('?') {
      | Some(index) => {
        if !is_uric(&before_fragment[index + 1..]) {
          return None;
        }
        &before_fragment[..index]
      },
      | None => before_fragment,
    };
    if !is_raw_path(raw_path) {
      return None;
    }
    if let Some(fragment) = raw_fragment {
      if !is_uric(fragment) {
        return None;
      }
    }
    Some(Self { raw_path, raw_fragment })
  }

  /// Returns the raw path, which is not percent-decoded.
  pub(crate) fn raw_path(&self) -> &'a str {
    self.raw_path
  }

  /// Returns the raw fragment, which is not percent-decoded, if present.
  pub(crate) fn raw_fragment(&self) -> Option<&'a str> {
    self.raw_fragment
  }
}

/// Splits the host from the port, keeping the brackets of an IPv6 reference
/// such as `[::1]` in the host, as `java.net.URI.getHost` does.
fn split_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
  if authority.starts_with('[') {
    let close = authority.find(']')?;
    let (host, rest) = authority.split_at(close + 1);
    if rest.is_empty() {
      return Some((host, None));
    }
    let port = rest.strip_prefix(':')?;
    return Some((host, Some(parse_port(port)?)));
  }
  match authority.rsplit_once(':') {
    | Some((host, port)) => Some((host, Some(parse_port(port)?))),
    | None => Some((authority, None)),
  }
}

fn parse_port(port: &str) -> Option<u16> {
  if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  port.parse().ok()
}

fn is_scheme(scheme: &str) -> bool {
  let mut bytes = scheme.bytes();
  match bytes.next() {
    | Some(first) if first.is_ascii_alphabetic() => {},
    | _ => return false,
  }
  bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'-' || byte == b'.')
}

/// Returns the system name read from the user info (the part before `@`): the %-escapes are decoded, and the bytes are
/// read as UTF-8 by `decode_utf8`.
///
/// Accepts ASCII letters and digits, `-_.!~*'()`, `;:&=+$,`, %-escapes, and non-ASCII characters that are neither
/// control characters nor space or separator characters (`sys\u{00E9}tem`). Empty user info is accepted. Any other
/// character (`[`, `]`, `@`, a space or separator character, a control character) and a `%` not followed by two hex
/// digits (`sys%2Gtem`, `sys%`) are rejected. Bytes that are not valid UTF-8 after decoding become U+FFFD
/// (`sys%C0%AFtem`).
fn decode_user_info(user_info: &str) -> Option<Cow<'_, str>> {
  if !all_chars_or_escaped(user_info, is_user_info_byte) {
    return None;
  }
  let Some((head, escaped)) = user_info.split_once('%') else {
    return Some(Cow::Borrowed(user_info));
  };
  let mut bytes = head.as_bytes().to_vec();
  for piece in escaped.split('%') {
    let (hex, rest) = piece.split_at_checked(2)?;
    bytes.push(u8::from_str_radix(hex, 16).ok()?);
    bytes.extend_from_slice(rest.as_bytes());
  }
  Some(Cow::Owned(decode_utf8(&bytes)))
}

fn is_user_info_byte(byte: u8) -> bool {
  is_unreserved(byte)
    || byte == b';'
    || byte == b':'
    || byte == b'&'
    || byte == b'='
    || byte == b'+'
    || byte == b'$'
    || byte == b','
}

fn is_host(host: &str) -> bool {
  !host.is_empty() && (is_hostname(host) || is_ipv4(host) || is_ipv6_reference(host))
}

/// Accepts a host name: labels separated by `.`, with one optional trailing `.` (`host.`, `www.example.`).
///
/// A label holds ASCII letters, digits, and `-`, and neither starts nor ends with `-`. When there are two or more
/// labels, the last label starts with a letter (`123` and `1a.b` are accepted, `1.2.3` and `host.1a` are rejected).
/// An empty name, an empty label, a name that holds `_`, `~`, `%`, or a non-ASCII character (`sys_tem`,
/// `sys\u{00E9}tem`), and a label that starts or ends with `-` (`-system`, `system-`) are rejected.
fn is_hostname(host: &str) -> bool {
  let name = host.strip_suffix('.').unwrap_or(host);
  let top_label_ok = match name.rsplit_once('.') {
    | Some((_, top)) => top.starts_with(|c: char| c.is_ascii_alphabetic()),
    | None => true,
  };
  top_label_ok && name.split('.').all(is_hostname_label)
}

fn is_hostname_label(label: &str) -> bool {
  let bytes = label.as_bytes();
  if bytes.is_empty() {
    return false;
  }
  let first = bytes[0];
  let last = bytes[bytes.len() - 1];
  if !first.is_ascii_alphanumeric() || !last.is_ascii_alphanumeric() {
    return false;
  }
  bytes.iter().all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
}

fn is_ipv4(host: &str) -> bool {
  let labels: Vec<&str> = host.split('.').collect();
  labels.len() == 4
    && labels
      .iter()
      .all(|label| !label.is_empty() && label.bytes().all(|byte| byte.is_ascii_digit()) && label.parse::<u8>().is_ok())
}

/// Returns whether `host` is a bracketed IPv6 address with an optional scope
/// id, as `java.net.URI` accepts it (RFC 2732, RFC 2373 and the `%` scope id
/// of `[fe80::1%eth0]`).
fn is_ipv6_reference(host: &str) -> bool {
  let Some(inner) = host.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) else {
    return false;
  };
  match inner.split_once('%') {
    | Some((address, scope)) => is_ipv6_address(address) && is_scope_id(scope),
    | None => is_ipv6_address(inner),
  }
}

/// Returns whether `address` is an RFC 2373 IPv6 address: eight groups of up
/// to four hexadecimal digits, with at most one `::` standing for one or more
/// zero groups and an IPv4 address allowed as the last two groups.
fn is_ipv6_address(address: &str) -> bool {
  match address.split_once("::") {
    | Some((head, tail)) => match (ipv6_group_count(head, false), ipv6_group_count(tail, true)) {
      | (Some(head), Some(tail)) => head + tail <= 7,
      | _ => false,
    },
    | None => ipv6_group_count(address, true) == Some(8),
  }
}

/// Counts the 16-bit groups of a `:`-separated sequence, counting an IPv4
/// address in the last position as two, or returns `None` when a group is
/// malformed.
fn ipv6_group_count(sequence: &str, ipv4_last: bool) -> Option<usize> {
  if sequence.is_empty() {
    return Some(0);
  }
  let groups: Vec<&str> = sequence.split(':').collect();
  let last = groups.len() - 1;
  let mut count = 0;
  for (index, group) in groups.iter().enumerate() {
    if ipv4_last && index == last && group.contains('.') {
      if !is_ipv4(group) {
        return None;
      }
      count += 2;
    } else if (1..=4).contains(&group.len()) && group.bytes().all(|byte| byte.is_ascii_hexdigit()) {
      count += 1;
    } else {
      return None;
    }
  }
  Some(count)
}

fn is_scope_id(scope: &str) -> bool {
  !scope.is_empty() && scope.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'.')
}

/// Returns whether `path` consists only of `/`, path characters, or `%`
/// followed by two hexadecimal digits, as RFC 2396 defines `escaped`.
fn is_raw_path(path: &str) -> bool {
  all_chars_or_escaped(path, |byte| byte == b'/' || is_path_char(byte))
}

fn is_path_char(byte: u8) -> bool {
  is_unreserved(byte)
    || byte == b':'
    || byte == b'@'
    || byte == b'&'
    || byte == b'='
    || byte == b'+'
    || byte == b'$'
    || byte == b','
    || byte == b';'
}

/// Returns whether `text` consists only of RFC 2396 `uric` characters or of
/// `%` followed by two hexadecimal digits.
///
/// As `java.net.URI` does for a query and a fragment (`L_URIC`), the reserved
/// characters include `[` and `]`, which RFC 2732 added.
fn is_uric(text: &str) -> bool {
  all_chars_or_escaped(text, is_uric_char)
}

fn is_uric_char(byte: u8) -> bool {
  is_unreserved(byte)
    || byte == b';'
    || byte == b'/'
    || byte == b'?'
    || byte == b':'
    || byte == b'@'
    || byte == b'&'
    || byte == b'='
    || byte == b'+'
    || byte == b'$'
    || byte == b','
    || byte == b'['
    || byte == b']'
}

fn is_unreserved(byte: u8) -> bool {
  byte.is_ascii_alphanumeric()
    || byte == b'-'
    || byte == b'_'
    || byte == b'.'
    || byte == b'!'
    || byte == b'~'
    || byte == b'*'
    || byte == b'\''
    || byte == b'('
    || byte == b')'
}

/// Returns true when every character of `s` is an accepted character or a %-escape.
///
/// An ASCII character is accepted when `allowed` returns true for its byte. A `%` is accepted only when two hex digits
/// follow it (`%41` is accepted, `%2G` and a trailing `%` are rejected). A non-ASCII character is accepted unless it is
/// a control character (U+0080 to U+009F) or a space or separator character (U+00A0, U+2028, U+3000, and so on), so
/// U+00E9, U+00AD, and U+200B are accepted.
fn all_chars_or_escaped(s: &str, allowed: fn(u8) -> bool) -> bool {
  let mut chars = s.chars();
  while let Some(c) = chars.next() {
    let accepted = match c {
      | '%' => {
        chars.next().is_some_and(|d| d.is_ascii_hexdigit()) && chars.next().is_some_and(|d| d.is_ascii_hexdigit())
      },
      | c if c.is_ascii() => allowed(c as u8),
      | c => c >= '\u{A0}' && !is_space_separator(c),
    };
    if !accepted {
      return false;
    }
  }
  true
}

/// Returns whether `c` is in the Unicode categories `Zs`, `Zl` or `Zp`, which
/// `Character.isSpaceChar` tests. Only the non-ASCII ones reach this check.
fn is_space_separator(c: char) -> bool {
  matches!(
    c,
    '\u{00A0}' | '\u{1680}' | '\u{2000}'..='\u{200A}' | '\u{2028}' | '\u{2029}' | '\u{202F}' | '\u{205F}' | '\u{3000}'
  )
}
