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

//! Unit tests for the RFC 2396 character rules of [`UriParts`](super::UriParts).

use alloc::format;

use fraktor_actor_kernel_domain::actor::Address;

use super::{is_uric, RelativeUriParts, UriParts};

fn address(uri: &str) -> Option<Address> {
  UriParts::parse(uri)?.address()
}

#[test]
fn accepts_pchar_mark_characters_in_the_path() {
  let parts = UriParts::parse("pekko://sys/a!b").unwrap();
  assert_eq!(parts.raw_path(), "/a!b");

  let parts = UriParts::parse("pekko://sys/a'b(c)").unwrap();
  assert_eq!(parts.raw_path(), "/a'b(c)");

  let parts = UriParts::parse("pekko://sys/a*b~d").unwrap();
  assert_eq!(parts.raw_path(), "/a*b~d");
}

#[test]
fn accepts_percent_escapes_in_the_path_without_decoding() {
  let parts = UriParts::parse("pekko://sys/a%3Ab").unwrap();
  assert_eq!(parts.raw_path(), "/a%3Ab");
}

#[test]
fn rejects_incomplete_or_invalid_percent_escapes_in_the_path() {
  assert!(UriParts::parse("pekko://sys/a%3").is_none());
  assert!(UriParts::parse("pekko://sys/a%zz").is_none());
}

#[test]
fn accepts_user_info_with_symbols() {
  assert_eq!(
    address("pekko://sys:tem+!$,;&='()*~_.-@host:2552"),
    Some(Address::with_host_port("pekko", "sys:tem+!$,;&='()*~_.-", "host", 2552))
  );
  assert_eq!(
    address("pekko://sys%40tem%3A@host:2552"),
    Some(Address::with_host_port("pekko", "sys@tem:", "host", 2552))
  );
  assert_eq!(address("pekko://sys[tem@host:2552"), None);
  assert_eq!(address("pekko://sys%2Gtem@host:2552"), None);
}

#[test]
fn relative_parts_reject_absolute_references() {
  assert!(RelativeUriParts::parse("a:b").is_none());
}

#[test]
fn relative_parts_drop_the_query_and_keep_the_raw_path() {
  let parts = RelativeUriParts::parse("foo?x=1").unwrap();
  assert_eq!(parts.raw_path(), "foo");
  assert_eq!(parts.raw_fragment(), None);
}

#[test]
fn relative_parts_keep_an_empty_fragment() {
  let parts = RelativeUriParts::parse("foo#").unwrap();
  assert_eq!(parts.raw_fragment(), Some(""));
}

#[test]
fn relative_parts_reject_invalid_characters() {
  assert!(RelativeUriParts::parse("a b").is_none());
  assert!(RelativeUriParts::parse("a%zz").is_none());
}

#[test]
fn relative_parts_keep_leading_empty_elements() {
  let parts = RelativeUriParts::parse("/user/a").unwrap();
  assert_eq!(parts.raw_path(), "/user/a");
}

#[test]
fn relative_parse_rejects_a_query_with_illegal_characters() {
  // `java.net.URI` throws for a query that is not RFC 2396 `uric`.
  assert!(RelativeUriParts::parse("/user/c1?bad query").is_none());
}

#[test]
fn relative_parse_accepts_brackets_in_the_query_and_the_fragment() {
  // `java.net.URI` checks a query and a fragment against `L_URIC`, whose
  // reserved characters include `[` and `]` (RFC 2732).
  let parts = RelativeUriParts::parse("/user/c1?x=[a]#[b]").expect("brackets are legal in a query and a fragment");
  assert_eq!(parts.raw_path(), "/user/c1");
  assert_eq!(parts.raw_fragment(), Some("[b]"));
}

#[test]
fn relative_parse_accepts_other_characters_and_rejects_space_separators() {
  // `java.net.URI` accepts non-ASCII characters that are neither controls nor
  // space separators in a path, a query and a fragment.
  let parts = RelativeUriParts::parse("/user/caf\u{e9}?x=\u{e9}#\u{e9}").expect("other characters are legal");
  assert_eq!(parts.raw_path(), "/user/caf\u{e9}");
  assert!(RelativeUriParts::parse("/user/c1?x=\u{3000}").is_none());
  assert!(RelativeUriParts::parse("/user/c1?x=\u{85}").is_none());
}

#[test]
fn absolute_parse_checks_the_query_and_the_fragment() {
  // `java.net.URI` refuses a query or a fragment that is not `uric`, and keeps
  // a valid one apart from the path.
  assert!(UriParts::parse("pekko://S/user/a?bad query").is_none());
  assert!(UriParts::parse("pekko://S/user/a#bad fragment").is_none());
  let parts = UriParts::parse("pekko://S/user/a?x=[1]#7").expect("a valid query and fragment");
  assert_eq!(parts.raw_path(), "/user/a");
}

// The hosts and ports `java.net.URI` (which Pekko v2.0.0 parses with)
// reports for bracketed IPv6 hosts, observed with `new URI(s).getHost()` and
// `getPort()`.
#[test]
fn accepts_bracketed_ipv6_host() {
  assert_eq!(address("pekko://system@[::1]:2552"), Some(Address::with_host_port("pekko", "system", "[::1]", 2552)));
  assert_eq!(
    address("pekko://system@[2001:db8::192.0.2.1]:2552"),
    Some(Address::with_host_port("pekko", "system", "[2001:db8::192.0.2.1]", 2552))
  );
  assert_eq!(
    address("pekko://system@[fe80::1%eth0]:2552"),
    Some(Address::with_host_port("pekko", "system", "[fe80::1%eth0]", 2552))
  );
  assert_eq!(address("pekko://system@[::1:2552"), None);
  assert_eq!(address("pekko://system@[1:2:3:4:5:6:7:8:9]:2552"), None);
}

#[test]
fn rejects_the_ipv6_references_java_net_uri_rejects() {
  let rejected = [
    "pekko://sys@[::1",
    "pekko://sys@[]:2552",
    "pekko://sys@[::1]x:1",
    "pekko://sys@[::1]]:1",
    "pekko://sys@[[::1]]:1",
    "pekko://sys@[1::2::3]:2552",
    "pekko://sys@[1:::2]:1",
    "pekko://sys@[1:2:3:4:5:6:7:8:9]:2552",
    "pekko://sys@[1:2:3:4:5:6:7:1.2.3.4]:2552",
    "pekko://sys@[1:2:3:4:5:6:7:8::]:2552",
    "pekko://sys@[1:2:3:4:5:6:7:8:]:1",
    "pekko://sys@[::1:]:1",
    "pekko://sys@[:1]:2552",
    "pekko://sys@[1:]:2552",
    "pekko://sys@[g::1]:2552",
    "pekko://sys@[01234::1]:2552",
    "pekko://sys@[::1.2.3]:2552",
    "pekko://sys@[::256.1.1.1]:2552",
    "pekko://sys@[::ffff:+1.2.3.4]:2552",
    "pekko://sys@+1.2.3.4:2552",
    "pekko://sys@[v1.x]:2552",
    "pekko://sys@[fe80::1%]:2552",
    "pekko://sys@[fe80::1%a-b]:2552",
    "pekko://sys@[fe80::1%a:b]:2552",
    "pekko://sys@[fe80::1%%41]:2552",
  ];
  for input in rejected {
    assert_eq!(UriParts::parse(input), None, "java.net.URI rejects {input}");
  }
}

fn expected_ascii_uric(byte: u8) -> bool {
  byte.is_ascii_alphanumeric()
    || matches!(
      byte,
      b'-'
        | b'_'
        | b'.'
        | b'!'
        | b'~'
        | b'*'
        | b'\''
        | b'('
        | b')'
        | b';'
        | b'/'
        | b'?'
        | b':'
        | b'@'
        | b'&'
        | b'='
        | b'+'
        | b'$'
        | b','
        | b'['
        | b']'
    )
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:174-179, 188-189, 225-232
// `new URI(addr)` validates query and fragment characters against RFC 2396 `uric` plus RFC 2732 `[`
// and `]`.
#[test]
fn is_uric_matches_rfc2396_and_rfc2732_for_every_ascii_byte() {
  assert!(is_uric(""));
  for byte in 0u8..=0x7F {
    let ch = byte as char;
    let expected = expected_ascii_uric(byte);
    let text = format!("{ch}");
    assert_eq!(is_uric(&text), expected, "is_uric mismatch for ASCII byte 0x{byte:02X}");

    if byte != b'#' {
      let query_uri = format!("pekko://sys/user?{ch}");
      assert_eq!(UriParts::parse(&query_uri).is_some(), expected, "query parse mismatch for ASCII byte 0x{byte:02X}");
    }

    let fragment_uri = format!("pekko://sys/user#{ch}");
    assert_eq!(
      UriParts::parse(&fragment_uri).is_some(),
      expected,
      "fragment parse mismatch for ASCII byte 0x{byte:02X}"
    );
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:174-179, 188-189, 225-232
// `new URI(addr)` accepts `%` in query or fragment only when followed by two ASCII hex digits.
#[test]
fn is_uric_accepts_valid_percent_escapes_and_rejects_malformed_ones() {
  let valid =
    ["%00", "%09", "%0a", "%0f", "%0A", "%0F", "%20", "%2f", "%2F", "%7e", "%7E", "%ff", "%FF", "a%20%3A%2Fb"];
  for case in valid {
    assert!(is_uric(case), "expected valid uric escape {case}");
    assert!(UriParts::parse(&format!("pekko://sys/user?{case}")).is_some());
    assert!(UriParts::parse(&format!("pekko://sys/user#{case}")).is_some());
  }

  let invalid = ["%", "%0", "%a", "%F", "%/0", "%0/", "%:0", "%0:", "%@0", "%G0", "%`0", "%g0", "%%41"];
  for case in invalid {
    assert!(!is_uric(case), "expected invalid uric escape {case}");
    assert!(UriParts::parse(&format!("pekko://sys/user?{case}")).is_none());
    assert!(UriParts::parse(&format!("pekko://sys/user#{case}")).is_none());
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:174-179, 188-189, 225-232
// `new URI(addr)` rejects C1 controls (U+0080..=U+009F) and Unicode space separators, while
// accepting other non-ASCII chars.
#[test]
fn is_uric_classifies_non_ascii_controls_separators_and_other_chars() {
  for code in 0x0080u32..=0x009F {
    let ch = char::from_u32(code).expect("valid C1 scalar");
    let text = format!("{ch}");
    assert!(!is_uric(&text), "C1 control U+{code:04X} must be rejected");
    assert!(UriParts::parse(&format!("pekko://sys/user?{ch}")).is_none());
    assert!(UriParts::parse(&format!("pekko://sys/user#{ch}")).is_none());
  }

  let rejected_separators = [
    '\u{00A0}', '\u{1680}', '\u{2000}', '\u{2001}', '\u{2002}', '\u{2003}', '\u{2004}', '\u{2005}', '\u{2006}',
    '\u{2007}', '\u{2008}', '\u{2009}', '\u{200A}', '\u{2028}', '\u{2029}', '\u{202F}', '\u{205F}', '\u{3000}',
  ];
  for ch in rejected_separators {
    let text = format!("{ch}");
    assert!(!is_uric(&text), "space separator U+{:04X} must be rejected", ch as u32);
    assert!(UriParts::parse(&format!("pekko://sys/user?{ch}")).is_none());
    assert!(UriParts::parse(&format!("pekko://sys/user#{ch}")).is_none());
  }

  let accepted_other = [
    '\u{00A1}',
    '\u{00AD}',
    '\u{00E9}',
    '\u{167F}',
    '\u{1681}',
    '\u{1FFF}',
    '\u{200B}',
    '\u{2027}',
    '\u{202A}',
    '\u{202E}',
    '\u{2030}',
    '\u{205E}',
    '\u{2060}',
    '\u{2FFF}',
    '\u{3001}',
    '\u{4E2D}',
    '\u{1F600}',
  ];
  for ch in accepted_other {
    let text = format!("{ch}");
    assert!(is_uric(&text), "non-ASCII char U+{:04X} must be accepted", ch as u32);
    assert!(UriParts::parse(&format!("pekko://sys/user?{ch}")).is_some());
    assert!(UriParts::parse(&format!("pekko://sys/user#{ch}")).is_some());
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:150-161, 225-229
// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:73-76
// Pekko v2.0.0 actor-tests/src/test/scala/org/apache/pekko/actor/ActorPathSpec.scala:26-39
// `uri.getRawPath` returns `""` when no slash follows authority and preserves slashes and dot
// segments verbatim.
#[test]
fn raw_path_returns_empty_or_hierarchical_path_without_query_or_fragment() {
  let cases = [
    ("pekko://mysys", ""),
    ("pekko://my_sys@host:1234", ""),
    ("pekko://mysys?q=1#1234", ""),
    ("pekko://mysys/", "/"),
    ("pekko://mysys/user", "/user"),
    ("pekko://my_sys@host:1234/some/ref", "/some/ref"),
    ("pekko://mysys/user//foo/", "/user//foo/"),
    ("pekko://mysys/user/a/../b/./c", "/user/a/../b/./c"),
    ("pekko://mysys/user/actor?k=v#42", "/user/actor"),
  ];
  for (uri, expected_path) in cases {
    let parts = UriParts::parse(uri).unwrap_or_else(|| panic!("expected valid URI {uri}"));
    assert_eq!(parts.raw_path(), expected_path, "raw_path mismatch for {uri}");
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:150-161, 225-229
// Pekko v2.0.0 actor-tests/src/test/scala/org/apache/pekko/actor/RelativeActorPathSpec.scala:33-36
// `uri.getRawPath` keeps percent-escapes raw without decoding.
#[test]
fn raw_path_preserves_percent_escapes_without_decoding() {
  let cases = [
    ("pekko://mysys/user/a%20b", "/user/a%20b"),
    ("pekko://mysys/user/a%2Fb", "/user/a%2Fb"),
    ("pekko://mysys/user/%25%3A%23%3F", "/user/%25%3A%23%3F"),
    ("pekko://mysys/user/%61%62%63", "/user/%61%62%63"),
    (
      "pekko://mysys/user/pekko%3A%2F%2FClusterSystem%40127.0.0.1%3A7355",
      "/user/pekko%3A%2F%2FClusterSystem%40127.0.0.1%3A7355",
    ),
    ("pekko://mysys/user/a%20b?k=%20#f%20g", "/user/a%20b"),
  ];
  for (uri, expected_path) in cases {
    let parts = UriParts::parse(uri).unwrap_or_else(|| panic!("expected valid URI {uri}"));
    assert_eq!(parts.raw_path(), expected_path, "raw_path decoded unexpectedly for {uri}");
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:225-232
// Pekko v2.0.0 actor-tests/src/test/scala/org/apache/pekko/actor/ActorPathSpec.scala:51-57
// `uri.getRawPath` accepts RFC 2396 `pchar` and non-control/non-space non-ASCII chars, and rejects
// illegal chars.
#[test]
fn raw_path_accepts_valid_path_chars_and_rejects_invalid_ones() {
  let valid = [
    ("pekko://mysys/user/a:@&=+$,;b", "/user/a:@&=+$,;b"),
    ("pekko://mysys/user/a-_.!~*'()b", "/user/a-_.!~*'()b"),
    ("pekko://mysys/user/caf\u{00E9}", "/user/caf\u{00E9}"),
  ];
  for (uri, expected_path) in valid {
    let parts = UriParts::parse(uri).unwrap_or_else(|| panic!("expected valid URI {uri}"));
    assert_eq!(parts.raw_path(), expected_path);
  }

  let invalid = [
    "pekko://mysys/user/a b",
    "pekko://mysys/user/a[b]",
    "pekko://mysys/user/a<b>",
    "pekko://mysys/user/a{b}",
    "pekko://mysys/user/a|b",
    "pekko://mysys/user/a\\b",
    "pekko://mysys/user/a^b",
    "pekko://mysys/user/a`b",
    "pekko://mysys/user/a\"b",
    "pekko://mysys/user/a\x00b",
    "pekko://mysys/user/a\x7fb",
    "pekko://mysys/user/a\u{0085}b",
    "pekko://mysys/user/a\u{00A0}b",
    "pekko://mysys/user/a\u{3000}b",
    "pekko://mysys/user/a%",
    "pekko://mysys/user/a%2",
    "pekko://mysys/user/a%2G",
  ];
  for uri in invalid {
    assert!(UriParts::parse(uri).is_none(), "expected invalid path URI {uri}");
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:150-161, 225-229
// Pekko v2.0.0 actor-tests/src/test/scala/org/apache/pekko/actor/RelativeActorPathSpec.scala:37-39
// `uri.getRawFragment` returns `None` when absent, `Some("")` for a trailing `#`, and `Some(frag)`
// when present.
#[test]
fn raw_fragment_distinguishes_absent_empty_and_present_fragments() {
  let cases = [
    ("pekko://mysys/user/actor", None),
    ("pekko://mysys/user/actor?x=1", None),
    ("pekko://mysys/user/actor#", Some("")),
    ("pekko://mysys/user/actor?x=1#", Some("")),
    ("pekko://mysys/user/actor#1234", Some("1234")),
    ("pekko://mysys/user/actor#-42", Some("-42")),
    ("pekko://mysys/user/actor?k=v#1234", Some("1234")),
    ("pekko://mysys#1234", Some("1234")),
  ];
  for (uri, expected_fragment) in cases {
    let parts = UriParts::parse(uri).unwrap_or_else(|| panic!("expected valid URI {uri}"));
    assert_eq!(parts.raw_fragment(), expected_fragment, "raw_fragment mismatch for {uri}");
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:150-161, 225-229
// `uri.getRawFragment` preserves percent-escapes, reserved `uric` characters, and `?` after `#`
// without decoding.
#[test]
fn raw_fragment_preserves_percent_escapes_and_uric_characters_without_decoding() {
  let cases = [
    ("pekko://mysys/user/actor#a%20b", Some("a%20b")),
    ("pekko://mysys/user/actor#%25%23%2F%3F", Some("%25%23%2F%3F")),
    ("pekko://mysys/user/actor#%61%42", Some("%61%42")),
    ("pekko://mysys/user/actor#a?b/c;:@&=+$,[1]", Some("a?b/c;:@&=+$,[1]")),
    ("pekko://mysys/user/actor#caf\u{00E9}", Some("caf\u{00E9}")),
    ("pekko://mysys/user/actor#frag?notquery", Some("frag?notquery")),
  ];
  for (uri, expected_fragment) in cases {
    let parts = UriParts::parse(uri).unwrap_or_else(|| panic!("expected valid URI {uri}"));
    assert_eq!(parts.raw_fragment(), expected_fragment, "raw_fragment mismatch for {uri}");
  }
}

// Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/actor/Address.scala:225-232
// `new URI(addr)` rejects fragments containing `#`, spaces, unwise characters, controls, or
// malformed `%` escapes.
#[test]
fn raw_fragment_rejects_non_uric_characters_and_nested_hash() {
  let invalid = [
    "pekko://mysys/user/actor#a#b",
    "pekko://mysys/user/actor#a b",
    "pekko://mysys/user/actor#a{b}",
    "pekko://mysys/user/actor#a|b",
    "pekko://mysys/user/actor#a\\b",
    "pekko://mysys/user/actor#a^b",
    "pekko://mysys/user/actor#a`b",
    "pekko://mysys/user/actor#a\"b",
    "pekko://mysys/user/actor#a<b>",
    "pekko://mysys/user/actor#a\x00b",
    "pekko://mysys/user/actor#a\x7fb",
    "pekko://mysys/user/actor#a\u{0080}b",
    "pekko://mysys/user/actor#a\u{00A0}b",
    "pekko://mysys/user/actor#a\u{3000}b",
    "pekko://mysys/user/actor#a%",
    "pekko://mysys/user/actor#a%2",
    "pekko://mysys/user/actor#a%2G",
    "pekko://mysys/user/actor#a%zz",
  ];
  for uri in invalid {
    assert!(UriParts::parse(uri).is_none(), "expected invalid fragment URI {uri}");
  }
}
