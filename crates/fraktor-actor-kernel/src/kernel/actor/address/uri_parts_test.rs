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

use super::RelativeUriParts;
use super::UriParts;
use fraktor_actor_kernel_domain::actor::Address;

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
