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

//! Contract tests for `Address` and `AddressFromUriString` derived from Pekko v2.0.0
//! `actor/src/main/scala/org/apache/pekko/actor/Address.scala`.

mod support {
  mod no_catch_host;
}

use core::cmp::Ordering;
use fraktor_actor_kernel::kernel::actor::address::AddressDisplay;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;

// Pekko v2.0.0 Address.scala:39-44, 65-76
// Local addresses have no host/port, hasLocalScope == true, hasGlobalScope == false.
#[test]
fn local_address_has_local_scope_and_absent_host_and_port() {
  let addr = Address::new("pekko", "MySystem");

  assert_eq!(addr.protocol(), "pekko");
  assert_eq!(addr.system(), "MySystem");
  assert_eq!(addr.host(), None);
  assert_eq!(addr.port(), None);
  assert!(addr.has_local_scope());
  assert!(!addr.has_global_scope());
}

// Pekko v2.0.0 Address.scala:39-45, 65-76
// Remote addresses carry host and port, hasGlobalScope == true, hasLocalScope == false.
#[test]
fn remote_address_has_global_scope_and_present_host_and_port() {
  let addr = Address::with_host_port("pekko", "MySystem", "127.0.0.1", 2552);

  assert_eq!(addr.protocol(), "pekko");
  assert_eq!(addr.system(), "MySystem");
  assert_eq!(addr.host(), Some("127.0.0.1"));
  assert_eq!(addr.port(), Some(2552));
  assert!(!addr.has_local_scope());
  assert!(addr.has_global_scope());
}

// Pekko v2.0.0 Address.scala:39-45
// `new Address(protocol, system, null, port)` maps null host to `None`, preserving
// `hasLocalScope == host.isEmpty` and `hasGlobalScope == host.isDefined`.
#[test]
fn null_host_represented_as_none_preserves_local_scope() {
  let addr = Address::with_optional_host_port("pekko", "MySystem", None, Some(2552));

  assert_eq!(addr.host(), None);
  assert_eq!(addr.port(), Some(2552));
  assert!(addr.has_local_scope());
  assert!(!addr.has_global_scope());
  assert_eq!(AddressDisplay::new(&addr).to_string(), "pekko://MySystem:2552");
  assert_eq!(AddressDisplay::new(&addr).host_port(), "MySystem:2552");
}

// Pekko v2.0.0 Address.scala:82-102
// Canonical `toString` is `protocol://system[@host][:port]` and `hostPort` strips `protocol://`.
#[test]
fn canonical_to_string_and_host_port_for_local_and_remote() {
  let local = Address::new("pekko", "sys");
  assert_eq!(AddressDisplay::new(&local).to_string(), "pekko://sys");
  assert_eq!(AddressDisplay::new(&local).host_port(), "sys");

  let remote = Address::with_host_port("pekko", "sys", "example.com", 25520);
  assert_eq!(AddressDisplay::new(&remote).to_string(), "pekko://sys@example.com:25520");
  assert_eq!(AddressDisplay::new(&remote).host_port(), "sys@example.com:25520");
}

// Pekko v2.0.0 Address.scala:110-116, 123
// `InvalidHostRegex = "_[^.]*$"` rejects underscores with no following dot and allows them before a dot.
#[test]
fn invalid_host_character_detection_matches_pekko_regex() {
  let local = Address::new("pekko", "sys");
  assert!(!local.has_invalid_host_characters());
  local.check_host_characters();

  let valid = Address::with_host_port("pekko", "sys", "my-host.example.com", 2552);
  assert!(!valid.has_invalid_host_characters());
  valid.check_host_characters();

  let underscore_before_dot = Address::with_host_port("pekko", "sys", "my_host.example.com", 2552);
  assert!(!underscore_before_dot.has_invalid_host_characters());
  underscore_before_dot.check_host_characters();

  let trailing_dot = Address::with_host_port("pekko", "sys", "my_host.", 2552);
  assert!(!trailing_dot.has_invalid_host_characters());
  trailing_dot.check_host_characters();

  let invalid_single = Address::with_host_port("pekko", "sys", "my_host", 2552);
  assert!(invalid_single.has_invalid_host_characters());
  assert!(std::panic::catch_unwind(|| invalid_single.check_host_characters()).is_err());

  let invalid_last_label = Address::with_host_port("pekko", "sys", "example.my_host", 2552);
  assert!(invalid_last_label.has_invalid_host_characters());
  assert!(std::panic::catch_unwind(|| invalid_last_label.check_host_characters()).is_err());
}

// Pekko v2.0.0 Address.scala:136-146
// `addressOrdering` sorts by protocol, system, host, then port; equal addresses compare Equal.
#[test]
fn ordering_sorts_by_protocol_system_host_and_port() {
  let a1 = Address::new("akka", "a");
  let a2 = Address::new("pekko", "a");
  let a3 = Address::with_host_port("pekko", "a", "host1", 1000);
  let a4 = Address::with_host_port("pekko", "a", "host1", 2000);
  let a5 = Address::with_host_port("pekko", "a", "host2", 1000);
  let a6 = Address::new("pekko", "b");

  let mut list = vec![a6.clone(), a4.clone(), a2.clone(), a5.clone(), a1.clone(), a3.clone()];
  list.sort();

  assert_eq!(list, vec![a1, a2, a3.clone(), a4, a5, a6]);
  assert_eq!(a3.cmp(&a3), Ordering::Equal);
}

// Pekko v2.0.0 Address.scala:186-216
// `AddressFromURIString` parses local and remote URIs (ignoring trailing path) and round-trips `toString`.
#[test]
fn address_from_uri_string_parses_local_remote_and_with_path() {
  let local = AddressFromUriString::apply("pekko://sys");
  assert_eq!(local, Address::new("pekko", "sys"));
  assert_eq!(AddressFromUriString::apply(&AddressDisplay::new(&local).to_string()), local);

  let remote = AddressFromUriString::apply("pekko://sys@127.0.0.1:2552");
  assert_eq!(remote, Address::with_host_port("pekko", "sys", "127.0.0.1", 2552));
  assert_eq!(AddressFromUriString::apply(&AddressDisplay::new(&remote).to_string()), remote);

  let with_path = AddressFromUriString::try_apply("pekko://sys@host:2552/user/foo#123");
  assert_eq!(with_path, Some(Address::with_host_port("pekko", "sys", "host", 2552)));
}

#[test]
fn address_from_uri_string_preserves_a_dns_root_dot() {
  assert_eq!(
    AddressFromUriString::try_apply("pekko://sys@host.example.:2552"),
    Some(Address::with_host_port("pekko", "sys", "host.example.", 2552))
  );
  assert_eq!(AddressFromUriString::try_apply("pekko://sys."), Some(Address::new("pekko", "sys.")));
}

#[test]
fn address_from_uri_string_decodes_percent_escaped_user_info() {
  assert_eq!(
    AddressFromUriString::try_apply("pekko://my%5Fsys@host:2552"),
    Some(Address::with_host_port("pekko", "my_sys", "host", 2552))
  );
}

#[test]
fn address_from_uri_string_decodes_user_info_once_with_java_utf8_replacement() {
  for (uri, system) in [
    ("pekko://my%5fsys@host:2552", "my_sys"),
    ("pekko://my%255Fsys@host:2552", "my%5Fsys"),
    ("pekko://caf%C3%A9@host:2552", "café"),
    ("pekko://café@host:2552", "café"),
    ("pekko://sys+id%2B@host:2552", "sys+id+"),
    ("pekko://sys%ED%A0%80@host:2552", "sys\u{fffd}"),
  ] {
    assert_eq!(
      AddressFromUriString::try_apply(uri),
      Some(Address::with_host_port("pekko", system, "host", 2552)),
      "{uri}"
    );
  }
}

#[test]
fn address_from_uri_string_rejects_malformed_root_dots_and_user_info_escapes() {
  for uri in [
    "pekko://sys@.:2552",
    "pekko://sys@host..:2552",
    "pekko://sys@host..example.:2552",
    "pekko://sys@in_valid.:2552",
    "pekko://sys@host.3com.:2552",
    "pekko://sys@127.0.0.1.:2552",
    "pekko://my%5@host:2552",
    "pekko://my%ZZ@host:2552",
    "pekko://sys%5F",
  ] {
    assert_eq!(AddressFromUriString::try_apply(uri), None, "{uri}");
  }
}

// Pekko v2.0.0 Address.scala:191-203
// Null URI (None), missing scheme, local URI with port, remote URI without port, and empty string return None.
#[test]
fn address_from_uri_string_rejects_null_and_malformed_uris() {
  assert_eq!(AddressFromUriString::try_apply_optional(None), None);
  assert_eq!(AddressFromUriString::try_apply(""), None);
  assert_eq!(AddressFromUriString::try_apply("sys@host:2552"), None);
  assert_eq!(AddressFromUriString::try_apply("pekko://sys:2552"), None);
  assert_eq!(AddressFromUriString::try_apply("pekko://sys@host"), None);
  assert_eq!(AddressFromUriString::try_apply("pekko://sys@in_valid:2552"), None);
}

// Pekko v2.0.0 Address.scala:208-211
// `AddressFromURIString.apply` throws MalformedURLException (panics in Rust) on invalid URIs.
#[test]
#[should_panic(expected = "Malformed URL")]
fn address_from_uri_string_apply_panics_on_malformed_uri() {
  let _ = AddressFromUriString::apply("pekko://sys@host");
}

// Pekko v2.0.0 Address.scala:186-203 (java.net.URI accepts IPv6 literal hosts)
#[test]
fn address_from_uri_string_parses_ipv6_literal_host() {
  let ipv6 = AddressFromUriString::try_apply("pekko://sys@[::1]:2552");
  assert_eq!(ipv6, Some(Address::with_host_port("pekko", "sys", "[::1]", 2552)));
}

// Pekko v2.0.0 Address.scala:197-198: `java.net.URI` rejects a malformed IPv6
// reference, and a host without a port names no address.
#[test]
fn address_from_uri_string_rejects_malformed_or_port_less_ipv6_hosts() {
  assert_eq!(AddressFromUriString::try_apply("pekko://sys@[::1"), None);
  assert_eq!(AddressFromUriString::try_apply("pekko://sys@[::1]"), None);
  assert_eq!(AddressFromUriString::try_apply("pekko://sys@[1::2::3]:2552"), None);
}

#[test]
fn actor_path_from_string_parses_a_root_dot_and_escaped_user_info() {
  let remote = "pekko://my%5Fsys@host.example.:2552/user/a";
  let path = ActorPath::from_string(remote).expect("a remote path with a DNS root dot and escaped user info");
  assert_eq!(path.root().address(), &Address::with_host_port("pekko", "my_sys", "host.example.", 2552));
  assert_eq!(path.elements(), vec![String::from("user"), String::from("a")]);
}

// Pekko v2.0.0 ActorPath.scala:73-76 and Address.scala:222-233
// (`ActorPath.fromString` parses through `java.net.URI` and `AddressFromURIString`).
#[test]
fn actor_path_from_string_parses_a_remote_path_with_an_ipv6_host() {
  let remote = "pekko://sys@[::1]:2552/user/a";
  let path = ActorPath::from_string(remote).expect("an IPv6 remote path");
  assert_eq!(path.root().address(), &Address::with_host_port("pekko", "sys", "[::1]", 2552));
  assert_eq!(path.elements(), vec![String::from("user"), String::from("a")]);
  assert_eq!(path.to_string(), remote);
}
