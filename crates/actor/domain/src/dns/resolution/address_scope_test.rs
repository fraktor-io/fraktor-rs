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

//! Unit tests for [`AddressScope`](super::AddressScope).

use core::net::Ipv6Addr;

use super::AddressScope;

fn scope(text: &str) -> AddressScope {
  AddressScope::of(text.parse::<Ipv6Addr>().expect("an IPv6 address").octets())
}

#[test]
fn the_first_ten_bits_give_the_scope() {
  for (text, expected) in [
    ("fe7f:ffff::1", AddressScope::Other),
    ("fe80::1", AddressScope::LinkLocal),
    ("febf:ffff::1", AddressScope::LinkLocal),
    ("fec0::1", AddressScope::SiteLocal),
    ("feff:ffff::1", AddressScope::SiteLocal),
    ("ff00::1", AddressScope::Other),
    ("ff02::1", AddressScope::Other),
    ("fd80::1", AddressScope::Other),
    ("::1", AddressScope::Other),
    ("2001:db8::1", AddressScope::Other),
  ] {
    assert_eq!(scope(text), expected, "{text}");
  }
}

#[test]
fn a_local_address_needs_an_address_of_its_own_scope() {
  let scopes = [AddressScope::LinkLocal, AddressScope::SiteLocal, AddressScope::Other];
  for of_interface in scopes {
    assert!(AddressScope::Other.takes_scope_id_of(of_interface), "{of_interface:?}");
    for local in [AddressScope::LinkLocal, AddressScope::SiteLocal] {
      assert_eq!(local.takes_scope_id_of(of_interface), local == of_interface, "{local:?} {of_interface:?}");
    }
  }
}
