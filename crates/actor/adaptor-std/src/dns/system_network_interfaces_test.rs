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

//! Unit tests for [`SystemNetworkInterfaces`](super::SystemNetworkInterfaces).

#[cfg(unix)]
use core::net::Ipv6Addr;
#[cfg(unix)]
use std::ffi::CStr;
#[cfg(unix)]
use std::net::UdpSocket;

use fraktor_actor_port::dns::NetworkInterfaces;

#[cfg(unix)]
use super::interface_index;
use super::SystemNetworkInterfaces;

/// The name of the loopback interface on Linux, and on macOS and the BSDs.
#[cfg(unix)]
const LOOPBACK: &str = if cfg!(target_os = "linux") { "lo" } else { "lo0" };

#[cfg(unix)]
#[test]
fn the_loopback_interface_has_its_address_and_its_index() {
  if UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_err() {
    // A container may have no IPv6 at all.
    return;
  }
  let index = interface_index(LOOPBACK).expect("every Unix has a loopback interface");
  let addresses = SystemNetworkInterfaces.ipv6_addresses(LOOPBACK);
  assert!(addresses.contains(&(Ipv6Addr::LOCALHOST, index)), "{addresses:?}");
  assert!(addresses.iter().all(|(_, scope_id)| *scope_id == index), "{addresses:?}");
}

#[test]
fn a_name_that_no_interface_has_finds_nothing() {
  for name in ["nosuch-fraktor", "", "lo\0", "LO0", "lo0 ", "+1", "1"] {
    assert_eq!(SystemNetworkInterfaces.ipv6_addresses(name), [], "{name:?}");
  }
}

/// The indexes come from `if_indextoname`, which the implementation does not use.
#[cfg(unix)]
#[test]
fn every_interface_of_the_host_gives_its_own_index_and_no_longer_name_does() {
  let mut names = 0;
  for index in 1..=512 {
    let mut buffer = [0; libc::IF_NAMESIZE];
    // SAFETY: `buffer` has the `IF_NAMESIZE` bytes that the call may write.
    if unsafe { libc::if_indextoname(index, buffer.as_mut_ptr()) }.is_null() {
      continue;
    }
    // SAFETY: the call succeeded, so `buffer` holds a NUL-terminated name.
    let name = unsafe { CStr::from_ptr(buffer.as_ptr()) }.to_str().expect("an interface name in ASCII");
    names += 1;
    let addresses = SystemNetworkInterfaces.ipv6_addresses(name);
    assert!(addresses.iter().all(|(_, scope_id)| *scope_id == index), "{name} {index}: {addresses:?}");
    assert_eq!(SystemNetworkInterfaces.ipv6_addresses(&format!("{name}-x")), [], "{name}");
  }
  assert!(names > 0, "every Unix has a loopback interface");
}
