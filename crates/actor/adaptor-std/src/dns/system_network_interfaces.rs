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

//! The network interfaces that the operating system lists.

use alloc::vec::Vec;
use core::net::Ipv6Addr;
#[cfg(unix)]
use core::ptr;
#[cfg(unix)]
use std::ffi::CStr;
#[cfg(any(unix, windows))]
use std::ffi::CString;

use fraktor_actor_port::dns::NetworkInterfaces;
#[cfg(windows)]
use windows_sys::Win32::NetworkManagement::IpHelper::if_nametoindex;

#[cfg(windows)]
use super::windows_ip_helper;

#[cfg(test)]
#[path = "system_network_interfaces_test.rs"]
mod tests;

/// Asks the operating system for its network interfaces at every call.
///
/// The scope id of each address is the index of its interface. On a platform that is neither Unix nor Windows
/// no interface is found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SystemNetworkInterfaces;

impl NetworkInterfaces for SystemNetworkInterfaces {
  fn ipv6_addresses(&self, name: &str) -> Vec<(Ipv6Addr, u32)> {
    let Some(index) = interface_index(name) else {
      return Vec::new();
    };
    addresses_of(name, index).into_iter().map(|address| (address, index)).collect()
  }
}

/// Returns the index of the interface called `name`, also of one without an address.
#[cfg(any(unix, windows))]
pub(super) fn interface_index(name: &str) -> Option<u32> {
  let name = CString::new(name).ok()?;
  #[cfg(unix)]
  // SAFETY: `name` is a NUL-terminated string that lives until the call returns.
  let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
  #[cfg(windows)]
  // SAFETY: `name` is a NUL-terminated string that lives until the call returns.
  let index = unsafe { if_nametoindex(name.as_ptr().cast()) };
  (index != 0).then_some(index)
}

#[cfg(not(any(unix, windows)))]
pub(super) fn interface_index(_name: &str) -> Option<u32> {
  None
}

#[cfg(unix)]
fn addresses_of(name: &str, _index: u32) -> Vec<Ipv6Addr> {
  let mut first: *mut libc::ifaddrs = ptr::null_mut();
  // SAFETY: `first` is a valid place for the head of the list.
  if unsafe { libc::getifaddrs(&mut first) } != 0 {
    return Vec::new();
  }
  // SAFETY: `getifaddrs` succeeded, so `first` is the head of a list that lives until `freeifaddrs`.
  let found = unsafe { ipv6_addresses_in(first, name) };
  // SAFETY: `first` comes from `getifaddrs`, is freed once, and `found` holds copies.
  unsafe { libc::freeifaddrs(first) };
  found
}

/// Copies the IPv6 addresses of the interface called `name` out of a list of `getifaddrs`.
///
/// # Safety
///
/// `first` is null or the head of a valid list.
#[cfg(unix)]
unsafe fn ipv6_addresses_in(first: *const libc::ifaddrs, name: &str) -> Vec<Ipv6Addr> {
  let mut found = Vec::new();
  let mut current = first;
  while !current.is_null() {
    // SAFETY: the caller promises that every entry of the list is valid.
    let entry = unsafe { &*current };
    // SAFETY: the name of an entry is a NUL-terminated string.
    let is_named = unsafe { CStr::from_ptr(entry.ifa_name) }.to_bytes() == name.as_bytes();
    // SAFETY: the address of an entry is null or has the layout that its family tells.
    if is_named && !entry.ifa_addr.is_null() && i32::from(unsafe { (*entry.ifa_addr).sa_family }) == libc::AF_INET6 {
      // SAFETY: the family is `AF_INET6`, so this is a `sockaddr_in6`, read without relying on its alignment.
      let address = unsafe { ptr::read_unaligned(entry.ifa_addr.cast::<libc::sockaddr_in6>()) };
      found.push(Ipv6Addr::from(address.sin6_addr.s6_addr));
    }
    current = entry.ifa_next;
  }
  found
}

#[cfg(windows)]
fn addresses_of(_name: &str, index: u32) -> Vec<Ipv6Addr> {
  windows_ip_helper::read_ipv6_addresses(index).unwrap_or_default()
}

#[cfg(not(any(unix, windows)))]
fn addresses_of(_name: &str, _index: u32) -> Vec<Ipv6Addr> {
  Vec::new()
}
