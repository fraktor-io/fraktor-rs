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
#[cfg(unix)]
use core::mem::MaybeUninit;
use core::net::Ipv6Addr;
#[cfg(unix)]
use core::ptr::NonNull;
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
  let mut first = MaybeUninit::<*mut libc::ifaddrs>::uninit();
  // SAFETY: `first` is a valid place for the head of the list.
  if unsafe { libc::getifaddrs(first.as_mut_ptr()) } != 0 {
    return Vec::new();
  }
  // SAFETY: `getifaddrs` succeeded, so it wrote the head of the list.
  let first = unsafe { first.assume_init() };
  // SAFETY: `first` is null or the head of a list that lives until `freeifaddrs`.
  let found = unsafe { ipv6_addresses_in(first, name) };
  if !first.is_null() {
    // SAFETY: `first` comes from `getifaddrs`, is freed once, and `found` holds copies.
    unsafe { libc::freeifaddrs(first) };
  }
  found
}

/// Copies the IPv6 addresses of the interface called `name` out of a list of `getifaddrs`.
///
/// An entry without a name or an address is skipped.
///
/// # Safety
///
/// `first` is null or the head of a valid list.
#[cfg(unix)]
unsafe fn ipv6_addresses_in(first: *const libc::ifaddrs, name: &str) -> Vec<Ipv6Addr> {
  let mut found = Vec::new();
  let mut current = first.cast_mut();
  while let Some(entry) = NonNull::new(current) {
    // SAFETY: the caller promises that every entry of the list is valid.
    let entry = unsafe { entry.as_ref() };
    // SAFETY: the caller promises that the name of a valid entry is null or a NUL-terminated string.
    if unsafe { is_named(entry, name) } {
      // SAFETY: the caller promises that the address of a valid entry is null or a socket address.
      found.extend(unsafe { ipv6_address(entry) });
    }
    current = entry.ifa_next;
  }
  found
}

/// # Safety
///
/// The name of `entry` is null or a NUL-terminated string.
#[cfg(unix)]
unsafe fn is_named(entry: &libc::ifaddrs, name: &str) -> bool {
  // SAFETY: the name is not null, so the caller promises a NUL-terminated string.
  !entry.ifa_name.is_null() && unsafe { CStr::from_ptr(entry.ifa_name) }.to_bytes() == name.as_bytes()
}

/// # Safety
///
/// The address of `entry` is null or has the layout that its family tells.
#[cfg(unix)]
unsafe fn ipv6_address(entry: &libc::ifaddrs) -> Option<Ipv6Addr> {
  let address = NonNull::new(entry.ifa_addr)?;
  // SAFETY: the address is not null, so the caller promises a socket address.
  let family = unsafe { address.as_ref() }.sa_family;
  if i32::from(family) != libc::AF_INET6 {
    return None;
  }
  // SAFETY: the family is `AF_INET6`, so this is a `sockaddr_in6`, read without relying on its alignment.
  let address = unsafe { address.cast::<libc::sockaddr_in6>().read_unaligned() };
  Some(Ipv6Addr::from(address.sin6_addr.s6_addr))
}

#[cfg(windows)]
fn addresses_of(_name: &str, index: u32) -> Vec<Ipv6Addr> {
  windows_ip_helper::read_ipv6_addresses(index).unwrap_or_default()
}

#[cfg(not(any(unix, windows)))]
fn addresses_of(_name: &str, _index: u32) -> Vec<Ipv6Addr> {
  Vec::new()
}
