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

#[cfg(not(windows))]
use alloc::vec;
use alloc::vec::Vec;
#[cfg(windows)]
use core::{
  mem::{size_of, MaybeUninit},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
  ptr::{self, NonNull},
};

#[cfg(windows)]
use windows_sys::Win32::{
  Foundation::{ERROR_BUFFER_OVERFLOW, ERROR_NO_DATA, ERROR_SUCCESS},
  NetworkManagement::{
    IpHelper::{
      GetAdaptersAddresses, GAA_FLAG_SKIP_ANYCAST, GAA_FLAG_SKIP_DNS_SERVER, GAA_FLAG_SKIP_FRIENDLY_NAME,
      GAA_FLAG_SKIP_MULTICAST, GAA_FLAG_SKIP_UNICAST, IP_ADAPTER_ADDRESSES_LH, IP_ADAPTER_UNICAST_ADDRESS_LH,
    },
    Ndis::IfOperStatusUp,
  },
  Networking::WinSock::{AF_INET, AF_INET6, AF_UNSPEC, SOCKADDR, SOCKADDR_IN, SOCKADDR_IN6},
};

use super::windows_adapter::WindowsAdapter;

#[cfg(all(test, windows))]
#[path = "windows_ip_helper_test.rs"]
mod tests;

#[cfg(windows)]
const INITIAL_BUFFER_BYTES: usize = 16 * 1024;
#[cfg(windows)]
const MAX_ATTEMPTS: usize = 5;

#[cfg(not(windows))]
#[expect(clippy::unnecessary_wraps, reason = "matches Windows read_adapters signature")]
pub(super) fn read_adapters() -> Option<Vec<WindowsAdapter>> {
  Some(vec![WindowsAdapter::new(false, Vec::new())])
}

#[cfg(windows)]
pub(super) fn read_adapters() -> Option<Vec<WindowsAdapter>> {
  let flags = GAA_FLAG_SKIP_UNICAST | GAA_FLAG_SKIP_ANYCAST | GAA_FLAG_SKIP_MULTICAST | GAA_FLAG_SKIP_FRIENDLY_NAME;
  // SAFETY: `read_list` passes the head of a valid list.
  read_list(AF_UNSPEC, flags, |first| unsafe { adapters(first) })
}

/// Reads the IPv6 addresses of the interface with this index. Returns `None` when Windows gives no list.
#[cfg(windows)]
pub(super) fn read_ipv6_addresses(index: u32) -> Option<Vec<Ipv6Addr>> {
  let flags = GAA_FLAG_SKIP_ANYCAST | GAA_FLAG_SKIP_MULTICAST | GAA_FLAG_SKIP_DNS_SERVER | GAA_FLAG_SKIP_FRIENDLY_NAME;
  // SAFETY: `read_list` passes the head of a valid list.
  read_list(AF_INET6, flags, |first| unsafe { ipv6_addresses(first, index) })
}

/// Gives `read` the list of `GetAdaptersAddresses`, which lives until `read` returns.
#[cfg(windows)]
fn read_list<T>(family: u16, flags: u32, read: impl Fn(*const IP_ADAPTER_ADDRESSES_LH) -> Vec<T>) -> Option<Vec<T>> {
  let elem_size = size_of::<IP_ADAPTER_ADDRESSES_LH>();
  let mut requested_bytes = INITIAL_BUFFER_BYTES;

  for _ in 0..MAX_ATTEMPTS {
    let elem_count = requested_bytes.div_ceil(elem_size).max(1);
    let byte_len = elem_count.checked_mul(elem_size)?;
    let mut out_buf_len = u32::try_from(byte_len).ok()?;

    let mut buffer: Vec<MaybeUninit<IP_ADAPTER_ADDRESSES_LH>> = Vec::with_capacity(elem_count);
    buffer.resize_with(elem_count, MaybeUninit::uninit);

    // SAFETY: `buffer` is aligned for `IP_ADAPTER_ADDRESSES_LH` and has `out_buf_len` writable bytes.
    let status = unsafe {
      GetAdaptersAddresses(
        u32::from(family),
        flags,
        ptr::null(),
        buffer.as_mut_ptr().cast::<IP_ADAPTER_ADDRESSES_LH>(),
        &mut out_buf_len,
      )
    };

    match status {
      | ERROR_SUCCESS => {
        if out_buf_len == 0 {
          return Some(Vec::new());
        }
        // `GetAdaptersAddresses` succeeded and populated a valid linked list inside `buffer`.
        return Some(read(buffer.as_ptr().cast::<IP_ADAPTER_ADDRESSES_LH>()));
      },
      | ERROR_NO_DATA => return Some(Vec::new()),
      | ERROR_BUFFER_OVERFLOW => {
        if out_buf_len == 0 {
          return None;
        }
        requested_bytes = out_buf_len as usize;
      },
      | _ => return None,
    }
  }

  None
}

#[cfg(windows)]
unsafe fn adapters(first: *const IP_ADAPTER_ADDRESSES_LH) -> Vec<WindowsAdapter> {
  let mut result = Vec::new();
  let mut current = first;

  while !current.is_null() {
    // SAFETY: Caller guarantees `first` and every non-null `Next` pointer reference valid
    // `IP_ADAPTER_ADDRESSES_LH` structures for the duration of this traversal.
    let adapter = unsafe { &*current };
    let up = adapter.OperStatus == IfOperStatusUp;
    let mut dns_servers = Vec::new();
    let mut dns_entry = adapter.FirstDnsServerAddress.cast_const();

    while !dns_entry.is_null() {
      // SAFETY: Caller guarantees every non-null DNS server entry pointer references a valid
      // `IP_ADAPTER_DNS_SERVER_ADDRESS_XP` structure.
      let entry = unsafe { &*dns_entry };
      if !entry.Address.lpSockaddr.is_null() && entry.Address.iSockaddrLength > 0 {
        if let Ok(length) = usize::try_from(entry.Address.iSockaddrLength) {
          // SAFETY: `lpSockaddr` is non-null and valid for `length` bytes as reported by Win32.
          if let Some(addr) = unsafe { socket_address(entry.Address.lpSockaddr.cast_const(), length) } {
            dns_servers.push(addr);
          }
        }
      }
      dns_entry = entry.Next.cast_const();
    }

    result.push(WindowsAdapter::new(up, dns_servers));
    current = adapter.Next.cast_const();
  }

  result
}

#[cfg(windows)]
unsafe fn ipv6_addresses(first: *const IP_ADAPTER_ADDRESSES_LH, index: u32) -> Vec<Ipv6Addr> {
  let mut result = Vec::new();
  let mut current = first.cast_mut();

  while let Some(adapter) = NonNull::new(current) {
    // SAFETY: Caller guarantees `first` and every non-null `Next` pointer reference valid
    // `IP_ADAPTER_ADDRESSES_LH` structures for the duration of this traversal.
    let adapter = unsafe { adapter.as_ref() };
    if adapter.Ipv6IfIndex == index {
      // SAFETY: Caller guarantees that the unicast list of every adapter is valid.
      result.extend(unsafe { unicast_ipv6_addresses(adapter.FirstUnicastAddress) });
    }
    current = adapter.Next;
  }

  result
}

#[cfg(windows)]
unsafe fn unicast_ipv6_addresses(first: *mut IP_ADAPTER_UNICAST_ADDRESS_LH) -> Vec<Ipv6Addr> {
  let mut result = Vec::new();
  let mut current = first;

  while let Some(unicast) = NonNull::new(current) {
    // SAFETY: Caller guarantees every non-null unicast entry pointer references a valid
    // `IP_ADAPTER_UNICAST_ADDRESS_LH` structure.
    let unicast = unsafe { unicast.as_ref() };
    let length = usize::try_from(unicast.Address.iSockaddrLength).unwrap_or(0);
    // SAFETY: `lpSockaddr` is null or valid for `length` bytes as reported by Win32.
    if let Some(SocketAddr::V6(address)) = unsafe { socket_address(unicast.Address.lpSockaddr.cast_const(), length) } {
      result.push(*address.ip());
    }
    current = unicast.Next;
  }

  result
}

#[cfg(windows)]
unsafe fn socket_address(sockaddr: *const SOCKADDR, length: usize) -> Option<SocketAddr> {
  if sockaddr.is_null() || length < size_of::<SOCKADDR>() {
    return None;
  }

  // SAFETY: `sockaddr` is non-null and `length >= size_of::<SOCKADDR>()`.
  let family = unsafe { ptr::read_unaligned(sockaddr).sa_family };

  if family == AF_INET {
    if length < size_of::<SOCKADDR_IN>() {
      return None;
    }
    // SAFETY: `length >= size_of::<SOCKADDR_IN>()` and `family == AF_INET`.
    let addr_in = unsafe { ptr::read_unaligned(sockaddr.cast::<SOCKADDR_IN>()) };
    // SAFETY: `S_addr` is a plain `u32` field of the `IN_ADDR_0` union.
    let raw_addr = unsafe { addr_in.sin_addr.S_un.S_addr };
    let ip = Ipv4Addr::from(raw_addr.to_ne_bytes());
    let port = u16::from_be(addr_in.sin_port);
    return Some(SocketAddr::V4(SocketAddrV4::new(ip, port)));
  }

  if family == AF_INET6 {
    if length < size_of::<SOCKADDR_IN6>() {
      return None;
    }
    // SAFETY: `length >= size_of::<SOCKADDR_IN6>()` and `family == AF_INET6`.
    let addr_in6 = unsafe { ptr::read_unaligned(sockaddr.cast::<SOCKADDR_IN6>()) };
    // SAFETY: `Byte` is a `[u8; 16]` field of the `IN6_ADDR_0` union.
    let raw_bytes = unsafe { addr_in6.sin6_addr.u.Byte };
    let ip = Ipv6Addr::from(raw_bytes);
    let port = u16::from_be(addr_in6.sin6_port);
    let flowinfo = u32::from_be(addr_in6.sin6_flowinfo);
    // SAFETY: `sin6_scope_id` is a plain `u32` field of the `SOCKADDR_IN6_0` union.
    let scope_id = unsafe { addr_in6.Anonymous.sin6_scope_id };
    return Some(SocketAddr::V6(SocketAddrV6::new(ip, port, flowinfo, scope_id)));
  }

  None
}
