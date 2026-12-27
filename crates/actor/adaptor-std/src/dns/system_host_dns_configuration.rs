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

use alloc::{string::String, vec::Vec};
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
#[cfg(unix)]
use std::ffi::CString;
use std::{fs, path::PathBuf};

use fraktor_actor_port::dns::{
  resolv_conf::{ResolvConf, ResolvConfParser},
  HostDnsConfiguration,
};

use super::{windows_adapter::WindowsAdapter, windows_ip_helper, UnsupportedHostDnsPlatformError};

#[cfg(test)]
#[path = "system_host_dns_configuration_test.rs"]
mod tests;

const DEFAULT_DNS_PORT: u16 = 53;
const DEFAULT_RESOLV_CONF_PATH: &str = "/etc/resolv.conf";

/// Reads host DNS configuration from `/etc/resolv.conf` on Unix/non-Windows
/// or via the Win32 IP Helper API on Windows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemHostDnsConfiguration {
  resolv_conf_path: PathBuf,
}

impl SystemHostDnsConfiguration {
  /// Creates a configuration reader for the current host platform.
  ///
  /// Returns `Ok(Self)` on Unix (reading `/etc/resolv.conf`) and Windows (reading via IP Helper).
  ///
  /// # Errors
  ///
  /// Never returns [`UnsupportedHostDnsPlatformError`] at present, because no
  /// platform is rejected. A missing or unreadable `/etc/resolv.conf` is not an
  /// error here; the lookups return `None` instead.
  pub fn new() -> Result<Self, UnsupportedHostDnsPlatformError> {
    Ok(Self::from_resolv_conf_path(PathBuf::from(DEFAULT_RESOLV_CONF_PATH)))
  }

  fn from_resolv_conf_path(resolv_conf_path: PathBuf) -> Self {
    Self { resolv_conf_path }
  }

  fn read_resolv_conf_lossy(&self) -> Option<String> {
    let bytes = fs::read(&self.resolv_conf_path).ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
  }

  fn read_resolv_conf_utf8(&self) -> Option<String> {
    fs::read_to_string(&self.resolv_conf_path).ok()
  }
}

impl HostDnsConfiguration for SystemHostDnsConfiguration {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    if cfg!(windows) {
      let adapters = windows_ip_helper::read_adapters()?;
      WindowsAdapter::name_servers(&adapters)
    } else {
      let contents = self.read_resolv_conf_lossy()?;
      let servers: Vec<SocketAddr> = split_lines(&contents).filter_map(parse_nameserver_line).collect();
      if servers.is_empty() {
        None
      } else {
        Some(servers)
      }
    }
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    if cfg!(windows) {
      None
    } else {
      let contents = self.read_resolv_conf_utf8()?;
      ResolvConfParser::parse_lines(split_lines(&contents)).ok()
    }
  }
}

fn split_lines(contents: &str) -> impl Iterator<Item = &str> {
  contents.split('\n').flat_map(|line| line.strip_suffix('\r').unwrap_or(line).split('\r'))
}

fn parse_nameserver_line(line: &str) -> Option<SocketAddr> {
  let trimmed = line.trim_start();
  if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
    return None;
  }
  let mut tokens = trimmed.split_whitespace();
  if tokens.next()? != "nameserver" {
    return None;
  }
  let address_token = tokens.next()?;
  if address_token.starts_with('#') || address_token.starts_with(';') {
    return None;
  }
  parse_name_server(address_token)
}

fn parse_name_server(token: &str) -> Option<SocketAddr> {
  if let Some(rest) = token.strip_prefix('[') {
    let (host, after_bracket) = rest.split_once(']')?;
    let port = if after_bracket.is_empty() {
      DEFAULT_DNS_PORT
    } else {
      let port_str = after_bracket.strip_prefix(':')?;
      port_str.parse::<u16>().ok()?
    };
    let (ip, scope_id) = parse_ipv6_with_optional_zone(host)?;
    return Some(build_ipv6_socket_addr(ip, port, scope_id));
  }

  if let Ok(addr) = token.parse::<SocketAddrV4>() {
    return Some(SocketAddr::V4(addr));
  }

  if let Ok(ip) = token.parse::<Ipv4Addr>() {
    return Some(SocketAddr::V4(SocketAddrV4::new(ip, DEFAULT_DNS_PORT)));
  }

  if let Some((ip, scope_id)) = parse_ipv6_with_optional_zone(token) {
    return Some(build_ipv6_socket_addr(ip, DEFAULT_DNS_PORT, scope_id));
  }

  None
}

fn build_ipv6_socket_addr(ip: Ipv6Addr, port: u16, scope_id: u32) -> SocketAddr {
  if scope_id == 0 {
    if let IpAddr::V4(ipv4) = IpAddr::V6(ip).to_canonical() {
      return SocketAddr::V4(SocketAddrV4::new(ipv4, port));
    }
  }
  SocketAddr::V6(SocketAddrV6::new(ip, port, 0, scope_id))
}

fn parse_ipv6_with_optional_zone(host: &str) -> Option<(Ipv6Addr, u32)> {
  let (addr_part, scope_id) = match host.split_once('%') {
    | Some((addr, zone)) => (addr, resolve_zone_id(zone)?),
    | None => (host, 0),
  };
  let ip = addr_part.parse::<Ipv6Addr>().ok()?;
  Some((ip, scope_id))
}

fn resolve_zone_id(zone: &str) -> Option<u32> {
  if zone.is_empty() {
    return None;
  }
  if zone.bytes().all(|byte| byte.is_ascii_digit()) {
    return zone.parse::<u32>().ok();
  }
  resolve_interface_index(zone)
}

#[cfg(unix)]
fn resolve_interface_index(zone: &str) -> Option<u32> {
  let c_zone = CString::new(zone).ok()?;
  // SAFETY: `c_zone` is a valid NUL-terminated C string for the duration of the call.
  let index = unsafe { libc::if_nametoindex(c_zone.as_ptr()) };
  if index == 0 {
    None
  } else {
    Some(index)
  }
}

#[cfg(not(unix))]
fn resolve_interface_index(_zone: &str) -> Option<u32> {
  None
}
