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

#[cfg(not(windows))]
use alloc::vec;
#[cfg(not(windows))]
use core::{
  hash::{BuildHasher, Hash, Hasher},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
  sync::atomic::{AtomicU64, Ordering},
};
#[cfg(unix)]
use std::ffi::CString;
#[cfg(not(windows))]
use std::{
  collections::hash_map::RandomState,
  env,
  fs::{self, DirBuilder, OpenOptions},
  io::{self, Write},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(not(windows))]
use fraktor_actor_port::dns::resolv_conf::ResolvConf;
use fraktor_actor_port::dns::HostDnsConfiguration;

use super::SystemHostDnsConfiguration;

#[cfg(not(windows))]
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[cfg(not(windows))]
struct TempDir {
  path: PathBuf,
}

#[cfg(not(windows))]
impl TempDir {
  fn new(label: &str) -> Self {
    let base = env::temp_dir();
    let pid = process::id();
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    {
      use std::os::unix::fs::DirBuilderExt;
      builder.mode(0o700);
    }

    for _ in 0..64 {
      let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
      let mut hasher = RandomState::new().build_hasher();
      pid.hash(&mut hasher);
      seq.hash(&mut hasher);
      if let Ok(duration) = SystemTime::now().duration_since(UNIX_EPOCH) {
        duration.as_nanos().hash(&mut hasher);
      }
      let token = hasher.finish();
      let candidate = base.join(format!("fraktor-host-dns-{label}-{pid}-{seq}-{token:016x}"));
      match builder.create(&candidate) {
        | Ok(()) => return Self { path: candidate },
        | Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
        | Err(err) => panic!("failed to create temp dir {}: {err}", candidate.display()),
      }
    }

    panic!("failed to allocate unique temp dir for {label}");
  }

  fn path(&self) -> &Path {
    &self.path
  }

  fn create_file(&self, name: &str, bytes: &[u8]) -> PathBuf {
    let path = self.path.join(name);
    let mut file =
      OpenOptions::new().write(true).create_new(true).open(&path).expect("create exclusive temp resolv.conf");
    file.write_all(bytes).expect("write temp resolv.conf");
    path
  }
}

#[cfg(not(windows))]
impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

#[test]
fn new_succeeds_on_current_platform() {
  assert!(SystemHostDnsConfiguration::new().is_ok());
}

#[cfg(windows)]
#[test]
fn resolv_conf_returns_none_on_windows() {
  let config = SystemHostDnsConfiguration::new().expect("windows config");
  assert_eq!(config.resolv_conf(), None);
}

#[cfg(not(windows))]
#[test]
fn parses_ipv4_ipv6_ports_brackets_and_numeric_zone_ids() {
  let content = concat!(
    "nameserver 192.0.2.1\n",
    "nameserver 192.0.2.2:5353\n",
    "nameserver 2001:db8::1\n",
    "nameserver [2001:db8::2]\n",
    "nameserver [2001:db8::3]:5353\n",
    "nameserver fe80::1%2\n",
    "nameserver [fe80::1%2]:5354\n",
    "nameserver ::ffff:192.0.2.10\n",
  );

  let temp_dir = TempDir::new("parse-valid");
  let path = temp_dir.create_file("resolv.conf", content.as_bytes());
  let config = SystemHostDnsConfiguration::from_resolv_conf_path(path);

  assert_eq!(
    config.name_servers(),
    Some(vec![
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53)),
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2), 5353)),
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 53, 0, 0)),
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2), 53, 0, 0)),
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 3), 5353, 0, 0)),
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 53, 0, 2)),
      SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 5354, 0, 2)),
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 10), 53)),
    ])
  );
}

#[cfg(unix)]
#[test]
fn resolves_existing_unix_interface_zone_name_to_scope_id() {
  let candidate = ["lo0", "lo"].into_iter().find_map(|name| {
    let c_name = CString::new(name).expect("valid interface name");
    // SAFETY: `c_name` is a valid NUL-terminated C string for the duration of the call.
    let index = unsafe { libc::if_nametoindex(c_name.as_ptr()) };
    if index != 0 {
      Some((name, index))
    } else {
      None
    }
  });

  if let Some((iface, expected_scope_id)) = candidate {
    let content = format!("nameserver fe80::1%{iface}\nnameserver [fe80::1%{iface}]:5354\n");
    let temp_dir = TempDir::new("unix-iface-zone");
    let path = temp_dir.create_file("resolv.conf", content.as_bytes());
    let config = SystemHostDnsConfiguration::from_resolv_conf_path(path);

    assert_eq!(
      config.name_servers(),
      Some(vec![
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 53, 0, expected_scope_id)),
        SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1), 5354, 0, expected_scope_id)),
      ])
    );
  }
}

#[cfg(not(windows))]
#[test]
fn skips_unresolvable_and_empty_ipv6_zone_identifiers() {
  let content = concat!(
    "nameserver fe80::1%nonexistent_iface_xyz\n",
    "nameserver [fe80::1%nonexistent_iface_xyz]:5354\n",
    "nameserver fe80::1%\n",
    "nameserver [fe80::1%]:53\n",
    "nameserver 192.0.2.1\n",
  );

  let temp_dir = TempDir::new("invalid-zones");
  let path = temp_dir.create_file("resolv.conf", content.as_bytes());
  let config = SystemHostDnsConfiguration::from_resolv_conf_path(path);

  assert_eq!(config.name_servers(), Some(vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53))]));
}

#[cfg(not(windows))]
#[test]
fn enforces_strict_comment_delimiters_and_ignores_invalid_entries() {
  let content = concat!(
    "\n",
    "   \t  \n",
    "# full line hash comment\n",
    "  ; full line semicolon comment\n",
    "search example.com corp.local\r\n",
    "domain example.com\r",
    "options ndots:2\n",
    "nameserver # comment only\n",
    "nameserver ; comment only\n",
    "nameserver\n",
    "nameserver not-an-ip\n",
    "nameserver 999.999.999.999\n",
    "nameserver 192.0.2.1:99999\n",
    "nameserver [2001:db8::1\n",
    "nameserver 192.0.2.2;comment\r",
    "nameserver 192.0.2.2#comment\n",
    "nameserver 2001:db8::9#attached\n",
    "  nameserver\t192.0.2.1 # ok\r\n",
    "nameserver 192.0.2.3 ; ok\n",
  );

  let temp_dir = TempDir::new("comments-and-invalid");
  let path = temp_dir.create_file("resolv.conf", content.as_bytes());
  let config = SystemHostDnsConfiguration::from_resolv_conf_path(path);

  assert_eq!(
    config.name_servers(),
    Some(vec![
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53)),
      SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 3), 53)),
    ])
  );
}

#[cfg(not(windows))]
#[test]
fn handles_non_utf8_bytes_lossily_in_name_servers_and_strictly_in_resolv_conf() {
  let bytes: &[u8] = b"search corp.\xff\nnameserver 192.0.2.1\n";

  let temp_dir = TempDir::new("non-utf8");
  let path = temp_dir.create_file("resolv.conf", bytes);
  let config = SystemHostDnsConfiguration::from_resolv_conf_path(path);

  assert_eq!(config.resolv_conf(), None);
  assert_eq!(config.name_servers(), Some(vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 53))]));
}

#[cfg(not(windows))]
#[test]
fn returns_none_for_missing_file_directory_empty_or_no_valid_nameservers() {
  let temp_dir = TempDir::new("edge-cases");

  let missing_path = temp_dir.path().join("missing.conf");
  let missing_config = SystemHostDnsConfiguration::from_resolv_conf_path(missing_path);
  assert_eq!(missing_config.name_servers(), None);

  let dir_config = SystemHostDnsConfiguration::from_resolv_conf_path(temp_dir.path().to_path_buf());
  assert_eq!(dir_config.name_servers(), None);

  let empty_path = temp_dir.create_file("empty.conf", b"");
  let empty_config = SystemHostDnsConfiguration::from_resolv_conf_path(empty_path);
  assert_eq!(empty_config.name_servers(), None);

  let no_valid_path =
    temp_dir.create_file("no-valid.conf", b"# only comments\nnameserver invalid\nsearch example.com\n");
  let no_valid_config = SystemHostDnsConfiguration::from_resolv_conf_path(no_valid_path);
  assert_eq!(no_valid_config.name_servers(), None);
}

#[cfg(not(windows))]
#[test]
fn resolv_conf_delegates_to_parser_and_handles_missing_or_invalid_ndots() {
  let temp_dir = TempDir::new("resolv-conf");

  let valid_path = temp_dir.create_file("valid.conf", b"search example.com svc.local\noptions ndots:3\n");
  let valid_config = SystemHostDnsConfiguration::from_resolv_conf_path(valid_path);
  assert_eq!(valid_config.resolv_conf(), Some(ResolvConf::new(vec!["example.com".into(), "svc.local".into()], 3)));

  let missing_path = temp_dir.path().join("missing.conf");
  let missing_config = SystemHostDnsConfiguration::from_resolv_conf_path(missing_path);
  assert_eq!(missing_config.resolv_conf(), None);

  let invalid_path = temp_dir.create_file("invalid.conf", b"options ndots:not-a-number\n");
  let invalid_config = SystemHostDnsConfiguration::from_resolv_conf_path(invalid_path);
  assert_eq!(invalid_config.resolv_conf(), None);
}
