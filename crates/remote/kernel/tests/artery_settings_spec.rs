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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/ArterySettingsSpec.scala`
//! (Pekko v2.0.0) onto `ArterySettings`.

use fraktor_remote_kernel::kernel::artery::artery_settings::ArterySettings;
use fraktor_remote_kernel_domain::framing::TcpMagic;

fn magic(value: &str) -> TcpMagic {
  let bytes = value.as_bytes();
  TcpMagic::new([bytes[0], bytes[1], bytes[2], bytes[3]])
}

#[test]
fn default_to_pekk_then_akka_in_configuration_order() {
  let defaults = ArterySettings::default();
  assert_eq!(defaults.advanced().tcp_magic_values(), &[magic("PEKK"), magic("AKKA")]);
  assert_eq!(defaults.advanced().tcp_magic(), magic("PEKK"));
  // `reference.conf:921` configures `tcp-magic = ["PEKK", "AKKA"]`.
  assert_eq!(defaults, ArterySettings::from_tcp_magic_strings(&["PEKK", "AKKA"]));
}

#[test]
fn preserve_configuration_order() {
  let settings = ArterySettings::from_tcp_magic_strings(&["AKKA", "PEKK"]);
  assert_eq!(settings.advanced().tcp_magic_values(), &[magic("AKKA"), magic("PEKK")]);
}

#[test]
fn use_the_first_configured_value_as_the_outbound_magic() {
  let settings = ArterySettings::from_tcp_magic_strings(&["AKKA", "PEKK"]);
  assert_eq!(settings.advanced().tcp_magic(), magic("AKKA"));
}

#[test]
fn drop_duplicates_keeping_the_first_occurrence() {
  let settings = ArterySettings::from_tcp_magic_strings(&["PEKK", "AKKA", "PEKK"]);
  assert_eq!(settings.advanced().tcp_magic_values(), &[magic("PEKK"), magic("AKKA")]);
}

#[test]
fn truncate_each_value_to_4_bytes_and_deduplicate_after_truncating() {
  let single = ArterySettings::from_tcp_magic_strings(&["PEKKO"]);
  assert_eq!(single.advanced().tcp_magic_values(), &[magic("PEKK")]);

  let deduped = ArterySettings::from_tcp_magic_strings(&["PEKKO", "PEKK"]);
  assert_eq!(deduped.advanced().tcp_magic_values(), &[magic("PEKK")]);
}

#[test]
#[should_panic(expected = "tcp-magic value [PEK] must produce at least 4 UTF-8 bytes, but produced [3] bytes")]
fn reject_a_value_shorter_than_4_utf8_bytes() {
  let _settings = ArterySettings::from_tcp_magic_strings(&["PEK"]);
}

#[test]
#[should_panic(expected = "tcp-magic must not be empty")]
fn reject_an_empty_list() {
  let _settings = ArterySettings::from_tcp_magic_strings(&[]);
}
