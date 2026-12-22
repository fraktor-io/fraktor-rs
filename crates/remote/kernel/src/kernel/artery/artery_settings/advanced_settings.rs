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

//! Validated `pekko.remote.artery.advanced` settings (`ArterySettings.scala:117-143`).

use alloc::{vec, vec::Vec};

use fraktor_remote_kernel_domain::framing::TcpMagic;

/// Validated advanced settings for Artery (`ArterySettings.Advanced`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvancedSettings {
  tcp_magic_values: Vec<TcpMagic>,
}

impl AdvancedSettings {
  /// Parses `tcp-magic` strings in configuration order, truncating each to 4 UTF-8 bytes and
  /// removing duplicates while keeping the first occurrence (`ArterySettings.scala:122-143`).
  ///
  /// # Panics
  ///
  /// Panics when `values` is empty or when any entry has fewer than 4 UTF-8 bytes, as the
  /// upstream `require` checks do (`ArterySettings.scala:124,130-131,139-140`).
  #[must_use]
  pub fn from_tcp_magic_strings(values: &[&str]) -> Self {
    assert!(!values.is_empty(), "tcp-magic must not be empty");
    let mut magics = Vec::with_capacity(values.len());
    for value in values {
      let Some(magic) = TcpMagic::from_setting(value.as_bytes()) else {
        panic!("tcp-magic value [{value}] must produce at least 4 UTF-8 bytes, but produced [{}] bytes", value.len());
      };
      magics.push(magic);
    }
    let tcp_magic_values = (0..magics.len())
      .filter(|index| TcpMagic::is_first_occurrence(&magics, *index))
      .map(|index| magics[index])
      .collect();
    Self { tcp_magic_values }
  }

  /// Outbound 4-byte TCP magic (the first configured entry).
  #[must_use]
  pub fn tcp_magic(&self) -> TcpMagic {
    self.tcp_magic_values[0]
  }

  /// Accepted inbound 4-byte TCP magics in configuration order with duplicates removed.
  #[must_use]
  pub fn tcp_magic_values(&self) -> &[TcpMagic] {
    &self.tcp_magic_values
  }
}

impl Default for AdvancedSettings {
  fn default() -> Self {
    Self { tcp_magic_values: vec![TcpMagic::DEFAULT, TcpMagic::LEGACY] }
  }
}
