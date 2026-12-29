// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A name in the configuration of the TLS engines (`ConfigSSLEngineProvider.scala:65-77`).

/// A name as the configuration writes it, in UTF-8. Names are compared byte by byte, as `String.equals` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettingName<'a> {
  bytes: &'a [u8],
}

impl<'a> SettingName<'a> {
  /// The name that these bytes spell.
  #[must_use]
  pub const fn new(bytes: &'a [u8]) -> Self {
    Self { bytes }
  }

  /// Whether this is the name that `other` spells, with the same case and nothing before or after it.
  #[must_use]
  pub const fn is(self, other: &[u8]) -> bool {
    if self.bytes.len() != other.len() {
      return false;
    }
    let mut index = 0;
    while index < other.len() {
      if self.bytes[index] != other[index] {
        return false;
      }
      index += 1;
    }
    true
  }
}
