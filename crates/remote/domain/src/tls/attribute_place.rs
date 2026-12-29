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

//! The order of the attribute types in a relative distinguished name (`X509Readers.scala:32-36`).

use super::ExactBytes;

/// Where the type of an attribute sorts against `CN`, by the names that RFC 2253 gives the types.
///
/// A type without such a name is written as its number, and digits sort before letters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttributePlace {
  /// `C`, and every type without a name in RFC 2253.
  BeforeCommonName,
  /// `CN` itself.
  CommonName,
  /// `DC`, `L`, `O`, `OU`, `ST`, `STREET`, and `UID`.
  AfterCommonName,
}

impl AttributePlace {
  /// The place of the type whose object identifier has this DER content.
  #[must_use]
  pub const fn of(identifier: ExactBytes<'_>) -> Self {
    if identifier.is(&[0x55, 4, 3]) {
      Self::CommonName
    } else if identifier.is(&[0x55, 4, 7])
      || identifier.is(&[0x55, 4, 8])
      || identifier.is(&[0x55, 4, 9])
      || identifier.is(&[0x55, 4, 10])
      || identifier.is(&[0x55, 4, 11])
      || identifier.is(&[9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 1])
      || identifier.is(&[9, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 25])
    {
      Self::AfterCommonName
    } else {
      Self::BeforeCommonName
    }
  }
}
