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

//! Which values of the first common name contribute text (`X509Readers.scala:32-36`).

/// How to read the bytes of a common name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommonNameEncoding {
  /// `UTF8String`, with replacement for malformed input.
  Utf8,
  /// `PrintableString`, `TeletexString`, `IA5String` and `GeneralString`.
  Latin1,
  /// `UniversalString`, with one Unicode scalar per four bytes.
  Utf32Be,
  /// `BMPString`, with replacement for unpaired surrogates in the complete code units.
  Utf16Be,
}

impl CommonNameEncoding {
  /// An unsupported type or a malformed `UniversalString` hides the common name, including any later one.
  #[must_use]
  pub const fn of(tag: u8, value: &[u8]) -> Option<Self> {
    match tag {
      | 0x0C => Some(Self::Utf8),
      | 0x13 | 0x14 | 0x16 | 0x1B => Some(Self::Latin1),
      | 0x1C if Self::is_universal_string(value) => Some(Self::Utf32Be),
      | 0x1E => Some(Self::Utf16Be),
      | _ => None,
    }
  }

  const fn is_universal_string(value: &[u8]) -> bool {
    let mut index = 0;
    while value.len() - index >= 4 {
      let point = u32::from_be_bytes([value[index], value[index + 1], value[index + 2], value[index + 3]]);
      if point > 0x10_FFFF || (point >= 0xD800 && point <= 0xDFFF) {
        return false;
      }
      index += 4;
    }
    index == value.len()
  }
}
