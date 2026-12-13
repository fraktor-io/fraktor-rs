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

use alloc::string::String;
use core::str::from_utf8;

/// Decodes UTF-8 with the replacement behavior observed at the public API.
pub(crate) fn decode_utf8(mut bytes: &[u8]) -> String {
  let mut output = String::with_capacity(bytes.len());
  loop {
    match from_utf8(bytes) {
      | Ok(text) => {
        output.push_str(text);
        return output;
      },
      | Err(error) => {
        let (valid, rest) = bytes.split_at(error.valid_up_to());
        output.push_str(from_utf8(valid).expect("validated UTF-8 prefix"));
        output.push('\u{fffd}');
        let skip = match rest {
          | [0xed, 0xa0..=0xbf, 0x80..=0xbf, ..] => 3,
          | [0xed, 0xa0..=0xbf, ..] => 2,
          | _ => error.error_len().unwrap_or(rest.len()),
        };
        bytes = &rest[skip..];
      },
    }
  }
}
