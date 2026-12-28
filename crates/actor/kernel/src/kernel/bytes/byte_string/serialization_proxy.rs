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

//! The serialized form of a [`ByteString`]: a mark for its representation,
//! then its parts, each as a length and the bytes.

use alloc::vec::Vec;

use super::{ByteChunk, ByteString, SerializationProxyError};
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "serialization_proxy_test.rs"]
mod tests;

// The `SerializationIdentity` of each representation in Pekko.
const BYTE_STRING1: u8 = 0;
const BYTE_STRING1C: u8 = 1;
const BYTE_STRINGS: u8 = 2;
const BYTE_STRING2: u8 = 3;

impl ByteString {
  /// Writes the byte string so that
  /// [`from_serialized_bytes`](Self::from_serialized_bytes) restores its bytes
  /// and the boundaries of its parts.
  ///
  /// Corresponds to what Pekko's `SerializationProxy` writes: one byte for the
  /// representation (`0` for a part of an array, `1` for a whole array, `2` for
  /// three or more parts, `3` for two parts), then each part as a 32-bit
  /// big-endian length and its bytes. Three or more parts are preceded by their
  /// number. The envelope that Java's `ObjectOutputStream` puts around these
  /// bytes is not written. An empty byte string is a whole array of length
  /// zero, as Pekko's `ByteString.empty` is.
  ///
  /// This is not the form that the serializer of `ByteString` messages uses,
  /// which is the contiguous bytes alone.
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
  ///
  /// let original = ByteString::from_string("ab").concat(&ByteString::from_string("c"));
  /// let bytes = original.to_serialized_bytes()?;
  /// assert_eq!(bytes, *b"\x03\0\0\0\x02ab\0\0\0\x01c");
  /// assert_eq!(ByteString::from_serialized_bytes(&bytes)?, original);
  /// # Ok::<(), fraktor_actor_kernel::kernel::bytes::byte_string::SerializationProxyError>(())
  /// ```
  ///
  /// # Errors
  ///
  /// [`SerializationProxyError::LengthOverflow`] when a part is longer than
  /// `i32::MAX` bytes, the longest array Pekko can hold.
  pub fn to_serialized_bytes(&self) -> Result<Vec<u8>, SerializationProxyError> {
    let parts = self.arrays();
    let mut out = Vec::new();
    match parts {
      | [] => {
        out.push(BYTE_STRING1C);
        write_length(&mut out, 0)?;
      },
      | [part] => out.push(if part.is_full() { BYTE_STRING1C } else { BYTE_STRING1 }),
      | [_, _] => out.push(BYTE_STRING2),
      | _ => {
        out.push(BYTE_STRINGS);
        write_length(&mut out, parts.len())?;
      },
    }
    for part in parts {
      write_length(&mut out, part.len())?;
      out.extend_from_slice(part.as_slice());
    }
    Ok(out)
  }

  /// Reads a byte string that
  /// [`to_serialized_bytes`](Self::to_serialized_bytes) wrote.
  ///
  /// Corresponds to what Pekko's `SerializationProxy` reads. Each part gets an
  /// array of its own, so a part of an array comes back as a whole one. Bytes
  /// after the last part are ignored.
  ///
  /// # Errors
  ///
  /// Where Pekko throws while reading: a first byte that names no
  /// representation, a negative length, an end before the last part is
  /// complete, or three or more parts of which the first is empty.
  pub fn from_serialized_bytes(bytes: &[u8]) -> Result<Self, SerializationProxyError> {
    let (&identity, mut input) = bytes.split_first().ok_or(SerializationProxyError::EndOfStream)?;
    let count = match identity {
      | BYTE_STRING1 | BYTE_STRING1C => 1,
      | BYTE_STRING2 => 2,
      | BYTE_STRINGS => read_int(&mut input)?,
      | other => return Err(SerializationProxyError::InvalidIdentity(other)),
    };
    let mut parts = Vec::new();
    // As in Pekko, a negative number of parts reads none.
    for index in 0..count {
      let part = read_part(&mut input)?;
      if !part.is_empty() {
        parts.push(ByteChunk::full(Arc::from(part)));
      } else if index == 0 && count > 2 {
        // Pekko reads every part before it rejects an empty first one.
        for _ in 1..count {
          read_part(&mut input)?;
        }
        return Err(SerializationProxyError::EmptyFirstPart);
      }
    }
    Ok(Self::from_chunks(parts))
  }
}

fn write_length(out: &mut Vec<u8>, length: usize) -> Result<(), SerializationProxyError> {
  let length = i32::try_from(length).map_err(|_| SerializationProxyError::LengthOverflow(length))?;
  out.extend_from_slice(&length.to_be_bytes());
  Ok(())
}

fn read_int(input: &mut &[u8]) -> Result<i32, SerializationProxyError> {
  let (value, rest) = input.split_first_chunk().ok_or(SerializationProxyError::EndOfStream)?;
  *input = rest;
  Ok(i32::from_be_bytes(*value))
}

// Checks the length against the input before anything is allocated for it.
fn read_part<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], SerializationProxyError> {
  let length = read_int(input)?;
  let length = usize::try_from(length).map_err(|_| SerializationProxyError::NegativeLength(length))?;
  let (part, rest) = input.split_at_checked(length).ok_or(SerializationProxyError::EndOfStream)?;
  *input = rest;
  Ok(part)
}
