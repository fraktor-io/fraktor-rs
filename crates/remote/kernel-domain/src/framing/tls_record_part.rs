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

//! Where one TLS record ends in the bytes of the transport (`TlsEngineHelpers.scala:69-84`).

/// The part of the bytes at hand that belongs to the current TLS record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsRecordPart {
  taken: usize,
  left: usize,
}

impl TlsRecordPart {
  /// The width of a record header: its type, a version, and the length of the rest (RFC 8446, section 5.1).
  pub const HEADER: usize = 5;

  /// The length of a whole record whose header ends with `length`, in network byte order.
  #[must_use]
  pub const fn record_length(length: [u8; 2]) -> usize {
    Self::HEADER + length[0] as usize * 256 + length[1] as usize
  }

  /// Takes what belongs to the current record from `available` bytes.
  ///
  /// `left` is how much of the record is still to come, and zero between two records. Then `length` is the
  /// length field of the next header, or `None` when the header is not complete, and nothing can be taken.
  #[must_use]
  pub const fn next(left: usize, length: Option<[u8; 2]>, available: usize) -> Option<Self> {
    let expected = if left > 0 {
      left
    } else {
      match length {
        | Some(length) => Self::record_length(length),
        | None => return None,
      }
    };
    let taken = if expected <= available { expected } else { available };
    Some(Self { taken, left: expected - taken })
  }

  /// How many of the bytes at hand belong to the record.
  #[must_use]
  pub const fn taken(self) -> usize {
    self.taken
  }

  /// How many bytes of the record are still to come.
  #[must_use]
  pub const fn left(self) -> usize {
    self.left
  }
}
