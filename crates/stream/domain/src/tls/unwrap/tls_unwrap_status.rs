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

//! The status of an unwrap (`doUnwrap`, `TlsGraphStage.scala:512-552`, `io_tls_impl.qnt` `held`).

use super::TlsUnwrapHandshake;
use crate::tls::RecordHeader;

/// What an engine says about one unwrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsUnwrapStatus {
  /// The unwrap completed (`OK`).
  Ok,
  /// The destination is too small (`BUFFER_OVERFLOW`).
  BufferOverflow,
  /// The source does not hold a complete record (`BUFFER_UNDERFLOW`).
  BufferUnderflow,
  /// The peer closed its direction (`CLOSED`).
  Closed,
}

impl TlsUnwrapStatus {
  /// Returns `true` when the bytes in `unread` are only the start of a record.
  ///
  /// Pekko unwraps the rest of its buffer at once and hears `BUFFER_UNDERFLOW`, but puts the rest back unread
  /// behind `NEED_WRAP` and `FINISHED`.
  #[must_use]
  pub const fn leaves_incomplete_record(self, handshake: TlsUnwrapHandshake, unread: &[u8]) -> bool {
    match self {
      | Self::BufferUnderflow => true,
      | Self::Ok => match handshake {
        | TlsUnwrapHandshake::NeedWrap | TlsUnwrapHandshake::Finished => false,
        | TlsUnwrapHandshake::NotHandshaking | TlsUnwrapHandshake::NeedUnwrap | TlsUnwrapHandshake::NeedTask => {
          !RecordHeader::is_complete_at_start_of(unread)
        },
      },
      | Self::BufferOverflow | Self::Closed => false,
    }
  }
}
