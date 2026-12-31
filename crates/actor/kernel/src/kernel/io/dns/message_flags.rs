// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The flags field of a DNS message header.

use super::{ResponseCode, WireFormatError};

#[cfg(test)]
#[path = "message_flags_test.rs"]
mod tests;

const ANSWER: u16 = 0x8000;
const AUTHORITATIVE_ANSWER: u16 = 1 << 10;
const TRUNCATED: u16 = 1 << 9;
const RECURSION_DESIRED: u16 = 1 << 8;
const RECURSION_AVAILABLE: u16 = 1 << 7;
const RESPONSE_CODE: u16 = 0x0F;

/// The 16-bit flags field of a DNS message header.
///
/// Mirrors `org.apache.pekko.io.dns.internal.MessageFlags` for the single-bit
/// flags and the response code. The operation code field (`opCode`) is not
/// part of this port, which only sends standard queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MessageFlags {
  bits: u16,
}

impl MessageFlags {
  /// Wraps the flags field as a message holds it.
  #[must_use]
  pub const fn new(bits: u16) -> Self {
    Self { bits }
  }

  /// Returns the flags of a standard query that asks for recursion.
  ///
  /// Mirrors `MessageFlags.apply()` with its default arguments.
  #[must_use]
  pub const fn query() -> Self {
    Self { bits: RECURSION_DESIRED }
  }

  /// Returns the flags field as a message holds it.
  #[must_use]
  pub const fn bits(self) -> u16 {
    self.bits
  }

  /// Returns whether the message is a query, that is, its QR bit is clear.
  #[must_use]
  pub const fn is_query(self) -> bool {
    self.bits & ANSWER == 0
  }

  /// Returns whether the message is an answer, that is, its QR bit is set.
  #[must_use]
  pub const fn is_answer(self) -> bool {
    !self.is_query()
  }

  /// Returns whether the AA bit is set.
  #[must_use]
  pub const fn is_authoritative_answer(self) -> bool {
    self.bits & AUTHORITATIVE_ANSWER != 0
  }

  /// Returns whether the TC bit is set: the message was cut to fit the
  /// transport.
  #[must_use]
  pub const fn is_truncated(self) -> bool {
    self.bits & TRUNCATED != 0
  }

  /// Returns whether the RD bit is set.
  #[must_use]
  pub const fn is_recursion_desired(self) -> bool {
    self.bits & RECURSION_DESIRED != 0
  }

  /// Returns whether the RA bit is set.
  #[must_use]
  pub const fn is_recursion_available(self) -> bool {
    self.bits & RECURSION_AVAILABLE != 0
  }
  /// Returns how the name server judged the query.
  ///
  /// Mirrors `MessageFlags.responseCode`.
  ///
  /// # Errors
  ///
  /// [`WireFormatError::UnknownResponseCode`] for a code from 6 to 15, for which the original's
  /// `ResponseCode(id)` throws.
  pub const fn response_code(self) -> Result<ResponseCode, WireFormatError> {
    match self.bits & RESPONSE_CODE {
      | 0 => Ok(ResponseCode::Success),
      | 1 => Ok(ResponseCode::FormatError),
      | 2 => Ok(ResponseCode::ServerFailure),
      | 3 => Ok(ResponseCode::NameError),
      | 4 => Ok(ResponseCode::NotImplemented),
      | 5 => Ok(ResponseCode::Refused),
      | unknown => Err(WireFormatError::UnknownResponseCode(unknown)),
    }
  }
}
