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

//! `ByteStringParser.ParseStep` (`ByteStringParser.scala:154-166`).

use crate::kernel::{
  error::StreamError,
  io::{ByteReader, IllegalStateError, ParseError, ParseResult, Truncation},
};

/// One state of a byte parser.
pub trait ParseStep<T>: Send {
  /// Parses from `reader`; [`ParseError::NeedMoreData`] waits for more bytes.
  ///
  /// # Errors
  /// Returns `NeedMoreData` or the failure that fails the stage.
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<T>, ParseError>;

  /// Returns `true` when bytes consumed before `NeedMoreData` stay consumed.
  fn can_work_with_partial_data(&self) -> bool {
    false
  }

  /// Returns `true` while the step may emit buffered output with no more input.
  fn can_work_without_input(&self) -> bool {
    false
  }

  /// The reaction when the stream ends in the middle of this step.
  fn on_truncation(&self) -> Truncation {
    Truncation::Fail(StreamError::from_error(IllegalStateError::new("truncated data in ByteStringParser")))
  }

  /// Releases what the step holds when the stage stops (`postStop`).
  fn on_stop(&mut self) {}
}
