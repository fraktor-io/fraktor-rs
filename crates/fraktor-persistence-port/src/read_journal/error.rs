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

//! Error outcomes reported by a read-journal query plugin.

use alloc::boxed::Box;
use core::{error::Error, fmt};

/// Structured error returned by [`crate::read_journal::ReadJournalPort`] cursor and offset queries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadJournalError {
  /// The supplied query offset or cursor is invalid for this plugin.
  InvalidOffset(Box<str>),
  /// The plugin does not support the requested query capability.
  UnsupportedQuery(Box<str>),
  /// A storage I/O or backend communication error occurred.
  IoFailure(Box<str>),
  /// The read-journal backend is unavailable.
  Unavailable(Box<str>),
}

impl fmt::Display for ReadJournalError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidOffset(message) => write!(f, "invalid read journal offset: {message}"),
      | Self::UnsupportedQuery(query) => write!(f, "unsupported read journal query: {query}"),
      | Self::IoFailure(message) => write!(f, "read journal I/O failure: {message}"),
      | Self::Unavailable(message) => write!(f, "read journal unavailable: {message}"),
    }
  }
}

impl Error for ReadJournalError {}
