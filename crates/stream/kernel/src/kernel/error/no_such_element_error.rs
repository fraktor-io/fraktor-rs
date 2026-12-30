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

//! A stream ended without the element that its result needs (`NoSuchElementException`, `Sink.scala:221`,
//! `Ops.scala:2312`).

use alloc::string::String;
use core::{error::Error, fmt};

/// The failure of a sink or a stage that needs an element and got none.
///
/// The holder of the materialized value recognizes it with
/// [`StreamError::downcast_ref`](super::StreamError::downcast_ref).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoSuchElementError {
  message: String,
}

impl NoSuchElementError {
  /// Creates the failure that `message` describes.
  #[must_use]
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }
}

impl fmt::Display for NoSuchElementError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for NoSuchElementError {}
