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
use core::fmt;

/// Identifier of one incarnation of a persistent actor, written into every record it stores.
///
/// Use a new value each time an actor starts or restarts, as Pekko does for its `writerUuid`.
/// Replay uses it to tell records of overlapping writers apart, so a reused value hides the
/// overlap.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterUuid {
  value: String,
}

impl WriterUuid {
  /// Wraps `value`, or returns `None` if it is empty.
  #[must_use]
  pub fn new(value: impl Into<String>) -> Option<Self> {
    let value = value.into();
    if value.is_empty() {
      return None;
    }
    Some(Self { value })
  }

  /// Returns the identifier as stored in a record.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.value
  }
}

impl fmt::Display for WriterUuid {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.value)
  }
}
