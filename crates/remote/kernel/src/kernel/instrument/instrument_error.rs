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

//! Why an instrument failed.

use alloc::borrow::Cow;
use core::fmt;

/// The reason an instrument gives when it cannot handle a message. The message goes on without it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstrumentError {
  reason: Cow<'static, str>,
}

impl InstrumentError {
  /// A failure because of `reason`.
  #[must_use]
  pub fn new(reason: impl Into<Cow<'static, str>>) -> Self {
    Self { reason: reason.into() }
  }
}

impl fmt::Display for InstrumentError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.reason)
  }
}
