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

//! Error raised when a stream stage has already detached (`StreamDetachedException.scala`).

use core::error;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// Signals that the target stream stage or publisher is no longer attached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamDetachedError;

impl fmt::Display for StreamDetachedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Stream is detached")
  }
}

impl error::Error for StreamDetachedError {}

/// The original mixes in `NoStackTrace` (`StreamDetachedException.scala:22`).
impl NoStackTrace for StreamDetachedError {}
