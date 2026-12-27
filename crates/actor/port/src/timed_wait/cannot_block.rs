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

//! The refusal of a wait whose caller cannot be blocked.

use core::error::Error;
use core::fmt;

/// Says that a wait was refused because blocking the caller would also stop
/// the work that raises the signal.
///
/// A host with a single execution context, such as an Embassy executor or a
/// WebAssembly page, runs the actors on the context that would wait. Pekko has
/// no counterpart, because a JVM thread can always block.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CannotBlock;

impl fmt::Display for CannotBlock {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("this execution context cannot block until a signal is raised")
  }
}

impl Error for CannotBlock {}
