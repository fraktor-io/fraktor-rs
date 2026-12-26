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

//! A failure that keeps the stack trace it got in another system.

use alloc::vec::Vec;
use core::error::Error;

use super::StackTraceElement;

/// A failure that remoting can send and rebuild with its stack trace.
///
/// Stands for `getStackTrace` and `setStackTrace`, which Pekko calls on every `Throwable`
/// (`ThrowableSupport.scala:44-52, 112-124`). A failure that is made in this system has no frames, because
/// Rust does not record any. One that arrived keeps those of its sender, also when it is sent again.
pub trait Throwable: Error {
  /// Returns the frames, the innermost one first.
  fn stack_trace(&self) -> &[StackTraceElement];

  /// Replaces the frames.
  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>);
}
