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

//! One frame of the stack trace that a failure brings from another system.

use alloc::string::String;
use core::fmt;

/// One frame of the stack trace of a [`Throwable`](super::Throwable).
///
/// Holds the fields of `ContainerFormats.StackTraceElement` (`ContainerFormats.proto:88-93`), as
/// `ThrowableSupport.scala:112-124` reads them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StackTraceElement {
  class_name: String,
  method_name: String,
  file_name: Option<String>,
  line_number: i32,
}

impl StackTraceElement {
  /// The line number of a frame in a native method.
  const NATIVE_METHOD: i32 = -2;

  /// Creates the frame of `method_name` in `class_name`. `file_name` is `None` when the file is not known.
  /// A negative `line_number` names no line, and `-2` stands for a native method.
  #[must_use]
  pub fn new(
    class_name: impl Into<String>,
    method_name: impl Into<String>,
    file_name: Option<String>,
    line_number: i32,
  ) -> Self {
    Self { class_name: class_name.into(), method_name: method_name.into(), file_name, line_number }
  }

  /// Returns the name of the class that has the method.
  #[must_use]
  pub fn class_name(&self) -> &str {
    &self.class_name
  }

  /// Returns the name of the method.
  #[must_use]
  pub fn method_name(&self) -> &str {
    &self.method_name
  }

  /// Returns the name of the source file, if it is known.
  #[must_use]
  pub fn file_name(&self) -> Option<&str> {
    self.file_name.as_deref()
  }

  /// Returns the line in the source file. A negative number names no line.
  #[must_use]
  pub const fn line_number(&self) -> i32 {
    self.line_number
  }
}

impl fmt::Display for StackTraceElement {
  /// Writes the frame as a line of a stack trace names it, such as `com.example.Shop.order(Shop.scala:42)`.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}.{}(", self.class_name, self.method_name)?;
    match self.file_name() {
      | _ if self.line_number == Self::NATIVE_METHOD => formatter.write_str("Native Method")?,
      | Some(file) if self.line_number >= 0 => write!(formatter, "{file}:{}", self.line_number)?,
      | Some(file) => formatter.write_str(file)?,
      | None => formatter.write_str("Unknown Source")?,
    }
    formatter.write_str(")")
  }
}
