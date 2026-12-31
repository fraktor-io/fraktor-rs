// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The release of elements whose destructors may panic.
//!
//! Pekko clears a reference where a stage lets go of an element (`Buffers.scala:36`, `QueueSource.scala:105,191-195`),
//! and the JVM runs no code of the user for that. A destructor in Rust is such code. Its panic must neither reach the
//! destructor of the next element, which would end the process, nor keep the stage from its next signal.

use crate::kernel::error::StreamError;

/// Releases `value` alone. A panic of its destructor changes nothing for the caller.
pub(crate) fn release<T>(value: T) {
  StreamError::run_cleanup(move || value);
}

/// Releases `values` one after another. The rest follows in a new cleanup when a destructor panics.
pub(crate) fn release_each<T>(values: impl IntoIterator<Item = T>) {
  let mut values = values.into_iter();
  let mut finished = false;
  while !finished {
    StreamError::run_cleanup(|| {
      values.by_ref().for_each(drop);
      finished = true;
    });
  }
}
