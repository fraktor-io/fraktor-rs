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

//! `JsonFraming.PartialObjectException` (`JsonFraming.scala:31`).

use core::{error::Error, fmt};

/// The stream completed in the middle of a JSON object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PartialObjectError;

impl fmt::Display for PartialObjectError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("JSON stream completed with partial content in the buffer!")
  }
}

impl Error for PartialObjectError {}
