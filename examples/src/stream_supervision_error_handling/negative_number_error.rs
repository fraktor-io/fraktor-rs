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

//! Failure that the supervision example decides about.

use std::{error::Error, fmt};

/// A negative number reached `scan` (`IllegalArgumentException` in the Pekko example).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NegativeNumberError;

impl fmt::Display for NegativeNumberError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("negative not allowed")
  }
}

impl Error for NegativeNumberError {}
