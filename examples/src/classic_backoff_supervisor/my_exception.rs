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

//! Domain failure used by the custom `on_failure` backoff supervisor example.

use std::{error::Error, fmt};

/// Failure that triggers a delayed restart under the custom `on_failure` strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MyException;

impl fmt::Display for MyException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("simulated failure")
  }
}

impl Error for MyException {}
