// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The error of a question for which no id is left.

use core::error::Error;
use core::fmt;

/// Every id that the generator gave belongs to another question.
///
/// Mirrors the `IllegalStateException` of `nextAvailableRequestId` in `AsyncDnsResolver`.
#[derive(Debug)]
pub(super) struct NoFreeRequestId;

impl fmt::Display for NoFreeRequestId {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("No non-active DNS request id could be generated")
  }
}

impl Error for NoFreeRequestId {}
