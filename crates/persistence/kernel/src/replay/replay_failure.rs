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

//! Partial replay result.

use alloc::vec::Vec;

use fraktor_persistence_port::journal::{JournalError, JournalRecord};

/// Failure after reading zero or more events of the requested batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayFailure {
  /// Events read before the failure, in replay order.
  pub prefix: Vec<JournalRecord>,
  /// Error that terminated the read.
  pub cause: JournalError,
}
