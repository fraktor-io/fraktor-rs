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

//! Rejection of a `recoverWithRetries` switch once the retry budget is exhausted.

use core::{error::Error, fmt};

/// Error returned by [`RecoverWithBudget::record_retry`](super::RecoverWithBudget::record_retry).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoverBudgetError {
  /// `attempts` already reached a non-negative `max_retries`.
  Exhausted,
}

impl fmt::Display for RecoverBudgetError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Exhausted => f.write_str("recoverWithRetries budget exhausted"),
    }
  }
}

impl Error for RecoverBudgetError {}
