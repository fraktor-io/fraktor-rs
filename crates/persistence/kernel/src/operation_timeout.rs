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

//! Time limit of one storage call.

use core::time::Duration;

/// How long a supervisor waits for one storage call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationTimeout {
  /// The call fails when it has not completed after this duration.
  After(Duration),
  /// The supervisor waits until the plugin answers, even if it never does.
  Unlimited,
}

impl OperationTimeout {
  /// Returns the duration after which the call fails, or `None` without a limit.
  #[must_use]
  pub const fn limit(self) -> Option<Duration> {
    match self {
      | Self::After(limit) => Some(limit),
      | Self::Unlimited => None,
    }
  }
}
