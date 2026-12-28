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

//! Unified options enum accepted by [`BackoffSupervisor::props`](crate::kernel::pattern::backoff::BackoffSupervisor::props).

use crate::kernel::actor::Props;
use crate::kernel::pattern::backoff::options::{BackoffOnFailureOptions, BackoffOnStopOptions, BackoffOptionsError};

/// Either [`BackoffOnStopOptions`] or [`BackoffOnFailureOptions`].
#[derive(Clone)]
pub enum BackoffOptions {
  /// Backoff supervisor that restarts a child when it stops.
  OnStop(BackoffOnStopOptions),
  /// Backoff supervisor that restarts a child on failure.
  OnFailure(BackoffOnFailureOptions),
}

impl BackoffOptions {
  pub(crate) fn props(self) -> Result<Props, BackoffOptionsError> {
    match self {
      | Self::OnStop(options) => options.props(),
      | Self::OnFailure(options) => options.props(),
    }
  }
}

impl From<BackoffOnStopOptions> for BackoffOptions {
  fn from(options: BackoffOnStopOptions) -> Self {
    Self::OnStop(options)
  }
}

impl From<BackoffOnFailureOptions> for BackoffOptions {
  fn from(options: BackoffOnFailureOptions) -> Self {
    Self::OnFailure(options)
  }
}
