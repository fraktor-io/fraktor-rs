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

//! Failures observed when waiting for an ask.

use core::error::Error;
use core::fmt;

use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;

/// Distinguishes an ask's own deadline from the limit of one wait.
#[derive(Clone, Debug)]
pub enum AskError {
  /// The ask expired without a reply, or its recipient had already been
  /// terminated, and its result is final.
  AskTimedOut(AskTimeoutException),
  /// This wait expired. The ask retains its own result.
  WaitTimedOut,
  /// The ask completed with a failure, such as a failed [`Status`](crate::kernel::actor::Status)
  /// or a stopped reply address.
  Failed(Arc<dyn Error + Send + Sync>),
}

impl fmt::Display for AskError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::AskTimedOut(cause) => fmt::Display::fmt(cause, formatter),
      | Self::WaitTimedOut => formatter.write_str("ask wait limit expired"),
      | Self::Failed(cause) => fmt::Display::fmt(cause, formatter),
    }
  }
}

impl Error for AskError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::AskTimedOut(cause) => Some(cause),
      | Self::Failed(cause) => Some(cause.as_ref()),
      | Self::WaitTimedOut => None,
    }
  }
}
