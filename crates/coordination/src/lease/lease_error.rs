// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why a lease operation failed.

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::{routing::AskTimeoutException, sync::Arc};

/// The failure of a [`Lease`](super::Lease) operation: it is not known whether the lease is held.
#[derive(Clone, Debug)]
pub enum LeaseError {
  /// The lease resource answered with a failure or could not be reached
  /// (`LeaseException.scala:16`).
  Failed(String),
  /// The operation took longer than its timeout (`LeaseException.scala:18`).
  TimedOut(String),
  /// The actor that keeps the lease did not answer in time.
  AskTimedOut(AskTimeoutException),
  /// Any other failure of the implementation.
  Other(Arc<dyn Error + Send + Sync>),
}

impl fmt::Display for LeaseError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Failed(message) | Self::TimedOut(message) => formatter.write_str(message),
      | Self::AskTimedOut(cause) => fmt::Display::fmt(cause, formatter),
      | Self::Other(cause) => fmt::Display::fmt(cause, formatter),
    }
  }
}

impl Error for LeaseError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::Failed(_) | Self::TimedOut(_) => None,
      | Self::AskTimedOut(cause) => Some(cause),
      | Self::Other(cause) => Some(cause.as_ref()),
    }
  }
}
