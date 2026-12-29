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

//! Why there is no [`PromiseRef`](super::PromiseRef).

use core::error::Error;
use core::fmt;

use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::timing::timeout::Timeout;

/// Why [`PromiseRef::new`](super::PromiseRef::new) made no address.
#[derive(Debug)]
pub enum PromiseRefError {
  /// The timeout is zero. Pekko throws an `IllegalArgumentException` (`PromiseRef.scala:171`).
  NonPositiveTimeout(Timeout),
  /// The scheduler did not take the timeout, as when it has been shut down. Pekko lets the
  /// exception of `scheduleOnce` out (`AskSupport.scala:728`).
  Unscheduled(ScheduleError),
}

impl fmt::Display for PromiseRefError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NonPositiveTimeout(timeout) => {
        write!(formatter, "Timeout length must not be negative, was: Timeout({:?})", timeout.duration())
      },
      | Self::Unscheduled(cause) => cause.fmt(formatter),
    }
  }
}

impl Error for PromiseRefError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::NonPositiveTimeout(_) => None,
      | Self::Unscheduled(cause) => Some(cause),
    }
  }
}
