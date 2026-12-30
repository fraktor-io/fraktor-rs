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

//! How the stream has ended for the subscribers (`SubscriberManagement.EndOfStream`, `SubscriberManagement.scala:23-45`).

use super::reader::signal;
use crate::kernel::{
  boundary::Subscriber,
  error::{NormalShutdownError, StreamError},
};

/// `NotReached`, `Completed` and `ErrorCompleted`.
pub(super) enum EndOfStream {
  NotReached,
  Completed,
  Failed(StreamError),
}

impl EndOfStream {
  /// The end of a stream whose last subscriber has left (`ShutDown`).
  pub(super) fn shut_down() -> Self {
    Self::Failed(StreamError::from_error(NormalShutdownError))
  }

  pub(super) const fn is_reached(&self) -> bool {
    !matches!(self, Self::NotReached)
  }

  /// Tells `subscriber` that the stream has ended (`EndOfStream.apply`).
  pub(super) fn tell<T>(&self, subscriber: &dyn Subscriber<T>) -> Result<(), StreamError> {
    match self {
      | Self::NotReached => Err(StreamError::from_message("Called apply on NotReached")),
      | Self::Completed => signal(|| subscriber.on_complete()),
      | Self::Failed(cause) => signal(|| subscriber.on_error(cause.clone())),
    }
  }
}
