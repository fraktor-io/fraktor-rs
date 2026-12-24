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

//! The failure of one producer of a hub (`MergeHub.ProducerFailed`, `Hub.scala:170`).

use core::{error, fmt};

use crate::kernel::error::StreamError;

/// The upstream of a [`MergeHubSink`](super::MergeHubSink) has failed. The hub goes on without it.
#[derive(Debug)]
pub struct ProducerFailed {
  cause: StreamError,
}

impl ProducerFailed {
  pub(super) const fn new(cause: StreamError) -> Self {
    Self { cause }
  }

  /// The failure of the upstream.
  #[must_use]
  pub const fn cause(&self) -> &StreamError {
    &self.cause
  }
}

impl fmt::Display for ProducerFailed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Upstream producer failed with exception, removing from MergeHub now")
  }
}

impl error::Error for ProducerFailed {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    Some(&self.cause)
  }
}
