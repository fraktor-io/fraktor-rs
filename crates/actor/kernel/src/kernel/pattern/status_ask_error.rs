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

//! Failures observed when waiting for a classic status reply.

use core::error::Error;
use core::fmt;

use super::AskError;
use crate::kernel::sync::Arc;

/// An ask timeout, an error sent by the recipient, or an unexpected reply.
#[derive(Debug)]
pub enum StatusAskError {
  /// The ask's deadline or the caller's wait limit elapsed.
  Ask(AskError),
  /// The recipient sent a failed status reply with this original error.
  Reply(Arc<dyn Error + Send + Sync>),
  /// The recipient sent a message that is neither a [`StatusReply<Message>`](super::StatusReply)
  /// nor a [`StatusReply::ack`](super::StatusReply::ack).
  UnexpectedReply,
}

impl fmt::Display for StatusAskError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Ask(error) => fmt::Display::fmt(error, formatter),
      | Self::Reply(error) => fmt::Display::fmt(error, formatter),
      | Self::UnexpectedReply => formatter.write_str("expected a status reply"),
    }
  }
}

impl Error for StatusAskError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::Ask(error) => error.source(),
      | Self::Reply(error) => Some(error.as_ref()),
      | _ => None,
    }
  }
}
