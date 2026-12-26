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

//! The failure of an ask to a recipient that no actor system stands behind.

use alloc::{format, string::String};
use core::{error::Error, fmt};

/// The failure of an ask with a timeout to a recipient that belongs to no
/// actor system, so no scheduler can keep its deadline. The question is not
/// sent.
///
/// Stands for `AskableActorRef.unsupportedRecipientType`
/// (`AskSupport.scala:322-330,382`), which Pekko fails with for a recipient
/// that is no `InternalActorRef` and so has no provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnsupportedRecipientError {
  recipient: String,
}

impl UnsupportedRecipientError {
  pub(crate) fn new(recipient: &dyn fmt::Display) -> Self {
    Self { recipient: format!("{recipient}") }
  }

  /// Returns the recipient as the failure names it.
  pub fn recipient(&self) -> &str {
    &self.recipient
  }
}

impl fmt::Display for UnsupportedRecipientError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Unsupported recipient type, question not sent to [{}]", self.recipient)
  }
}

impl Error for UnsupportedRecipientError {}
