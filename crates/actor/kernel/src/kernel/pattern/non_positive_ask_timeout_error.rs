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

//! The failure of an ask whose timeout is not positive.

use alloc::format;
use alloc::string::String;
use core::fmt;

#[cfg(feature = "blocking-api")]
use crate::kernel::{actor::actor_ref::ActorRef, pattern::AskMessagePart};

/// The failure of an ask with a zero timeout, which is not sent.
///
/// Mirrors the `IllegalArgumentException` of Pekko's
/// `AskableActorRef.negativeTimeoutException` (`AskSupport.scala` L298-305),
/// which `AskableActorRef` and `AskableActorSelection` fail with instead of
/// sending the question. The message names the sender of an ask that was
/// made from one.
use core::error;
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NonPositiveAskTimeoutError {
  message: String,
}

impl NonPositiveAskTimeoutError {
  /// The failure of a classic ask to `recipient` with a message of type
  /// `message_type`, asked from `sender` (`None` for no sender).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn new(recipient: &dyn fmt::Display, message_type: &str, sender: Option<&ActorRef>) -> Self {
    Self {
      message: format!(
        "Timeout length must be positive, question not sent to [{recipient}]. {}",
        AskMessagePart::new(message_type, sender)
      ),
    }
  }

  /// The failure of a typed `AskPattern` ask to `recipient` with a zero
  /// timeout, whose text names no message type (`AskPattern.scala:155-158`).
  pub fn typed(recipient: &dyn fmt::Display) -> Self {
    Self { message: format!("Timeout length must be positive, question not sent to [{recipient}]") }
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for NonPositiveAskTimeoutError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for NonPositiveAskTimeoutError {}
