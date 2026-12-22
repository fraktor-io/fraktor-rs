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

//! How an ask with a deadline starts.

/// How an ask with a deadline starts, decided from the recipient and the
/// timeout alone.
///
/// Mirrors the precedence of `AskableActorRef.internalAsk`
/// (`AskSupport.scala:369-381`) and typed `AskPattern.PromiseRef`
/// (`AskPattern.scala:148-158`): a recipient that has already been terminated
/// fails the ask before a non-positive timeout is looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskStart {
  /// The recipient had already been terminated, so the ask fails at once.
  RecipientTerminated,
  /// The timeout is not positive, so the ask fails at once.
  NonPositiveTimeout,
  /// The ask arms its deadline and sends the question.
  Send,
}

impl AskStart {
  /// Decides how an ask starts from whether its recipient had already been
  /// terminated and whether its timeout is zero.
  #[must_use]
  pub const fn decide(recipient_terminated: bool, timeout_is_zero: bool) -> Self {
    if recipient_terminated {
      Self::RecipientTerminated
    } else if timeout_is_zero {
      Self::NonPositiveTimeout
    } else {
      Self::Send
    }
  }
}
