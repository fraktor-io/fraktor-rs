// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The bounded wait for a remote-deployed actor that is not created yet
//! (Codecs.scala:393-396,524-560,605-627).

use super::RecipientRetryAction;

/// How many failed retries are followed by another one (`retryResolveRemoteDeployedRecipientAttempts`).
pub const RECIPIENT_RETRY_ATTEMPTS: u32 = 20;

/// The delay before each retry (`retryResolveRemoteDeployedRecipientInterval`).
pub const RECIPIENT_RETRY_INTERVAL_MILLIS: u64 = 50;

/// How many recipients may be banned at once.
pub const BANNED_RECIPIENT_CAPACITY: usize = 100;

/// Decides about an envelope that was just decoded.
///
/// `unresolved` says that the recipient is a path below `/remote` that names no actor.
#[must_use]
pub const fn on_decoded_recipient(unresolved: bool, banned: bool) -> RecipientRetryAction {
  if unresolved && !banned {
    RecipientRetryAction::Wait { attempts_left: RECIPIENT_RETRY_ATTEMPTS }
  } else {
    RecipientRetryAction::Forward
  }
}

/// Decides about a waiting envelope after its recipient was looked up again.
#[must_use]
pub const fn on_retried_recipient(unresolved: bool, attempts_left: u32) -> RecipientRetryAction {
  if !unresolved {
    RecipientRetryAction::Forward
  } else if attempts_left > 0 {
    RecipientRetryAction::Wait { attempts_left: attempts_left - 1 }
  } else {
    RecipientRetryAction::Ban
  }
}

/// Whether the banned recipients are forgotten before one more is added.
#[must_use]
pub const fn forgets_banned_recipients(banned: usize) -> bool {
  banned >= BANNED_RECIPIENT_CAPACITY
}
