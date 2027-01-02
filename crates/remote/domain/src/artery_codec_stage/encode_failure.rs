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

//! How the encoder judges a failed serialization (Codecs.scala:176-210).

use super::EncodeFailureAction;

/// Decides about a message whose serialization failed.
///
/// `is_system_message` says that the message is the envelope of a system message. `is_overflow` says that the
/// message did not fit the buffer of its frame, Pekko's `BufferOverflowException`.
#[must_use]
pub const fn on_encode_failure(is_system_message: bool, is_overflow: bool) -> EncodeFailureAction {
  if is_system_message {
    EncodeFailureAction::FailStage
  } else if is_overflow {
    EncodeFailureAction::DropOversized
  } else {
    EncodeFailureAction::LogAndContinue
  }
}
