// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Whether a system with `serialize-messages` writes a message and reads it back.

#[cfg(test)]
#[path = "verification_verdict_test.rs"]
mod tests;

/// What a send does to a message in a system that verifies its messages.
///
/// Corresponds to `serializeAndDeserialize` and `serializeAndDeserializePayload` of `Dispatch` in
/// Apache Pekko v2.0.0 (`actor/dungeon/Dispatch.scala:181-224`). The two functions ask in its order:
/// a message that [`of_message`](Self::of_message) lets pass needs no serializer.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum VerificationVerdict {
  /// The message arrives as it is.
  AsItIs,
  /// The message is written, and what is read back arrives.
  RoundTrip,
}

impl VerificationVerdict {
  /// Decides before a serializer is looked up (`Dispatch.scala:189-193`).
  ///
  /// `marked` is a subtype of `NoSerializationVerificationNeeded`, and `exempt_name` a class whose
  /// name starts with one of the exempt prefixes.
  #[must_use]
  pub const fn of_message(marked: bool, exempt_name: bool) -> Self {
    if marked || exempt_name {
      Self::AsItIs
    } else {
      Self::RoundTrip
    }
  }

  /// Decides for the serializer that the message has (`Dispatch.scala:211-213`).
  ///
  /// `disabled_java` is the serializer that refuses every message, and `java_due` whether the log
  /// warns of it for this class. Where it does not, the class is known to stay local.
  #[must_use]
  pub const fn of_serializer(disabled_java: bool, java_due: bool) -> Self {
    if disabled_java && !java_due {
      Self::AsItIs
    } else {
      Self::RoundTrip
    }
  }
}
